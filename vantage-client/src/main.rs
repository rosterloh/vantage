mod discovery;
mod input;
mod robot_state;
mod session;
mod tunnels;
mod ui;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use input::Input;
use session::{UiSink, run_session, stop_text};
use slint::ComponentHandle;
use tokio::sync::{Notify, mpsc};
use ui::{AppWindow, SlintSink};
use vantage_protocol::telemetry::DeviceInfo;
use vantage_protocol::{Command, Teleop};
use vantage_signalling::peer::VideoFrame;

fn coordinator_url() -> String {
    std::env::var("VANTAGE_COORDINATOR").unwrap_or_else(|_| "ws://localhost:8080".into())
}

fn spawn_session(sink: Arc<dyn UiSink>, control_rx: mpsc::UnboundedReceiver<Input>) {
    let coord = coordinator_url();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("tokio runtime");
        if let Err(e) = rt.block_on(run_session(coord, sink, control_rx)) {
            tracing::error!("session ended: {e}");
        }
    });
}

/// Headless control driver for display-less verification. Env-controlled so the
/// harness can exercise the robot watchdog without a window. Nothing is sent until
/// the command channel opens (`open`):
///   VANTAGE_CONTROL=move|keepalive  — what to send every 100ms (default: nothing)
///   VANTAGE_CONTROL_STOP_MS=<n>     — stop sending after n ms (simulate staleness
///                                     while staying connected), counted from then
///   VANTAGE_CONTROL_RESUME=1        — send one Resume first; the robot starts with
///                                     its software stop latched and ignores moves
async fn headless_control(control_tx: mpsc::UnboundedSender<Input>, open: &Notify) {
    let kind = match std::env::var("VANTAGE_CONTROL") {
        Ok(k) if k == "move" || k == "keepalive" => k,
        _ => return, // no control input in this run
    };
    let stop_after = std::env::var("VANTAGE_CONTROL_STOP_MS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok());
    let resume = std::env::var("VANTAGE_CONTROL_RESUME").is_ok_and(|v| v != "0" && !v.is_empty());
    drive_headless(control_tx, open, &kind, stop_after, resume).await
}

async fn drive_headless(
    control_tx: mpsc::UnboundedSender<Input>,
    open: &Notify,
    kind: &str,
    stop_after: Option<u64>,
    resume: bool,
) {
    open.notified().await;
    if resume && control_tx.send(Input::now(Command::Resume)).is_err() {
        return;
    }
    let mut tick = tokio::time::interval(std::time::Duration::from_millis(100));
    let mut elapsed = 0u64;
    loop {
        tick.tick().await;
        if stop_after.is_some_and(|limit| elapsed >= limit) {
            tracing::info!("headless control: stopped after {elapsed}ms (simulating staleness)");
            return;
        }
        let msg = if kind == "move" {
            Teleop::Move {
                linear: 0.5,
                angular: 0.0,
            }
        } else {
            Teleop::KeepAlive
        };
        if control_tx.send(Input::now(msg)).is_err() {
            return;
        }
        elapsed += 100;
    }
}

fn main() -> anyhow::Result<()> {
    let _otel = vantage_observability::init("vantage-client");

    // `vantage-client ssh-proxy <robot>`: OpenSSH ProxyCommand mode (stdio tunnel).
    // `vantage-client tunnel <robot> <name>:<local_port>...`: local listeners.
    let args: Vec<String> = std::env::args().collect();
    let sub = args.get(1).map(String::as_str);
    if let Some(sub @ ("ssh-proxy" | "tunnel")) = sub {
        let usage = if sub == "ssh-proxy" {
            "usage: vantage-client ssh-proxy <robot-id-or-name>"
        } else {
            "usage: vantage-client tunnel <robot-id-or-name> <name>:<local_port>..."
        };
        let Some(robot) = args.get(2).cloned() else {
            anyhow::bail!(usage);
        };
        let specs = args[3..]
            .iter()
            .map(|s| tunnels::parse_spec(s))
            .collect::<anyhow::Result<Vec<_>>>()?;
        if sub == "ssh-proxy" && !specs.is_empty() || sub == "tunnel" && specs.is_empty() {
            anyhow::bail!(usage);
        }
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        let result = rt.block_on(async {
            if sub == "ssh-proxy" {
                tunnels::run_ssh_proxy(coordinator_url(), robot).await
            } else {
                tunnels::run_tunnels(coordinator_url(), robot, specs).await
            }
        });
        if let Err(e) = &result {
            eprintln!("vantage-client {sub}: {e:#}");
        }
        // Exit without waiting on tokio's blocking stdin reader, which would
        // otherwise hold the runtime open until the next line of input.
        drop(_otel);
        std::process::exit(if result.is_ok() { 0 } else { 1 });
    }

    let (control_tx, control_rx) = mpsc::unbounded_channel::<Input>();

    // Headless mode for display-less verification (CI / sandboxes).
    if std::env::var("VANTAGE_HEADLESS").is_ok_and(|v| v != "0" && !v.is_empty()) {
        let sink = Arc::new(LogSink {
            frames: AtomicU64::new(0),
            open: Notify::new(),
        });
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        return rt.block_on(async move {
            let open = sink.clone();
            tokio::spawn(async move { headless_control(control_tx, &open.open).await });
            run_session(coordinator_url(), sink, control_rx).await
        });
    }

    let ui = AppWindow::new()?;
    let sink = SlintSink::new(ui.as_weak());
    ui::wire_control_input(&ui, control_tx);
    spawn_session(sink, control_rx);
    ui.run()?;
    Ok(())
}

struct LogSink {
    frames: AtomicU64,
    /// Notified when operator input can reach the robot.
    open: Notify,
}
impl UiSink for LogSink {
    fn frame(&self, frame: VideoFrame) {
        let n = self.frames.fetch_add(1, Ordering::Relaxed) + 1;
        if n == 1 || n.is_multiple_of(30) {
            tracing::info!("video frame {}x{} (#{n})", frame.width, frame.height);
        }
    }
    fn telemetry(&self, info: &DeviceInfo) {
        tracing::info!(
            "telemetry: cpu={:.1}% mem={}/{}MB",
            info.cpu_percent,
            info.mem_used_mb,
            info.mem_total_mb
        );
        for line in robot_state::lines(info) {
            let stale = if line.stale { " [stale]" } else { "" };
            if line.headline {
                tracing::info!("robot state: {}{stale}", line.text);
            } else {
                tracing::debug!("robot state: {}{stale}", line.text);
            }
        }
    }
    fn stop_state(&self, latched: Option<bool>) {
        tracing::info!("{}", stop_text(latched));
    }
    fn status(&self, text: &str) {
        tracing::info!("status: {text}");
    }
    fn input_note(&self, note: &'static str) {
        if !note.is_empty() {
            tracing::warn!("operator input: {note}");
        }
    }
    fn input_open(&self) {
        self.open.notify_one();
    }
}
