use anyhow::{Context, Result};
use tokio::sync::mpsc;
use vantage_protocol::codec;
use vantage_protocol::signalling::{
    ClientMsg, DialReport, DialStage, DialTimings, IceServer, ServerMsg, Signal, default_ice,
};
use vantage_protocol::telemetry::DeviceInfo;
use vantage_protocol::{CommandResult, ControlMsg};
use vantage_signalling::peer::{Peer, PeerEvent, VideoFrame};
use vantage_signalling::ws::{CoordinatorWs, CoordinatorWsRx, CoordinatorWsTx};

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::discovery;
use crate::input::{Gate, Input};

/// Must stay well under the coordinator's 20s peer idle timeout; 5s matches the
/// robot's heartbeat cadence.
pub(crate) const WS_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// Consecutive keepalive send failures before the session is declared dead
/// (~15s at the 5s cadence). Covers the half-open case the read side can't see.
pub(crate) const MAX_PING_FAILURES: u32 = 3;

/// Where the session pushes decoded frames, telemetry, and status. Implementations
/// are the headless logger (Task 3) and the Slint UI bridge (Task 4).
pub trait UiSink: Send + Sync + 'static {
    fn frame(&self, frame: VideoFrame);
    fn telemetry(&self, info: &DeviceInfo);
    /// Telemetry has stopped arriving, so what it last said is out of date.
    fn telemetry_lost(&self) {}
    /// The robot's software stop latch; `None` while it is not known.
    fn stop_state(&self, latched: Option<bool>);
    fn status(&self, text: &str);
    /// Why operator input was not sent as pressed; empty once input is sent again.
    fn input_note(&self, note: &'static str);
    /// Operator input made from now on can reach the robot.
    fn input_open(&self) {}
}

/// What to tell the operator about the software stop. It describes the latch only:
/// the client never knows whether the robot is moving.
pub fn stop_text(latched: Option<bool>) -> &'static str {
    match latched {
        Some(true) => "Software stop ON: teleop ignored until Resume (R)",
        Some(false) => "Software stop off: teleop accepted",
        None => "Software stop: unknown, not reported by the robot",
    }
}

/// Telemetry comes every second; after this long without any, the last reported
/// software stop and robot state are no longer shown as current.
const TELEMETRY_TTL: Duration = Duration::from_secs(3);

/// A dial that has not reached an open data channel by now is abandoned.
const NEGOTIATE_TIMEOUT: Duration = Duration::from_secs(20);

/// How long a dial waits for video after the data channel opens before reporting
/// without a time to first frame.
const FIRST_FRAME_GRACE: Duration = Duration::from_secs(5);

/// How a link was dialled; also the `path` attribute of the dial metrics.
const COORDINATOR: &str = "coordinator";
const LAN: &str = "lan";

/// How often in-stream RTP stats are sampled into metrics.
const STATS_INTERVAL: Duration = Duration::from_secs(2);

/// A negotiated connection, ready for the session loop.
struct Link {
    peer: Arc<Peer>,
    tx: CoordinatorWsTx,
    rx: CoordinatorWsRx,
    /// For the dial report, which waits for video and so is made by the session loop.
    path: &'static str,
    started: Instant,
    timings: DialTimings,
}

#[tracing::instrument(skip(ui, control_rx))]
pub async fn run_session(
    coord: String,
    ui: Arc<dyn UiSink>,
    control_rx: mpsc::UnboundedReceiver<Input>,
) -> Result<()> {
    let token = std::env::var("VANTAGE_COORDINATOR_TOKEN")
        .ok()
        .filter(|t| !t.is_empty());
    // Race the coordinator and the mDNS LAN path; the first to open a data channel
    // wins and the other is dropped (closing its socket tears down its robot side).
    let dial = first_ok(
        async {
            via_coordinator(&coord, token.as_deref(), ui.as_ref())
                .await
                .context("coordinator")
        },
        async { via_mdns(ui.as_ref()).await.context("LAN") },
    );
    run_dialled(dial, ui.clone(), control_rx).await
}

/// Everything after choosing how to dial: connect, then run the session.
async fn run_dialled(
    dial: impl Future<Output = Result<Link>>,
    ui: Arc<dyn UiSink>,
    mut control_rx: mpsc::UnboundedReceiver<Input>,
) -> Result<()> {
    let mut gate = Gate::new(ui.clone());
    let result = async {
        let link = {
            tokio::pin!(dial);
            // Read input while dialling too, so the operator hears at once that it
            // was not sent.
            loop {
                tokio::select! {
                    link = &mut dial => break link?,
                    Some(input) = control_rx.recv() => {
                        gate.admit(input);
                    }
                }
            }
        };
        let path = if link.path == LAN { "LAN" } else { link.path };
        tracing::info!("connected via {path}");
        ui.status(&format!("connected ({path})"));
        run_answer_loop(link, ui.clone(), &mut control_rx, &mut gate).await
    }
    .await;
    gate.end(control_rx);
    ui.stop_state(None);
    ui.telemetry_lost();
    result
}

/// The first of `a` and `b` to succeed; if both fail, both errors.
async fn first_ok<T>(
    a: impl Future<Output = Result<T>>,
    b: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::pin!(a, b);
    let (first, other) = tokio::select! {
        r = &mut a => match r {
            Ok(v) => return Ok(v),
            Err(e) => (e, b.await),
        },
        r = &mut b => match r {
            Ok(v) => return Ok(v),
            Err(e) => (e, a.await),
        },
    };
    other.map_err(|e| anyhow::anyhow!("{first:#}; {e:#}"))
}

/// Coordinator path: pick a robot, negotiate, and report how far the dial got.
async fn via_coordinator(coord: &str, token: Option<&str>, ui: &dyn UiSink) -> Result<Link> {
    let started = Instant::now();
    let ws = CoordinatorWs::connect_with_token(&format!("{coord}/ws/client"), token).await?;
    let (mut tx, mut rx) = ws.split();
    let mut stage = DialStage::SignallingConnected;
    let mut timings = DialTimings::default();
    let result = async {
        tx.send(&ClientMsg::ListRobots).await?;
        let robots = loop {
            match rx.recv::<ServerMsg>().await? {
                Some(ServerMsg::RobotList { robots }) => break robots,
                Some(_) => continue,
                None => anyhow::bail!("coordinator closed before sending robot list"),
            }
        };
        let target = robots
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("no robots online"))?;
        ui.status(&format!("connecting to {}", target.name));
        tx.send(&ClientMsg::Connect {
            robot: target.id.clone(),
        })
        .await?;
        stage = DialStage::RobotSelected;
        let ice = fetch_ice(coord, token).await?;
        let peer = Arc::new(Peer::new(&ice)?);
        negotiate(
            &peer,
            &mut tx,
            &mut rx,
            &mut stage,
            &mut timings,
            started,
            ui,
        )
        .await?;
        Ok(peer)
    }
    .await;

    if result.is_err() {
        let report = dial_report(COORDINATOR, stage, started, timings.clone(), &result).await;
        send_report(&mut tx, report).await;
    }
    Ok(Link {
        peer: result?,
        tx,
        rx,
        path: COORDINATOR,
        started,
        timings,
    })
}

/// mDNS LAN fast path: browse for a robot and connect directly to its signalling
/// endpoint (the robot offers immediately; no ListRobots/Connect needed).
async fn via_mdns(ui: &dyn UiSink) -> Result<Link> {
    let started = Instant::now();
    let robots = discovery::discover(Duration::from_secs(2)).await?;
    let target = robots
        .into_iter()
        .next()
        .ok_or_else(|| anyhow::anyhow!("no robots found on the LAN via mDNS"))?;
    tracing::info!("mDNS: discovered {} at {}", target.id, target.addr);
    ui.status(&format!(
        "connecting to {} (LAN) at {}",
        target.name, target.addr
    ));

    let ws = discovery::connect(&target).await?;
    let (mut tx, mut rx) = ws.split();
    let mut stage = DialStage::RobotSelected;
    let mut timings = DialTimings::default();
    let result = async {
        // No coordinator to fetch ICE from; host candidates carry the LAN.
        let peer = Arc::new(Peer::new(&default_ice())?);
        negotiate(
            &peer,
            &mut tx,
            &mut rx,
            &mut stage,
            &mut timings,
            started,
            ui,
        )
        .await?;
        Ok(peer)
    }
    .await;
    if result.is_err() {
        dial_report(LAN, stage, started, timings.clone(), &result).await;
    }
    Ok(Link {
        peer: result?,
        tx,
        rx,
        path: LAN,
        started,
        timings,
    })
}

async fn send_report(tx: &mut CoordinatorWsTx, report: DialReport) {
    if let Err(e) = tx.send(&ClientMsg::DialReport(report)).await {
        tracing::debug!("dial report not sent: {e}");
    }
}

/// Build a dial's report and record it in this client's metrics. Only dials that
/// reached their signalling server are reported, so an absent LAN robot is not noise.
async fn dial_report(
    path: &'static str,
    stage: DialStage,
    started: Instant,
    mut timings: DialTimings,
    result: &Result<Arc<Peer>>,
) -> DialReport {
    use vantage_observability::opentelemetry::{
        KeyValue, global,
        metrics::{Counter, Histogram},
    };
    struct Instruments {
        dials: Counter<u64>,
        duration: Histogram<u64>,
        stage_duration: Histogram<u64>,
        ttff: Histogram<u64>,
    }
    static DIALS: std::sync::LazyLock<Instruments> = std::sync::LazyLock::new(|| {
        let m = global::meter("vantage-client");
        Instruments {
            dials: m.u64_counter("vantage.client.dial_reports").build(),
            duration: m
                .u64_histogram("vantage.client.dial_duration")
                .with_unit("ms")
                .build(),
            stage_duration: m
                .u64_histogram("vantage.client.dial_stage_duration")
                .with_unit("ms")
                .with_description("Time from the previous dial checkpoint to this one")
                .build(),
            ttff: m
                .u64_histogram("vantage.client.time_to_first_frame")
                .with_unit("ms")
                .build(),
        }
    });
    // shortcut: a failed dial drops its peer, so its ICE/DTLS marks are lost; keep
    // the peer on error if failed-dial breakdowns are needed.
    let (local_candidate, remote_candidate) = match result {
        Ok(peer) => {
            let since = |t: Option<Instant>| {
                t.map(|t| t.saturating_duration_since(started).as_millis() as u64)
            };
            let m = peer.marks();
            timings.ice_ms = since(m.ice_connected);
            timings.dtls_ms = since(m.dtls_connected);
            timings.first_frame_ms = since(m.first_frame);
            peer.selected_candidate_types().await.unzip()
        }
        Err(_) => (None, None),
    };
    let report = DialReport {
        stage,
        duration_ms: started.elapsed().as_millis() as u64,
        local_candidate,
        remote_candidate,
        error: result.as_ref().err().map(|e| format!("{e:#}")),
        timings,
    };
    let unknown = || "unknown".to_string();
    let attrs = [
        KeyValue::new("path", path),
        KeyValue::new("stage", format!("{:?}", report.stage)),
        KeyValue::new(
            "local_candidate",
            report.local_candidate.clone().unwrap_or_else(unknown),
        ),
        KeyValue::new(
            "remote_candidate",
            report.remote_candidate.clone().unwrap_or_else(unknown),
        ),
    ];
    DIALS.dials.add(1, &attrs);
    DIALS.duration.record(report.duration_ms, &attrs);
    for (stage, ms) in report.timings.segments() {
        DIALS.stage_duration.record(
            ms,
            &[KeyValue::new("path", path), KeyValue::new("stage", stage)],
        );
    }
    if let Some(ms) = report.timings.first_frame_ms {
        DIALS.ttff.record(ms, &[KeyValue::new("path", path)]);
    }
    report
}

/// Relay signalling until the robot's data channel opens, advancing `stage`.
async fn negotiate(
    peer: &Peer,
    tx: &mut CoordinatorWsTx,
    rx: &mut CoordinatorWsRx,
    stage: &mut DialStage,
    timings: &mut DialTimings,
    started: Instant,
    ui: &dyn UiSink,
) -> Result<()> {
    let ms = || Some(started.elapsed().as_millis() as u64);
    tokio::time::timeout(NEGOTIATE_TIMEOUT, async {
        loop {
            tokio::select! {
                msg = rx.recv::<ServerMsg>() => match msg? {
                    Some(ServerMsg::Signal { signal, .. }) => {
                        if matches!(signal, Signal::Offer { .. }) {
                            *stage = (*stage).max(DialStage::OfferReceived);
                            timings.offer_ms = timings.offer_ms.or_else(ms);
                        }
                        if let Err(e) = peer.handle_signal(signal) {
                            tracing::warn!("failed to apply signal: {e}");
                        }
                    }
                    Some(ServerMsg::Error { message }) => ui.status(&format!("error: {message}")),
                    Some(ServerMsg::RobotDisconnected { robot }) => {
                        anyhow::bail!("robot {robot} disconnected")
                    }
                    Some(_) => {}
                    None => anyhow::bail!("signalling closed"),
                },
                ev = peer.recv_event() => match ev {
                    Some(PeerEvent::LocalDescription(sig)) => {
                        tx.send(&ClientMsg::Signal { signal: sig }).await?;
                        *stage = (*stage).max(DialStage::AnswerSent);
                        timings.answer_ms = timings.answer_ms.or_else(ms);
                    }
                    Some(PeerEvent::LocalIce(sig)) => {
                        tx.send(&ClientMsg::Signal { signal: sig }).await?;
                    }
                    Some(PeerEvent::DataChannelOpen) => {
                        *stage = DialStage::Ready;
                        timings.ready_ms = ms();
                        return Ok(());
                    }
                    Some(_) => {}
                    None => anyhow::bail!("peer closed"),
                },
            }
        }
    })
    .await
    .context("data channel did not open in time")?
}

/// The shared answerer loop: relay signalling, render frames/telemetry, forward
/// operator control. Identical over the coordinator and direct transports.
async fn run_answer_loop(
    link: Link,
    ui: Arc<dyn UiSink>,
    control_rx: &mut mpsc::UnboundedReceiver<Input>,
    gate: &mut Gate,
) -> Result<()> {
    let Link {
        peer,
        mut tx,
        mut rx,
        path,
        started,
        timings,
    } = link;
    // Metric instruments — no-ops until a global meter provider is installed.
    let meter = vantage_observability::opentelemetry::global::meter("vantage-client");
    let frames_rx = meter.u64_counter("vantage.client.frames_received").build();
    let telemetry_rx = meter
        .u64_counter("vantage.client.telemetry_received")
        .build();

    // Frame pump: decoded frames -> UI.
    let pump = {
        let peer = peer.clone();
        let ui = ui.clone();
        let frames_rx = frames_rx.clone();
        tokio::spawn(async move {
            while let Some(frame) = peer.recv_frame().await {
                frames_rx.add(1, &[]);
                ui.frame(frame);
            }
        })
    };

    let stats = tokio::spawn(sample_stream(peer.clone()));

    // Made alongside the loop: waiting for video must not delay an early Stop.
    // shortcut: a session that ends before this is ready reports no dial; finish it
    // on exit if short sessions need to show up in the dial metrics.
    let report = async {
        peer.wait_first_frame(FIRST_FRAME_GRACE).await;
        dial_report(path, DialStage::Ready, started, timings, &Ok(peer.clone())).await
    };
    tokio::pin!(report);
    let mut reported = false;

    let send = |msg: ControlMsg| {
        if let Err(e) = peer.send_control(&msg) {
            tracing::warn!("control send failed: {e}");
        }
    };
    let mut control_closed = false;
    let mut keepalive = tokio::time::interval(WS_KEEPALIVE_INTERVAL);
    let mut ping_failures = 0u32;
    // The software stop state on screen, and when it goes stale.
    let mut stop_shown = None;
    let mut stop_expiry = tokio::time::Instant::now();
    loop {
        tokio::select! {
            msg = rx.recv::<ServerMsg>() => {
                match msg? {
                    Some(ServerMsg::Signal { signal, .. }) => {
                        if let Err(e) = peer.handle_signal(signal) {
                            ui.status(&format!("signal error: {e}"));
                            tracing::warn!("failed to apply signal: {e}");
                        }
                    }
                    Some(ServerMsg::Error { message }) => ui.status(&format!("error: {message}")),
                    Some(ServerMsg::RobotDisconnected { robot }) => {
                        ui.status(&format!("robot {robot} disconnected"));
                        tracing::warn!("robot {robot} disconnected — ending session");
                        break;
                    }
                    Some(_) => {}
                    None => { ui.status("connection closed"); break; }
                }
            }
            ev = peer.recv_event() => {
                match ev {
                    Some(PeerEvent::LocalDescription(sig)) | Some(PeerEvent::LocalIce(sig)) => {
                        tx.send(&ClientMsg::Signal { signal: sig }).await?;
                    }
                    Some(PeerEvent::DataChannelOpen) => ui.status("connected"),
                    Some(PeerEvent::DataMessage(bytes)) => {
                        if let Ok(info) = codec::decode::<DeviceInfo>(&bytes) {
                            telemetry_rx.add(1, &[]);
                            ui.telemetry(&info);
                            stop_expiry = tokio::time::Instant::now() + TELEMETRY_TTL;
                            if stop_shown != Some(info.stop_latched) {
                                stop_shown = Some(info.stop_latched);
                                ui.stop_state(info.stop_latched);
                            }
                        }
                    }
                    // Control is client->robot only; nothing arrives here.
                    Some(PeerEvent::Control(_)) => {}
                    Some(PeerEvent::Command(bytes)) => match codec::decode::<CommandResult>(&bytes) {
                        Ok(CommandResult { id, result: Ok(()) }) => tracing::info!("command {id} accepted by the robot"),
                        Ok(CommandResult { id, result: Err(e) }) => {
                            ui.status(&format!("command failed: {e}"));
                            tracing::warn!("command {id} failed: {e}");
                        }
                        Err(e) => tracing::warn!("bad command result: {e}"),
                    },
                    None => {}
                }
            }
            // Operator input (keyboard / headless stub) -> robot control channel.
            cmd = control_rx.recv(), if !control_closed => {
                match cmd {
                    Some(input) => {
                        // Open the gate first, so a waiting Stop goes out before this.
                        if let Some(stop) = peer.marks().command_open.and_then(|at| gate.open(at)) {
                            send(stop);
                        }
                        if let Some(msg) = gate.admit(input) {
                            send(msg);
                        }
                    }
                    None => control_closed = true,
                }
            }
            at = peer.wait_command_open(), if !gate.is_open() => {
                if let Some(stop) = gate.open(at) {
                    send(stop);
                }
            }
            report = &mut report, if !reported => {
                reported = true;
                // On the LAN there is no coordinator to tell; the metrics are recorded.
                if path == COORDINATOR {
                    send_report(&mut tx, report).await;
                }
            }
            _ = tokio::time::sleep_until(stop_expiry), if stop_shown.is_some() => {
                stop_shown = None;
                ui.stop_state(None);
                ui.telemetry_lost();
            }
            _ = keepalive.tick() => {
                match tx.send_ping().await {
                    Ok(()) => ping_failures = 0,
                    Err(e) => {
                        ping_failures += 1;
                        tracing::warn!("ws keepalive failed ({ping_failures}/{MAX_PING_FAILURES}): {e}");
                        if ping_failures >= MAX_PING_FAILURES {
                            ui.status("connection lost (keepalive failed)");
                            break;
                        }
                    }
                }
            }
        }
    }
    pump.abort();
    stats.abort();
    peer.shutdown();
    Ok(())
}

/// Sample inbound video RTP stats into metrics every `STATS_INTERVAL`. Runs as its
/// own task so a slow `get-stats` never delays operator control.
async fn sample_stream(peer: Arc<Peer>) {
    let meter = vantage_observability::opentelemetry::global::meter("vantage-client");
    let bitrate = meter
        .f64_gauge("vantage.client.video_bitrate")
        .with_unit("kbit/s")
        .build();
    let lost = meter
        .u64_counter("vantage.client.video_packets_lost")
        .build();
    let jitter = meter
        .f64_gauge("vantage.client.video_jitter")
        .with_unit("ms")
        .build();
    let mut tick = tokio::time::interval(STATS_INTERVAL);
    let mut prev: Option<(Instant, vantage_signalling::peer::RtpStats)> = None;
    loop {
        tick.tick().await;
        let Some(now) = peer.rtp_stats().await else {
            continue;
        };
        let at = Instant::now();
        if let Some((t, p)) = prev {
            let secs = at.duration_since(t).as_secs_f64();
            let bits = now.bytes.saturating_sub(p.bytes) as f64 * 8.0;
            bitrate.record(bits / secs / 1000.0, &[]);
            lost.add(
                now.packets_lost.saturating_sub(p.packets_lost).max(0) as u64,
                &[],
            );
        }
        if let Some(j) = now.jitter_s {
            jitter.record(j * 1000.0, &[]);
        }
        prev = Some((at, now));
    }
}

pub(crate) async fn fetch_ice(coord: &str, token: Option<&str>) -> Result<Vec<IceServer>> {
    let http = coord.replacen("ws", "http", 1);
    let mut req = reqwest::Client::new().get(format!("{http}/ice"));
    if let Some(t) = token {
        req = req.bearer_auth(t);
    }
    let servers = req
        .send()
        .await?
        .error_for_status()?
        .json::<Vec<IceServer>>()
        .await?;
    Ok(servers)
}

#[cfg(test)]
pub mod test_sink {
    use super::*;
    use std::sync::Mutex;

    /// Records what the operator is told about their input and the telemetry.
    #[derive(Default)]
    pub struct TestSink {
        notes: Mutex<Vec<&'static str>>,
        pub open: tokio::sync::Notify,
        /// Whether the telemetry on screen is current; `None` before the first.
        pub telemetry_current: tokio::sync::watch::Sender<Option<bool>>,
    }
    impl TestSink {
        pub fn last_note(&self) -> &'static str {
            self.notes.lock().unwrap().last().copied().unwrap_or("")
        }
    }
    impl UiSink for TestSink {
        fn frame(&self, _: VideoFrame) {}
        fn telemetry(&self, _: &DeviceInfo) {
            self.telemetry_current.send_replace(Some(true));
        }
        fn telemetry_lost(&self) {
            self.telemetry_current.send_replace(Some(false));
        }
        fn stop_state(&self, _: Option<bool>) {}
        fn status(&self, _: &str) {}
        fn input_note(&self, note: &'static str) {
            self.notes.lock().unwrap().push(note);
        }
        fn input_open(&self) {
            self.open.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_sink::TestSink;
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use vantage_protocol::signalling::RobotInfo;
    use vantage_protocol::{Command, ControlEnvelope, RobotId, SessionId, Teleop};
    use vantage_signalling::robot_media::RobotMedia;
    use vantage_signalling::ws::PeerWs;

    #[test]
    fn missing_stop_state_reads_as_unknown_not_as_not_stopped() {
        let old =
            br#"{"cpu_percent":1.0,"mem_used_mb":2,"mem_total_mb":3,"temps":[],"uptime_s":4}"#;
        let info: DeviceInfo = codec::decode(old).unwrap();
        let text = stop_text(info.stop_latched);
        assert!(text.contains("unknown"), "{text}");
        assert_ne!(text, stop_text(Some(false)));
        assert!(stop_text(Some(true)).contains("Resume (R)"));
    }

    #[tokio::test]
    async fn first_ok_takes_the_first_success() {
        let slow_ok = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok("slow")
        };
        let fast_err = async { anyhow::bail!("down") };
        assert_eq!(first_ok(fast_err, slow_ok).await.unwrap(), "slow");

        let fast_ok = async { Ok("fast") };
        let never = std::future::pending::<Result<&str>>();
        assert_eq!(first_ok(never, fast_ok).await.unwrap(), "fast");
    }

    #[tokio::test]
    async fn first_ok_reports_both_errors() {
        let a = async { Err::<(), _>(anyhow::anyhow!("a failed")) };
        let b = async { Err::<(), _>(anyhow::anyhow!("b failed")) };
        let msg = first_ok(a, b).await.unwrap_err().to_string();
        assert!(
            msg.contains("a failed") && msg.contains("b failed"),
            "{msg}"
        );
    }

    /// A stand-in coordinator with one in-process robot, reached over real WebRTC on
    /// this machine. It sends telemetry once and hangs up when the receiver is dropped.
    /// Returns its URL and every operator message the robot receives.
    async fn stub_robot() -> (String, mpsc::UnboundedReceiver<ControlMsg>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (got_tx, got_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let (ws, _) = listener.accept().await.unwrap();
            let (mut tx, mut rx) = PeerWs::accept(ws).await.unwrap().split();
            // The client fetches `/ice` over plain HTTP from the same address.
            tokio::spawn(async move {
                while let Ok((mut http, _)) = listener.accept().await {
                    let _ = http.read(&mut [0; 1024]).await;
                    let _ = http
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n[]",
                        )
                        .await;
                }
            });
            let media = RobotMedia::new(&[]).unwrap();
            let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
            let mut consumer = None;
            loop {
                tokio::select! {
                    _ = got_tx.closed() => return,
                    msg = rx.recv::<ClientMsg>() => match msg {
                        Ok(Some(ClientMsg::ListRobots)) => {
                            let robot = RobotInfo {
                                id: RobotId("r".into()),
                                name: "r".into(),
                                capabilities: vec![],
                            };
                            tx.send(&ServerMsg::RobotList { robots: vec![robot] }).await.unwrap();
                        }
                        Ok(Some(ClientMsg::Connect { .. })) => {
                            let session = SessionId("s".into());
                            consumer = Some(media.add_consumer(session, ev_tx.clone()).unwrap());
                        }
                        Ok(Some(ClientMsg::Signal { signal })) => {
                            consumer.as_ref().unwrap().handle_signal(signal).unwrap();
                        }
                        Ok(Some(_)) => {}
                        _ => return,
                    },
                    Some((_, ev)) = ev_rx.recv() => match ev {
                        PeerEvent::LocalDescription(signal) | PeerEvent::LocalIce(signal) => {
                            let _ = tx.send(&ServerMsg::Signal { from: None, signal }).await;
                        }
                        PeerEvent::DataChannelOpen => {
                            let info = br#"{"cpu_percent":1.0,"mem_used_mb":2,"mem_total_mb":3,"temps":[],"uptime_s":4}"#;
                            consumer.as_ref().unwrap().send_data(info).unwrap();
                        }
                        PeerEvent::Control(b) | PeerEvent::Command(b) => {
                            let env = codec::decode::<ControlEnvelope>(&b).unwrap();
                            let _ = got_tx.send(env.msg);
                        }
                        _ => {}
                    },
                }
            }
        });
        (url, got_rx)
    }

    /// Run a session against `url` only: no mDNS, so it can never reach a real robot.
    fn start(
        url: String,
        ui: Arc<TestSink>,
        control_rx: mpsc::UnboundedReceiver<Input>,
    ) -> tokio::task::JoinHandle<Result<()>> {
        tokio::spawn(async move {
            let dial = via_coordinator(&url, None, ui.as_ref());
            run_dialled(dial, ui.clone(), control_rx).await
        })
    }

    async fn next_msg(robot: &mut mpsc::UnboundedReceiver<ControlMsg>) -> ControlMsg {
        tokio::time::timeout(Duration::from_secs(30), robot.recv())
            .await
            .expect("the robot receives a message")
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn keys_pressed_while_connecting_never_reach_the_robot_except_stop() {
        let (url, mut robot) = stub_robot().await;
        let (keys, control_rx) = mpsc::unbounded_channel();
        let forward = Teleop::Move {
            linear: 1.0,
            angular: 0.0,
        };
        for msg in [
            ControlMsg::from(forward),
            Command::Stop.into(),
            Command::Resume.into(),
        ] {
            keys.send(Input::now(msg)).ok().unwrap();
        }
        let ui = Arc::new(TestSink::default());
        let session = start(url, ui.clone(), control_rx);

        let mut got = vec![next_msg(&mut robot).await];
        while let Ok(Some(msg)) = tokio::time::timeout(Duration::from_secs(1), robot.recv()).await {
            got.push(msg);
        }
        assert_eq!(got, [Command::Stop.into()]);

        // The same key works once the channel is open.
        keys.send(Input::now(Command::Resume)).ok().unwrap();
        assert_eq!(next_msg(&mut robot).await, Command::Resume.into());
        session.abort();
    }

    #[tokio::test]
    async fn a_failed_dial_reports_an_unsent_stop() {
        let (keys, control_rx) = mpsc::unbounded_channel();
        let ui = Arc::new(TestSink::default());
        keys.send(Input::now(Command::Stop)).ok().unwrap();
        let dial = async { Err(anyhow::anyhow!("no robots online")) };
        let result = run_dialled(dial, ui.clone(), control_rx).await;
        assert!(result.is_err());
        assert_eq!(ui.last_note(), crate::input::STOP_LOST);
        assert!(keys.send(Input::now(Command::Stop)).is_err());
    }

    async fn wait_telemetry(ui: &TestSink, current: bool) {
        let mut seen = ui.telemetry_current.subscribe();
        tokio::time::timeout(
            Duration::from_secs(30),
            seen.wait_for(|now| *now == Some(current)),
        )
        .await
        .unwrap_or_else(|_| panic!("telemetry never became current={current}"))
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn telemetry_that_stops_is_marked_out_of_date() {
        let (url, _robot) = stub_robot().await;
        let (_keys, control_rx) = mpsc::unbounded_channel();
        let ui = Arc::new(TestSink::default());
        let session = start(url, ui.clone(), control_rx);
        wait_telemetry(&ui, true).await;
        wait_telemetry(&ui, false).await;
        assert!(!session.is_finished(), "only the telemetry has stopped");
        session.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_session_that_ends_marks_telemetry_out_of_date() {
        let (url, robot) = stub_robot().await;
        let (_keys, control_rx) = mpsc::unbounded_channel();
        let ui = Arc::new(TestSink::default());
        let session = start(url, ui.clone(), control_rx);
        wait_telemetry(&ui, true).await;
        // Well before the telemetry would expire on its own.
        drop(robot);
        let _ = session.await.unwrap();
        assert_eq!(*ui.telemetry_current.borrow(), Some(false));
    }

    /// The headless client waits for the open, so its Resume is delivered.
    #[tokio::test(flavor = "multi_thread")]
    async fn headless_control_resumes_then_moves() {
        let (url, mut robot) = stub_robot().await;
        let (keys, control_rx) = mpsc::unbounded_channel();
        let ui = Arc::new(TestSink::default());
        let session = start(url, ui.clone(), control_rx);
        let headless =
            tokio::spawn(
                async move { crate::drive_headless(keys, &ui.open, "move", None, true).await },
            );
        let forward = Teleop::Move {
            linear: 0.5,
            angular: 0.0,
        };
        // The channels are not ordered against each other, so the first move may
        // overtake the Resume; the robot then ignores it and acts on the next.
        loop {
            match next_msg(&mut robot).await {
                ControlMsg::Command(Command::Resume) => break,
                msg => assert_eq!(msg, forward.into()),
            }
        }
        assert_eq!(next_msg(&mut robot).await, forward.into());
        headless.abort();
        session.abort();
    }
}
