#[allow(dead_code)]
// the ROS entry points are wired only under --features ros; the logic is unit-tested either way
mod cmd_vel;
mod control;
mod discovery;
mod ice;
mod metrics;
mod safety;
mod telemetry;

#[allow(dead_code)] // used by ros/mod.rs under --features ros; exercised by unit tests otherwise
mod convert;

#[cfg(feature = "ros")]
mod ros;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use vantage_protocol::codec;
use vantage_protocol::signalling::{RobotInfo, RobotMsg, ServerMsg, default_ice};
use vantage_protocol::{RobotId, SessionId};
use vantage_signalling::peer::PeerEvent;
use vantage_signalling::robot_media::{Consumer, RobotMedia};
use vantage_signalling::tunnel::TunnelConfig;
use vantage_signalling::ws::CoordinatorWs;

use metrics::RobotMetrics;
use telemetry::Sampler;

#[tokio::main]
async fn main() -> Result<()> {
    #[cfg(feature = "ros")]
    {
        use futures_util::FutureExt;
        // Caught so a panic takes the same way out; `run` has dropped its locals by then.
        ros::exit(std::panic::AssertUnwindSafe(run()).catch_unwind().await)
    }
    #[cfg(not(feature = "ros"))]
    run().await
}

async fn run() -> Result<()> {
    let _otel = vantage_observability::init("vantage-robot");

    let coord =
        std::env::var("VANTAGE_COORDINATOR").unwrap_or_else(|_| "ws://localhost:8080".into());
    let id = RobotId(std::env::var("VANTAGE_ROBOT_ID").unwrap_or_else(|_| "robot-1".into()));
    let token = std::env::var("VANTAGE_COORDINATOR_TOKEN")
        .ok()
        .filter(|t| !t.is_empty());

    // Driving the base from teleop over cmd_vel: off unless a topic is
    // configured; a topic without (valid) limits refuses to start here rather
    // than drive unbounded.
    #[cfg(feature = "ros")]
    let cmd_vel = cmd_vel::CmdVel::from_env()?;
    #[cfg(not(feature = "ros"))]
    let cmd_vel = {
        if std::env::var(cmd_vel::TOPIC_VAR)
            .ok()
            .filter(|t| !t.is_empty())
            .is_some()
        {
            tracing::warn!(
                "ignoring {}: cmd_vel driving needs vantage-robot built with --features ros",
                cmd_vel::TOPIC_VAR
            );
        }
        None
    };

    // ICE is fetched from the coordinator, but on the offline LAN path the coordinator
    // is unreachable — fall back to STUN-only (host candidates carry the LAN).
    let fetched = ice::fetch_ice(&coord, token.as_deref(), &id).await;
    let ice_ok = fetched.is_ok();
    let ice = fetched.unwrap_or_else(|e| {
        tracing::warn!("ICE fetch failed ({e}) — using STUN-only defaults until it succeeds");
        default_ice()
    });
    // Tunnels are off unless VANTAGE_TUNNELS or VANTAGE_SSH_ENABLE allowlists
    // some; only allowlisted ones are advertised. A bad list stops startup.
    let tunnels = TunnelConfig::from_env()?;
    for ep in tunnels.endpoints() {
        tracing::info!(
            "tunnel '{}' enabled -> {} (max {} per session, connect timeout {:?})",
            ep.name,
            ep.target,
            ep.max_channels,
            ep.connect_timeout
        );
    }
    let mut capabilities = vec!["telemetry".to_string()];
    capabilities.extend(tunnels.capabilities());
    let robot_info = RobotInfo {
        id: id.clone(),
        name: std::env::var("VANTAGE_ROBOT_NAME").unwrap_or_else(|_| "Atlas".into()),
        capabilities,
    };

    // ONE shared capture/encode engine: camera → tee → encode-once → rtptee fan-out,
    // plus the raw pre-encode branch. Built (and PLAYed) once; encoder runs once.
    // The same engine serves both the coordinator and LAN paths, so tunnels apply to both.
    let media = Arc::new(RobotMedia::new(&ice)?.with_tunnels(tunnels));
    // Minted TURN credentials expire: refresh in the background so adding a
    // consumer never waits on the coordinator.
    {
        let (media, coord, token, id) = (media.clone(), coord.clone(), token.clone(), id.clone());
        tokio::spawn(async move {
            let (mut ice, mut ok) = (ice, ice_ok);
            loop {
                let wait = if ok {
                    // Nothing expires (STUN only, or static TURN credentials).
                    let Some(w) = ice::refresh_after(&ice, std::time::SystemTime::now()) else {
                        break;
                    };
                    w
                } else {
                    ice::RETRY
                };
                tokio::time::sleep(wait).await;
                match ice::fetch_ice(&coord, token.as_deref(), &id).await {
                    Ok(fresh) => {
                        media.set_ice_servers(fresh.clone());
                        (ice, ok) = (fresh, true);
                    }
                    Err(e) => {
                        tracing::warn!("ICE fetch failed ({e}); retrying in {:?}", ice::RETRY);
                        ok = false;
                    }
                }
            }
        });
    }
    // Robot-wide Stop latch, shared by the coordinator, lane and LAN paths.
    let stop = control::StopLatch::default();
    tracing::warn!(
        "software stop latched at startup: teleop is ignored until an operator sends Resume"
    );
    let mut sampler = Sampler::new()?;
    let metrics = RobotMetrics::new();

    // From here on a stop is held until ROS setup is done: dying inside it can leave
    // a half-made Fast DDS file in /dev/shm that hangs other ROS programs.
    let mut shutdown = ShutdownSignal::new()?;
    // ROS bridge, on its own spin thread: subscribes when the video source is ROS,
    // else drains the raw (pre-encode) branch into ~/image_raw. recv_raw_frame locks
    // one receiver, so exactly one drain owns it.
    #[cfg(feature = "ros")]
    let robot_state = {
        let limit = tokio::spawn(limit_held_stop(ShutdownSignal::new()?));
        let started = ros::start(&media, &metrics, cmd_vel.clone());
        // Awaited, so the limit cannot cut anything short after ROS setup.
        limit.abort();
        let _ = limit.await;
        Some(started?)
    };
    #[cfg(not(feature = "ros"))]
    let robot_state: Option<telemetry::RobotState> = {
        anyhow::ensure!(
            media.frame_input().is_none(),
            "VANTAGE_VIDEO_SOURCE=ros needs vantage-robot built with --features ros"
        );
        let ignored: Vec<_> = [
            "VANTAGE_ROS_BATTERY_TOPIC",
            "VANTAGE_ROS_DIAGNOSTICS_TOPIC",
            "VANTAGE_ROS_JOINT_STATES_TOPIC",
        ]
        .into_iter()
        .filter(|var| std::env::var_os(var).is_some_and(|topic| !topic.is_empty()))
        .collect();
        if !ignored.is_empty() {
            tracing::warn!(
                "ignoring {}: needs vantage-robot built with --features ros",
                ignored.join(", ")
            );
        }
        let media_raw = media.clone();
        let metrics = metrics.clone();
        tokio::spawn(async move {
            let mut n: u64 = 0;
            while let Some(frame) = media_raw.recv_raw_frame().await {
                n += 1;
                metrics.frame_published();
                if n == 1 || n.is_multiple_of(30) {
                    tracing::info!(
                        "raw frame {}x{} {} (#{n})",
                        frame.width,
                        frame.height,
                        frame.encoding
                    );
                }
            }
            tracing::warn!("raw-frame drain task exited");
        });
        None
    };
    sampler.robot_state = robot_state.clone();

    // LAN fast path: direct signalling listener + mDNS advertisement, independent of
    // the coordinator so an offline LAN client can still discover and connect.
    // Checked here so a typo stops the robot instead of advertising everything.
    let addrs = vantage_signalling::interfaces::from_env()?;
    let _mdns = match discovery::DirectAuth::from_env() {
        Some(auth) => {
            if matches!(auth, discovery::DirectAuth::Open) {
                tracing::warn!(
                    "VANTAGE_DIRECT_INSECURE set — direct LAN path is UNAUTHENTICATED: \
                     anyone on the network can teleop this robot and open its tunnels"
                );
            }
            let direct_port = discovery::serve_direct(
                media.clone(),
                stop.clone(),
                auth,
                robot_state,
                cmd_vel.clone(),
            )
            .await?;
            match discovery::advertise(&robot_info, direct_port, &addrs) {
                Ok(daemon) => Some(daemon),
                Err(e) => {
                    tracing::warn!("mDNS advertise failed: {e}");
                    None
                }
            }
        }
        None => {
            tracing::warn!(
                "VANTAGE_DIRECT_SECRET not set — direct LAN path and mDNS advert are off \
                 (set VANTAGE_DIRECT_INSECURE=1 to run it unauthenticated)"
            );
            None
        }
    };

    // Coordinator path (primary). LAN clients are served whether or not it is up.
    let url = format!("{coord}/ws/robot");
    let mut down = false;
    loop {
        let dialled = tokio::select! {
            biased;
            _ = shutdown.recv() => break,
            r = dial(&url, token.as_deref(), &robot_info) => r,
        };
        match dialled {
            Ok(ws) => {
                down = false;
                tracing::info!("registered as {id}");
                if serve(
                    ws,
                    &media,
                    &stop,
                    &mut sampler,
                    &metrics,
                    &mut shutdown,
                    &cmd_vel,
                )
                .await
                {
                    break;
                }
                tracing::warn!("coordinator link lost — redialling every {REDIAL:?}");
            }
            // Once per outage, not once per attempt.
            Err(e) if !down => {
                down = true;
                tracing::warn!("coordinator unreachable ({e:#}) — redialling every {REDIAL:?}");
            }
            Err(e) => tracing::debug!("coordinator still unreachable ({e:#})"),
        }
        tokio::select! {
            _ = shutdown.recv() => break,
            _ = tokio::time::sleep(REDIAL) => {}
        }
    }
    tracing::info!("shutdown signal received");
    stop_media(media).await;
    Ok(())
}

/// Wait between attempts to reach the coordinator.
const REDIAL: Duration = Duration::from_secs(5);

/// Longest a dial may take, so one that is never answered is retried.
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);

/// The coordinator answers the ping sent with each heartbeat (every 5 s), so this
/// long without a frame means the link is dead even if the socket still looks open.
const COORDINATOR_SILENCE: Duration = Duration::from_secs(20);

/// Connect to the coordinator and register.
async fn dial(url: &str, token: Option<&str>, info: &RobotInfo) -> Result<CoordinatorWs> {
    tokio::time::timeout(DIAL_TIMEOUT, async {
        let mut ws = CoordinatorWs::connect_with_token(url, token).await?;
        ws.send(&RobotMsg::Register(info.clone())).await?;
        Ok(ws)
    })
    .await
    .context("no answer in time")?
}

/// Serve operators over one coordinator link until it drops, then end their
/// sessions. Returns true if a shutdown signal ended it.
async fn serve(
    ws: CoordinatorWs,
    media: &RobotMedia,
    stop: &control::StopLatch,
    sampler: &mut Sampler,
    metrics: &RobotMetrics,
    shutdown: &mut ShutdownSignal,
    cmd_vel: &Option<Arc<cmd_vel::CmdVel>>,
) -> bool {
    let (mut tx, mut rx) = ws.split();
    // Sessions whose telemetry data channel is open.
    let mut dc_open: std::collections::HashSet<SessionId> = std::collections::HashSet::new();
    // Teleop disconnect failsafe: no command is acted on unless its session is live.
    let mut control = control::Control::new(stop.clone(), cmd_vel.clone());
    // Shared, session-tagged event channel: every Consumer forwards its PeerEvents
    // here so the single loop below selects over all consumers at once.
    let (events_tx, mut events_rx) =
        tokio::sync::mpsc::unbounded_channel::<(SessionId, PeerEvent)>();
    let mut consumers: HashMap<SessionId, Consumer> = HashMap::new();
    // Control-lane sessions (no WebRTC) that asked for telemetry.
    let mut lane_telemetry: std::collections::HashSet<SessionId> = Default::default();

    // Outbound writes are pumped through a bounded channel by a dedicated task so a
    // blocked coordinator socket write can never stall the select loop below (in
    // particular the watchdog_tick arm, which must always fire on schedule).
    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<RobotMsg>(64);
    let pump = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            let beat = matches!(msg, RobotMsg::Heartbeat);
            if tx.send(&msg).await.is_err() || beat && tx.send_ping().await.is_err() {
                break;
            }
        }
    });

    let mut heartbeat = tokio::time::interval(Duration::from_secs(5));
    let mut telemetry_tick = tokio::time::interval(Duration::from_secs(1));
    let mut stop_changes = stop.subscribe();
    // Poll the failsafe often relative to CONTROL_TIMEOUT (500ms) so a stale session
    // trips promptly.
    let mut watchdog_tick = tokio::time::interval(Duration::from_millis(100));

    let mut received_shutdown = false;
    loop {
        tokio::select! {
            // Coordinator -> robot
            msg = rx.recv::<ServerMsg>() => {
                match msg {
                    Err(e) => { tracing::warn!("bad frame from coordinator ({e})"); break; }
                    Ok(None) => { tracing::info!("coordinator closed"); break; }
                    Ok(Some(ServerMsg::ClientConnected { session: s })) => {
                        tracing::info!("client connected: {s}");
                        if let Some(old) = consumers.remove(&s) {
                            tracing::warn!("duplicate ClientConnected for {s}; replacing consumer");
                            media.remove_consumer(old);
                        }
                        let c = match media.add_consumer(s.clone(), events_tx.clone()) {
                            Ok(c) => c,
                            Err(e) => { tracing::warn!("failed to add consumer for {s}: {e}"); continue; }
                        };
                        control.watchdog.arm(s.clone(), std::time::Instant::now());
                        // A replacement client starts a new seq/epoch; stale
                        // freshness state would judge all its commands OutOfOrder.
                        control.freshness.forget(&s);
                        consumers.insert(s, c);
                    }
                    Ok(Some(ServerMsg::ClientDisconnected { session: s })) => {
                        tracing::info!("client disconnected: {s}");
                        if let Some(c) = consumers.remove(&s) {
                            media.remove_consumer(c);
                        }
                        control.watchdog.disarm(&s);
                        control.freshness.forget(&s);
                        if let Some(cv) = &control.cmd_vel {
                            cv.on_session_lost(&s);
                        }
                        tracing::warn!("safe-state entered: {s} (disconnect)");
                        dc_open.remove(&s);
                        lane_telemetry.remove(&s);
                    }
                    // Control lane (#71): same dispatcher as the command data channel.
                    Ok(Some(ServerMsg::Command { from, id, cmd })) => {
                        let result = control.execute(&from, id, cmd);
                        if out_tx.try_send(RobotMsg::CommandResult { to: from, result }).is_err() {
                            tracing::warn!("coordinator outbound full/closed — dropping command result");
                        }
                    }
                    Ok(Some(ServerMsg::SubscribeTelemetry { from })) => {
                        tracing::info!("control-lane telemetry for {from}");
                        lane_telemetry.insert(from);
                    }
                    Ok(Some(ServerMsg::Signal { from: Some(s), signal })) => {
                        if let Some(c) = consumers.get(&s)
                            && let Err(e) = c.handle_signal(signal)
                        {
                            tracing::warn!("failed to apply signal for {s}: {e}");
                        }
                    }
                    Ok(Some(ServerMsg::Signal { from: None, .. })) => {}
                    Ok(Some(ServerMsg::Error { message })) => tracing::warn!("coordinator error: {message}"),
                    Ok(_) => {}
                }
            }
            // Consumers -> coordinator / local  (merged, session-tagged)
            ev = events_rx.recv() => {
                match ev {
                    Some((s, PeerEvent::LocalDescription(sig))) | Some((s, PeerEvent::LocalIce(sig))) => {
                        if out_tx.try_send(RobotMsg::Signal { to: s.clone(), signal: sig }).is_err() {
                            tracing::warn!("coordinator outbound full/closed — dropping signal for {s}");
                        }
                    }
                    Some((s, PeerEvent::DataChannelOpen)) => {
                        tracing::info!("data channel open: {s}");
                        dc_open.insert(s);
                    }
                    Some((_, PeerEvent::DataMessage(_))) => { /* telemetry is robot->client only */ }
                    Some((s, PeerEvent::Control(bytes))) => control.on_teleop(&s, &bytes),
                    Some((s, PeerEvent::Command(bytes))) => {
                        if let Some(result) = control.on_command(&s, &bytes)
                            && let Some(c) = consumers.get(&s)
                            && let Err(e) = c.send_command_result(&result)
                        {
                            tracing::warn!("command result send failed for {s}: {e}");
                        }
                    }
                    None => {}
                }
            }
            _ = watchdog_tick.tick() => {
                for (s, reason) in control.watchdog.tick(std::time::Instant::now()) {
                    tracing::warn!("safe-state entered: {s} ({reason})");
                    // If this session was driving, cmd_vel zeroes for its window
                    // and then goes silent; teleop from it is no longer acted on.
                    if let Some(cv) = &control.cmd_vel {
                        cv.on_session_lost(&s);
                    }
                }
            }
            _ = heartbeat.tick() => {
                if rx.silence() > COORDINATOR_SILENCE {
                    tracing::warn!("coordinator silent for {:?}", rx.silence());
                    break;
                }
                let _ = out_tx.try_send(RobotMsg::Heartbeat);
            }
            // Tell every operator at once instead of at the next tick.
            Ok(()) = stop_changes.changed() => telemetry_tick.reset_immediately(),
            _ = telemetry_tick.tick() => {
                let info = sampler.sample(stop.is_latched());
                metrics.record_device(&info);
                for (s, c) in &consumers {
                    if dc_open.contains(s) {
                        metrics.record_stream(c, "coordinator");
                    }
                }
                for s in &lane_telemetry {
                    let _ = out_tx.try_send(RobotMsg::Telemetry { to: s.clone(), info: info.clone() });
                }
                match codec::encode(&info) {
                    Ok(bytes) => {
                        for (s, c) in &consumers {
                            if dc_open.contains(s)
                                && let Err(e) = c.send_data(&bytes)
                            {
                                tracing::warn!("telemetry send failed for {s}: {e}");
                            }
                        }
                    }
                    Err(e) => tracing::warn!("telemetry encode failed: {e}"),
                }
            }
            _ = shutdown.recv() => {
                received_shutdown = true;
                break;
            }
        }
    }

    pump.abort();
    for (s, c) in consumers.drain() {
        control.watchdog.disarm(&s);
        control.freshness.forget(&s);
        if let Some(cv) = &control.cmd_vel {
            cv.on_session_lost(&s);
        }
        media.remove_consumer(c);
    }
    received_shutdown
}

/// Stop the media engine off the async runtime: it can wait up to 5 s, and LAN
/// sessions' watchdogs must keep running meanwhile.
async fn stop_media(media: Arc<RobotMedia>) {
    if let Err(e) = tokio::task::spawn_blocking(move || media.shutdown()).await {
        tracing::error!("media shutdown failed: {e}");
    }
}

/// Ctrl-C or SIGTERM. Once one exists, neither ends the process by itself, and
/// one that arrives before `recv` is kept for it.
struct ShutdownSignal {
    #[cfg(unix)]
    int: tokio::signal::unix::Signal,
    #[cfg(unix)]
    term: tokio::signal::unix::Signal,
}

impl ShutdownSignal {
    fn new() -> std::io::Result<Self> {
        #[cfg(unix)]
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self {
            #[cfg(unix)]
            int: signal(SignalKind::interrupt())?,
            #[cfg(unix)]
            term: signal(SignalKind::terminate())?,
        })
    }

    async fn recv(&mut self) {
        #[cfg(unix)]
        tokio::select! { _ = self.int.recv() => {}, _ = self.term.recv() => {} }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// ROS setup takes well under a second, but can hang for good, for one on a
/// half-made file from a killed program. Give up on it 5 s after a stop.
#[cfg(feature = "ros")]
async fn limit_held_stop(mut shutdown: ShutdownSignal) {
    shutdown.recv().await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    ros::exit(Ok(Err(anyhow::anyhow!(
        "ROS setup still running 5 s after a shutdown signal; exiting without it"
    ))))
}
