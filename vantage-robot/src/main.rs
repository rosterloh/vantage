mod commands;
mod discovery;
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

use anyhow::Result;
use vantage_protocol::codec;
use vantage_protocol::signalling::{IceServer, RobotInfo, RobotMsg, ServerMsg, default_ice};
use vantage_protocol::{RobotId, SessionId};
use vantage_signalling::peer::PeerEvent;
use vantage_signalling::robot_media::{Consumer, RobotMedia};
use vantage_signalling::tunnel::SshTunnelConfig;
use vantage_signalling::ws::CoordinatorWs;

use metrics::RobotMetrics;
use safety::{Admit, Freshness, Watchdog};
use telemetry::Sampler;

#[tokio::main]
async fn main() -> Result<()> {
    let _otel = vantage_observability::init("vantage-robot");

    let coord =
        std::env::var("VANTAGE_COORDINATOR").unwrap_or_else(|_| "ws://localhost:8080".into());
    let id = RobotId(std::env::var("VANTAGE_ROBOT_ID").unwrap_or_else(|_| "robot-1".into()));
    let token = std::env::var("VANTAGE_COORDINATOR_TOKEN")
        .ok()
        .filter(|t| !t.is_empty());

    // ICE is fetched from the coordinator, but on the offline LAN path the coordinator
    // is unreachable — fall back to STUN-only (host candidates carry the LAN).
    let ice = fetch_ice(&coord, token.as_deref(), &id)
        .await
        .unwrap_or_else(|e| {
            tracing::warn!("ICE fetch failed ({e}) — using STUN-only defaults (LAN/direct path)");
            default_ice()
        });
    // SSH tunnels are off unless VANTAGE_SSH_ENABLE is set; advertise them only then.
    let ssh = SshTunnelConfig::from_env();
    let mut capabilities = vec!["telemetry".to_string()];
    if let Some(cfg) = &ssh {
        tracing::info!(
            "SSH tunnels enabled -> {} (max {} per session)",
            cfg.target,
            cfg.max_channels
        );
        capabilities.push(vantage_protocol::SSH_CAPABILITY.into());
    }
    let robot_info = RobotInfo {
        id: id.clone(),
        name: std::env::var("VANTAGE_ROBOT_NAME").unwrap_or_else(|_| "Atlas".into()),
        capabilities,
    };

    // ONE shared capture/encode engine: camera → tee → encode-once → rtptee fan-out,
    // plus the raw pre-encode branch. Built (and PLAYed) once; encoder runs once.
    // The same engine serves both the coordinator and LAN paths, so SSH applies to both.
    let media = Arc::new(RobotMedia::new(&ice)?.with_ssh(ssh));
    tokio::spawn(refresh_ice(
        media.clone(),
        coord.clone(),
        token.clone(),
        id.clone(),
        ice,
    ));
    // Sessions whose telemetry data channel is open.
    let mut dc_open: std::collections::HashSet<SessionId> = std::collections::HashSet::new();
    // Teleop disconnect failsafe: no command is acted on unless its session is live.
    let mut watchdog = Watchdog::default();
    let mut freshness = Freshness::default();
    let control_epoch = std::time::Instant::now();
    let mut sampler = Sampler::new();
    let metrics = RobotMetrics::new();

    // Shared, session-tagged event channel: every Consumer forwards its PeerEvents
    // here so the single loop below selects over all consumers at once.
    let (events_tx, mut events_rx) =
        tokio::sync::mpsc::unbounded_channel::<(SessionId, PeerEvent)>();

    // Construct the ROS bridge once and share it across client sessions. The
    // bridge spins its own executor on a dedicated thread (see CameraBridge::new).
    #[cfg(feature = "ros")]
    let ros_bridge = Arc::new(ros::CameraBridge::new()?);

    // Drain the raw (pre-encode) branch once, for the engine's lifetime, concurrently
    // with the WebRTC streams. recv_raw_frame locks one receiver, so exactly one drain
    // owns it — the active branch is selected at compile time by the `ros` feature.
    #[cfg(feature = "ros")]
    {
        let media_raw = media.clone();
        let bridge = ros_bridge.clone();
        let metrics = metrics.clone();
        tokio::spawn(async move {
            let mut n: u64 = 0;
            while let Some(frame) = media_raw.recv_raw_frame().await {
                n += 1;
                metrics.frame_published();
                let (w, h) = (frame.width, frame.height);
                match bridge.publish(frame) {
                    Ok(()) => {
                        if n == 1 || n.is_multiple_of(30) {
                            tracing::info!("published ros image {w}x{h} (#{n})");
                        }
                    }
                    Err(e) => tracing::warn!("ros publish failed: {e}"),
                }
            }
            tracing::warn!("raw-frame drain task exited");
        });
    }
    #[cfg(not(feature = "ros"))]
    {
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
    }

    // LAN fast path: direct signalling listener + mDNS advertisement, independent of
    // the coordinator so an offline LAN client can still discover and connect.
    let direct_port = discovery::serve_direct(media.clone()).await?;
    // Checked here so a typo stops the robot instead of advertising everything.
    let addrs = vantage_signalling::interfaces::from_env()?;
    let _mdns = match discovery::advertise(&robot_info, direct_port, &addrs) {
        Ok(daemon) => Some(daemon),
        Err(e) => {
            tracing::warn!("mDNS advertise failed: {e}");
            None
        }
    };

    // Coordinator path (primary). If unreachable, keep running to serve LAN clients.
    let ws = match CoordinatorWs::connect_with_token(&format!("{coord}/ws/robot"), token.as_deref())
        .await
    {
        Ok(ws) => ws,
        Err(e) => {
            tracing::warn!(
                "coordinator unreachable ({e}) — serving LAN clients via mDNS/direct only"
            );
            shutdown_signal().await;
            tracing::info!("shutdown signal received (LAN-only mode)");
            media.shutdown();
            return Ok(());
        }
    };
    let (mut tx, mut rx) = ws.split();
    if let Err(e) = tx.send(&RobotMsg::Register(robot_info.clone())).await {
        tracing::warn!(
            "coordinator registration failed ({e}) — serving LAN clients via mDNS/direct only"
        );
        shutdown_signal().await;
        tracing::info!("shutdown signal received (LAN-only mode)");
        media.shutdown();
        return Ok(());
    }
    tracing::info!("registered as {id}");
    let mut consumers: HashMap<SessionId, Consumer> = HashMap::new();

    // Outbound writes are pumped through a bounded channel by a dedicated task so a
    // blocked coordinator socket write can never stall the select loop below (in
    // particular the watchdog_tick arm, which must always fire on schedule).
    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<RobotMsg>(64);
    let pump = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if tx.send(&msg).await.is_err() {
                break;
            }
        }
    });

    let mut heartbeat = tokio::time::interval(Duration::from_secs(5));
    let mut telemetry_tick = tokio::time::interval(Duration::from_secs(1));
    // Poll the failsafe often relative to CONTROL_TIMEOUT (500ms) so a stale session
    // trips promptly.
    let mut watchdog_tick = tokio::time::interval(Duration::from_millis(100));

    // A control-lane client is watching telemetry through the coordinator.
    let mut lane_watched = false;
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
                        watchdog.arm(s.clone(), std::time::Instant::now());
                        // A replacement client starts a new seq/epoch; stale
                        // freshness state would judge all its commands OutOfOrder.
                        freshness.forget(&s);
                        consumers.insert(s, c);
                    }
                    Ok(Some(ServerMsg::ClientDisconnected { session: s })) => {
                        tracing::info!("client disconnected: {s}");
                        if let Some(c) = consumers.remove(&s) {
                            media.remove_consumer(c);
                        }
                        watchdog.disarm(&s);
                        freshness.forget(&s);
                        tracing::warn!("safe-state entered: {s} (disconnect)");
                        dc_open.remove(&s);
                    }
                    Ok(Some(ServerMsg::Signal { from: Some(s), signal })) => {
                        if let Some(c) = consumers.get(&s)
                            && let Err(e) = c.handle_signal(signal)
                        {
                            tracing::warn!("failed to apply signal for {s}: {e}");
                        }
                    }
                    Ok(Some(ServerMsg::Signal { from: None, .. })) => {}
                    // Control lane: same dispatcher as the WebRTC command channel.
                    Ok(Some(ServerMsg::Command { from, cmd })) => {
                        let result = commands::dispatch(&from, &cmd, &mut watchdog, &mut freshness);
                        if out_tx.try_send(RobotMsg::CommandResult { to: from, result }).is_err() {
                            tracing::warn!("coordinator outbound full/closed — dropping command result");
                        }
                    }
                    Ok(Some(ServerMsg::TelemetryWatched { on })) => lane_watched = on,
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
                    Some((s, PeerEvent::Command(bytes))) => {
                        match codec::decode::<vantage_protocol::Command>(&bytes) {
                            Ok(cmd) => {
                                let r = commands::dispatch(&s, &cmd, &mut watchdog, &mut freshness);
                                if let Some(c) = consumers.get(&s)
                                    && let Err(e) = c.send_command_result(&r)
                                {
                                    tracing::warn!("command result send failed for {s}: {e}");
                                }
                            }
                            Err(e) => tracing::warn!("bad command from {s}: {e}"),
                        }
                    }
                    Some((s, PeerEvent::Control(bytes))) => {
                        match codec::decode::<vantage_protocol::ControlEnvelope>(&bytes) {
                            Ok(env) => {
                                let arrival_ms = control_epoch.elapsed().as_millis() as u64;
                                match freshness.admit(&s, env.seq, env.sent_ms, arrival_ms) {
                                    Admit::Fresh => {
                                        // A fresh command re-arms the watchdog (and clears any
                                        // prior staleness trip — a momentary stall self-heals).
                                        watchdog.feed(&s, std::time::Instant::now());
                                        // SAFETY GATE: only act on the command while the session
                                        // is live; otherwise hold the neutral command.
                                        if watchdog.is_live(&s) {
                                            act_on_control(&s, env.msg);
                                        }
                                    }
                                    verdict => tracing::warn!(
                                        "dropping control from {s}: {verdict:?} (seq {})",
                                        env.seq
                                    ),
                                }
                            }
                            Err(e) => tracing::warn!("bad control message from {s}: {e}"),
                        }
                    }
                    None => {}
                }
            }
            _ = watchdog_tick.tick() => {
                for (s, reason) in watchdog.tick(std::time::Instant::now()) {
                    // Neutral command held for this session (no actuator in the PoC).
                    tracing::warn!("safe-state entered: {s} ({reason})");
                }
            }
            _ = heartbeat.tick() => {
                let _ = out_tx.try_send(RobotMsg::Heartbeat);
            }
            _ = telemetry_tick.tick() => {
                let info = sampler.sample();
                metrics.record_device(&info);
                if lane_watched {
                    let _ = out_tx.try_send(RobotMsg::Telemetry(info.clone()));
                }
                for (s, c) in &consumers {
                    if dc_open.contains(s) {
                        metrics.record_stream(c, "coordinator");
                    }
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
            _ = shutdown_signal() => {
                tracing::info!("shutdown signal received");
                received_shutdown = true;
                break;
            }
        }
    }

    pump.abort();
    for (s, c) in consumers.drain() {
        watchdog.disarm(&s);
        freshness.forget(&s);
        media.remove_consumer(c);
    }
    if !received_shutdown {
        tracing::warn!("coordinator link lost — continuing to serve LAN clients via mDNS/direct");
        shutdown_signal().await;
        tracing::info!("shutdown signal received (LAN-only mode)");
    }
    media.shutdown();
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut s) = signal(SignalKind::terminate()) {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = term => {} }
}

/// Act on a live teleop command. The PoC has no actuator, so "acting" means logging
/// the command (a real robot would drive its motion layer here). KeepAlive carries no
/// motion — it only re-armed the watchdog at the call site.
fn act_on_control(session: &SessionId, msg: vantage_protocol::ControlMsg) {
    use vantage_protocol::ControlMsg;
    match msg {
        ControlMsg::Move { linear, angular } => {
            tracing::info!("acting on control {session}: move linear={linear} angular={angular}");
        }
        ControlMsg::KeepAlive => {}
    }
}

/// Re-fetch ICE before short-lived TURN credentials expire, and swap them into
/// `media` so new sessions never wait on the coordinator. Ends if none expire.
async fn refresh_ice(
    media: Arc<RobotMedia>,
    coord: String,
    token: Option<String>,
    id: RobotId,
    mut ice: Vec<IceServer>,
) {
    const RETRY: Duration = Duration::from_secs(30);
    while let Some(wait) = refresh_after(&ice, std::time::SystemTime::now()) {
        tokio::time::sleep(wait.max(RETRY)).await;
        match fetch_ice(&coord, token.as_deref(), &id).await {
            Ok(fresh) => {
                tracing::info!("TURN credentials refreshed");
                media.set_ice_servers(fresh.clone());
                ice = fresh;
            }
            // Keep the old list: retry after RETRY (the `max` above).
            Err(e) => tracing::warn!("ICE refresh failed ({e}); retrying"),
        }
    }
}

/// Half the remaining lifetime of the soonest-expiring TURN credential, whose
/// username is `<expiry unix secs>:<id>` (TURN REST API); `None` if none expire.
fn refresh_after(ice: &[IceServer], now: std::time::SystemTime) -> Option<Duration> {
    let expiry = ice
        .iter()
        .filter_map(|s| {
            s.username
                .as_deref()?
                .split_once(':')?
                .0
                .parse::<u64>()
                .ok()
        })
        .min()?;
    let expiry = std::time::UNIX_EPOCH + Duration::from_secs(expiry);
    Some(expiry.duration_since(now).unwrap_or_default() / 2)
}

async fn fetch_ice(coord: &str, token: Option<&str>, id: &RobotId) -> Result<Vec<IceServer>> {
    let http = coord.replacen("ws", "http", 1); // ws://host -> http://host, wss:// -> https://
    // Naming the robot is what earns a TURN relay; operators get STUN only.
    let mut req = reqwest::Client::new()
        .get(format!("{http}/ice"))
        .query(&[("robot", &id.0)]);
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
mod tests {
    use super::*;

    fn turn(username: &str) -> IceServer {
        IceServer {
            urls: vec!["turn:relay:3478".into()],
            username: Some(username.into()),
            credential: Some("x".into()),
        }
    }

    #[test]
    fn refresh_at_half_the_remaining_ttl() {
        let now = std::time::UNIX_EPOCH + Duration::from_secs(1000);
        let ice = [default_ice().remove(0), turn("4600:r"), turn("2000:r")];
        assert_eq!(refresh_after(&ice, now), Some(Duration::from_secs(500)));
        // Expired: refresh now. Static credentials: never.
        assert_eq!(refresh_after(&[turn("10:r")], now), Some(Duration::ZERO));
        assert_eq!(refresh_after(&[turn("vantage")], now), None);
        assert_eq!(refresh_after(&default_ice(), now), None);
    }
}
