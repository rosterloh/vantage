//! LAN fast path: advertise this robot over mDNS and serve a direct signalling
//! WebSocket so a client can connect peer-to-peer when the coordinator is
//! unreachable. The direct path reuses the shared `RobotMedia` engine and applies
//! the same teleop watchdog as the coordinator path — no safety regression offline.
//!
//! The direct path has no coordinator to vouch for callers, so the robot checks a
//! shared secret on the WebSocket upgrade itself (see `DirectAuth`).

use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use mdns_sd::{IfKind, ServiceDaemon, ServiceInfo};
use tokio::net::TcpListener;
use vantage_protocol::SessionId;
use vantage_protocol::discovery::{MDNS_SERVICE_TYPE, advert_txt};
use vantage_protocol::signalling::{ClientMsg, RobotInfo, ServerMsg};
use vantage_signalling::peer::PeerEvent;
use vantage_signalling::robot_media::{Consumer, RobotMedia};
use vantage_signalling::ws::{PeerWs, Unauthorized};

use crate::telemetry::{RobotState, Sampler};

/// Who may open a direct LAN session.
pub enum DirectAuth {
    /// Callers must present `Authorization: Bearer <secret>`.
    Secret(String),
    /// Anyone on the network may connect (explicit opt-out).
    Open,
}

impl std::fmt::Debug for DirectAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Secret(_) => f.write_str("Secret(<redacted>)"),
            Self::Open => f.write_str("Open"),
        }
    }
}

impl DirectAuth {
    /// `VANTAGE_DIRECT_SECRET` requires that secret. Without it the direct path is
    /// off (None) unless `VANTAGE_DIRECT_INSECURE=1` opts into an open one.
    pub fn from_env() -> Option<Self> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Option<Self> {
        if let Some(secret) = get("VANTAGE_DIRECT_SECRET").filter(|s| !s.is_empty()) {
            return Some(Self::Secret(secret));
        }
        get("VANTAGE_DIRECT_INSECURE")
            .is_some_and(|v| v != "0" && !v.is_empty())
            .then_some(Self::Open)
    }
}

/// Bind the direct signalling listener on an ephemeral port and spawn its accept
/// loop. Returns the bound port for the mDNS SRV record.
pub async fn serve_direct(
    media: Arc<RobotMedia>,
    stop: crate::control::StopLatch,
    auth: DirectAuth,
    robot_state: Option<RobotState>,
    cmd_vel: Option<Arc<crate::cmd_vel::CmdVel>>,
) -> Result<u16> {
    let listener = TcpListener::bind("0.0.0.0:0")
        .await
        .context("bind direct signalling listener")?;
    let port = listener.local_addr()?.port();
    tracing::info!("direct LAN signalling listener on port {port} ({auth:?})");
    let auth = Arc::new(auth);
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, addr)) => {
                    let (media, stop, auth) = (media.clone(), stop.clone(), auth.clone());
                    let robot_state = robot_state.clone();
                    let cmd_vel = cmd_vel.clone();
                    tokio::spawn(async move {
                        tracing::info!("direct client connecting from {addr}");
                        // Authenticate before a consumer (and its data channels) exists.
                        let ws = match &*auth {
                            DirectAuth::Secret(secret) => {
                                PeerWs::accept_with_secret(stream, secret).await
                            }
                            DirectAuth::Open => PeerWs::accept(stream).await,
                        };
                        let ws = match ws {
                            Ok(ws) => ws,
                            Err(e) if e.is::<Unauthorized>() => {
                                tracing::warn!("direct client {addr} rejected: {e}");
                                return;
                            }
                            Err(e) => {
                                tracing::warn!("direct client {addr} handshake failed: {e}");
                                return;
                            }
                        };
                        // Unique per direct peer, so concurrent clients never collide.
                        static NEXT: AtomicU64 = AtomicU64::new(0);
                        let n = NEXT.fetch_add(1, Ordering::Relaxed);
                        let session = SessionId(format!("direct-{n}"));
                        if let Err(e) =
                            handle_direct_client(media, stop, ws, session, robot_state, cmd_vel)
                                .await
                        {
                            tracing::warn!("direct client {addr} ended: {e}");
                        }
                    });
                }
                Err(e) => {
                    tracing::warn!("direct accept failed: {e}");
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                }
            }
        }
    });
    Ok(port)
}

/// Advertise this robot as a `_vantage._tcp` service on the interfaces holding
/// `addrs`, or on all of them when `addrs` is empty. The returned daemon must be
/// kept alive for the advertisement to persist.
pub fn advertise(info: &RobotInfo, port: u16, addrs: &[IpAddr]) -> Result<ServiceDaemon> {
    let daemon = ServiceDaemon::new().context("start mDNS daemon")?;
    if !addrs.is_empty() {
        daemon
            .disable_interface(IfKind::All)
            .context("restrict mDNS interfaces")?;
        let kinds: Vec<IfKind> = addrs.iter().map(|a| IfKind::Addr(*a)).collect();
        daemon
            .enable_interface(kinds)
            .context("restrict mDNS interfaces")?;
    }
    let instance = info.id.0.clone();
    let host = format!("vantage-{}.local.", info.id.0);
    let service = ServiceInfo::new(
        MDNS_SERVICE_TYPE,
        &instance,
        &host,
        "", // addresses auto-detected below
        port,
        advert_txt(info),
    )
    .context("build mDNS service info")?
    .enable_addr_auto();
    daemon.register(service).context("register mDNS service")?;
    tracing::info!("advertised {MDNS_SERVICE_TYPE} instance {instance} on port {port}");
    Ok(daemon)
}

/// Ends a direct session however its task ends: return, error, panic or abort.
struct Cleanup {
    media: Arc<RobotMedia>,
    session: SessionId,
    cmd_vel: Option<Arc<crate::cmd_vel::CmdVel>>,
    pump: tokio::task::JoinHandle<()>,
    /// `Some` until dropped.
    consumer: Option<Consumer>,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        if let Some(cv) = &self.cmd_vel {
            cv.on_session_lost(&self.session);
        }
        self.pump.abort();
        if let Some(consumer) = self.consumer.take() {
            self.media.remove_consumer(consumer);
        }
        tracing::warn!("safe-state entered: {} (disconnect)", self.session);
    }
}

/// Drive one directly-connected client: create a consumer off the shared engine,
/// offer immediately (robot is offerer), relay signalling, and enforce the teleop
/// watchdog. Mirrors the coordinator path but scoped to a single peer.
async fn handle_direct_client(
    media: Arc<RobotMedia>,
    stop: crate::control::StopLatch,
    ws: PeerWs,
    session: SessionId,
    robot_state: Option<RobotState>,
    cmd_vel: Option<Arc<crate::cmd_vel::CmdVel>>,
) -> Result<()> {
    let (mut tx, mut rx) = ws.split();

    let (events_tx, mut events_rx) =
        tokio::sync::mpsc::unbounded_channel::<(SessionId, PeerEvent)>();

    // Outbound writes are pumped through a bounded channel by a dedicated task so a
    // blocked peer socket write can never stall the select loop below (in particular
    // the watchdog_tick arm, which must always fire on schedule).
    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<ServerMsg>(64);
    let pump = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if tx.send(&msg).await.is_err() {
                break;
            }
        }
    });

    // Creating the consumer builds the offer and both data channels immediately.
    let cleanup = Cleanup {
        consumer: Some(media.add_consumer(session.clone(), events_tx)?),
        media,
        session: session.clone(),
        cmd_vel: cmd_vel.clone(),
        pump,
    };
    let consumer = cleanup.consumer.as_ref().expect("taken only on drop");
    let mut control = crate::control::Control::new(stop.clone(), cmd_vel);
    control.watchdog.arm(session.clone(), Instant::now());
    let mut dc_open = false;
    let mut sampler = Sampler::new()?;
    sampler.robot_state = robot_state;
    let metrics = crate::metrics::RobotMetrics::new();
    let mut watchdog_tick = tokio::time::interval(Duration::from_millis(100));
    let mut telemetry_tick = tokio::time::interval(Duration::from_secs(1));
    let mut stop_changes = stop.subscribe();

    loop {
        tokio::select! {
            msg = rx.recv::<ClientMsg>() => {
                match msg {
                    Ok(Some(ClientMsg::Signal { signal })) => { consumer.handle_signal(signal)?; }
                    // 1:1 direct link: ListRobots/Connect are unnecessary and ignored.
                    Ok(Some(_)) => {}
                    Ok(None) | Err(_) => break,
                }
            }
            ev = events_rx.recv() => {
                match ev {
                    Some((_, PeerEvent::LocalDescription(sig))) | Some((_, PeerEvent::LocalIce(sig))) => {
                        if out_tx.try_send(ServerMsg::Signal { from: None, signal: sig }).is_err() {
                            tracing::warn!("direct peer outbound full/closed — dropping signal for {session}");
                        }
                    }
                    Some((_, PeerEvent::DataChannelOpen)) => { dc_open = true; }
                    Some((s, PeerEvent::Control(bytes))) => control.on_teleop(&s, &bytes),
                    Some((s, PeerEvent::Command(bytes))) => {
                        if let Some(result) = control.on_command(&s, &bytes) {
                            consumer.send_command_result(&result)?;
                        }
                    }
                    Some((_, PeerEvent::DataMessage(_))) => {}
                    None => {}
                }
            }
            _ = watchdog_tick.tick() => {
                for (s, reason) in control.watchdog.tick(Instant::now()) {
                    tracing::warn!("safe-state entered: {s} ({reason})");
                    // If this session was driving, cmd_vel zeroes for its window
                    // and then goes silent; teleop from it is no longer acted on.
                    if let Some(cv) = &control.cmd_vel {
                        cv.on_session_lost(&s);
                    }
                }
            }
            // Tell the operator at once instead of at the next tick.
            Ok(()) = stop_changes.changed() => telemetry_tick.reset_immediately(),
            _ = telemetry_tick.tick() => {
                if dc_open {
                    let bytes = vantage_protocol::codec::encode(&sampler.sample(stop.is_latched()))?;
                    consumer.send_data(&bytes)?;
                    metrics.record_stream(consumer, "lan");
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use vantage_protocol::signalling::{Signal, default_ice};
    use vantage_signalling::ws::CoordinatorWs;

    fn auth(vars: &[(&str, &str)]) -> Option<DirectAuth> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        DirectAuth::from_lookup(|k| vars.get(k).cloned())
    }

    #[test]
    fn unset_secret_disables_the_direct_path() {
        assert!(auth(&[]).is_none());
        assert!(auth(&[("VANTAGE_DIRECT_SECRET", "")]).is_none());
        assert!(auth(&[("VANTAGE_DIRECT_INSECURE", "0")]).is_none());
    }

    #[test]
    fn insecure_opt_out_opens_it_and_a_secret_wins() {
        assert!(matches!(
            auth(&[("VANTAGE_DIRECT_INSECURE", "1")]),
            Some(DirectAuth::Open)
        ));
        let both = auth(&[
            ("VANTAGE_DIRECT_SECRET", "s3cret"),
            ("VANTAGE_DIRECT_INSECURE", "1"),
        ]);
        assert!(matches!(both, Some(DirectAuth::Secret(s)) if s == "s3cret"));
    }

    #[test]
    fn debug_never_prints_the_secret() {
        let dbg = format!("{:?}", DirectAuth::Secret("s3cret".into()));
        assert!(!dbg.contains("s3cret"), "{dbg}");
    }

    /// First message the robot sends a direct client; it offers straight away.
    async fn first_signal(url: &str, secret: Option<&str>) -> Signal {
        let ws = CoordinatorWs::connect_with_token(url, secret)
            .await
            .expect("upgrade accepted");
        let (_tx, mut rx) = ws.split();
        let msg = tokio::time::timeout(Duration::from_secs(5), rx.recv::<ServerMsg>())
            .await
            .expect("robot offers within 5s");
        match msg {
            Ok(Some(ServerMsg::Signal { signal, .. })) => signal,
            other => panic!("expected a signal, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn direct_path_needs_the_secret_before_it_offers() {
        let media = Arc::new(RobotMedia::new(&default_ice()).expect("robot media builds"));
        let secret = DirectAuth::Secret("s3cret".into());
        let port = serve_direct(media.clone(), Default::default(), secret, None, None)
            .await
            .unwrap();
        let url = format!("ws://127.0.0.1:{port}");

        // Refused at the upgrade: no socket, so no offer and no data channels.
        for presented in [None, Some("wrong")] {
            let err = CoordinatorWs::connect_with_token(&url, presented)
                .await
                .err()
                .expect("upgrade refused");
            assert!(err.to_string().contains("401"), "{presented:?}: {err:#}");
        }

        assert!(matches!(
            first_signal(&url, Some("s3cret")).await,
            Signal::Offer { .. }
        ));
        media.shutdown();
    }

    #[tokio::test]
    async fn insecure_direct_path_offers_without_a_secret() {
        let media = Arc::new(RobotMedia::new(&default_ice()).expect("robot media builds"));
        let port = serve_direct(
            media.clone(),
            Default::default(),
            DirectAuth::Open,
            None,
            None,
        )
        .await
        .unwrap();
        let url = format!("ws://127.0.0.1:{port}");
        assert!(matches!(
            first_signal(&url, None).await,
            Signal::Offer { .. }
        ));
        media.shutdown();
    }

    /// A direct session that is driving, its client's socket, and the time it moved.
    async fn driving_session() -> (
        tokio::task::JoinHandle<Result<()>>,
        CoordinatorWs,
        Arc<crate::cmd_vel::CmdVel>,
        Instant,
    ) {
        let limits = crate::cmd_vel::Limits {
            max_linear: 0.6,
            max_angular: 0.3,
        };
        let cv = crate::cmd_vel::CmdVel::new("/cmd", limits);
        let stop = crate::control::StopLatch::default();
        stop.set(false);
        let media = Arc::new(RobotMedia::new(&[]).expect("robot media builds"));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let accept = async { PeerWs::accept(listener.accept().await.unwrap().0).await };
        let (client, server) = tokio::join!(CoordinatorWs::connect(&url), accept);
        let s = SessionId("direct-test".into());
        let task = tokio::spawn(handle_direct_client(
            media,
            stop.clone(),
            server.unwrap(),
            s.clone(),
            None,
            Some(cv.clone()),
        ));
        let mut client = client.unwrap();
        // The offer shows the session is running.
        let offer = client.recv::<ServerMsg>().await.unwrap();
        assert!(matches!(offer, Some(ServerMsg::Signal { .. })));
        cv.on_move(&s, 1.0, 0.0, &stop).unwrap();
        let moved = Instant::now();
        assert_eq!(cv.sample_at(moved), Some((0.6, 0.0)));
        (task, client, cv, moved)
    }

    // Both sample at the time of the move, when it cannot have expired: only the
    // session's own cleanup can have released the drive.
    #[tokio::test]
    async fn a_session_ending_in_an_error_releases_the_drive() {
        let (task, mut client, cv, moved) = driving_session().await;
        // GStreamer accepts nearly any text as SDP, but not none at all.
        let signal = Signal::Answer { sdp: String::new() };
        client.send(&ClientMsg::Signal { signal }).await.unwrap();
        let ended = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the bad SDP ends the session");
        assert!(ended.unwrap().is_err());
        assert_eq!(cv.sample_at(moved), Some((0.0, 0.0)));
    }

    #[tokio::test]
    async fn a_cancelled_session_releases_the_drive() {
        let (task, _client, cv, moved) = driving_session().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(cv.sample_at(moved), Some((0.0, 0.0)));
    }
}
