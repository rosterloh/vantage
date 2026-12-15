//! Byte tunnels to a robot over one headless WebRTC session (video frames are
//! received but discarded).
//!
//! `vantage-client ssh-proxy <robot>`: an OpenSSH `ProxyCommand` that carries one
//! SSH connection over a WebRTC data channel to the robot's own `sshd`.
//!
//! ```text
//! Host robot-*
//!   ProxyCommand vantage-client ssh-proxy %h
//! ```
//!
//! stdin/stdout carry the SSH byte stream, so all logging goes to stderr.
//!
//! `vantage-client tunnel <robot> <name>:<local_port>...`: listen on
//! `127.0.0.1:<local_port>` for each robot-allowlisted tunnel `<name>` and carry
//! each accepted TCP connection over its own `tunnel:<name>` data channel.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use vantage_protocol::signalling::{ClientMsg, ServerMsg, default_ice};
use vantage_protocol::{SSH_CAPABILITY, tunnel_capability};
use vantage_signalling::peer::{Peer, PeerEvent};
use vantage_signalling::ws::{CoordinatorWs, CoordinatorWsRx, CoordinatorWsTx};

use crate::discovery;
use crate::session::{MAX_PING_FAILURES, WS_KEEPALIVE_INTERVAL, fetch_ice};

/// How long the WebRTC session may take to come up before giving up.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// What to do with the session once it is up.
enum Mode {
    /// One `ssh` channel bridged to stdin/stdout.
    Stdio,
    /// One `tunnel:<name>` channel per connection accepted on each listener.
    Listen(Vec<(String, TcpListener)>),
}

impl Mode {
    /// Capabilities the robot must advertise, and the hint when it does not.
    fn required(&self) -> (Vec<String>, &'static str) {
        match self {
            Mode::Stdio => (
                vec![SSH_CAPABILITY.into()],
                "set VANTAGE_SSH_ENABLE=1 on the robot",
            ),
            Mode::Listen(listeners) => (
                listeners
                    .iter()
                    .map(|(name, _)| tunnel_capability(name))
                    .collect(),
                "add it to VANTAGE_TUNNELS on the robot",
            ),
        }
    }
}

/// Tunnel stdin/stdout to `robot`'s sshd. `robot` matches a robot id or name.
pub async fn run_ssh_proxy(coord: String, robot: String) -> Result<()> {
    run(coord, robot, Mode::Stdio).await
}

/// Parse a `<name>:<local_port>` tunnel spec.
pub fn parse_spec(spec: &str) -> Result<(String, u16)> {
    let (name, port) = spec
        .rsplit_once(':')
        .with_context(|| format!("tunnel spec {spec:?} is not <name>:<local_port>"))?;
    anyhow::ensure!(
        vantage_protocol::tunnel::is_valid_tunnel_name(name),
        "tunnel name {name:?} must be non-empty and use only a-z, 0-9, '-' and '_'"
    );
    let port = port
        .parse::<u16>()
        .with_context(|| format!("tunnel spec {spec:?}: {port:?} is not a port"))?;
    Ok((name.to_string(), port))
}

/// Listen on loopback for each `(name, local_port)` and carry every accepted
/// connection to the robot's `name` tunnel. Runs until the session ends.
pub async fn run_tunnels(coord: String, robot: String, specs: Vec<(String, u16)>) -> Result<()> {
    anyhow::ensure!(!specs.is_empty(), "no tunnels given");
    let mut listeners = Vec::with_capacity(specs.len());
    for (name, port) in specs {
        // Loopback only: the tunnel must not become reachable from the operator's LAN.
        let listener = TcpListener::bind(("127.0.0.1", port))
            .await
            .with_context(|| format!("tunnel '{name}': cannot listen on 127.0.0.1:{port}"))?;
        eprintln!("tunnel '{name}': listening on {}", listener.local_addr()?);
        listeners.push((name, listener));
    }
    run(coord, robot, Mode::Listen(listeners)).await
}

async fn run(coord: String, robot: String, mode: Mode) -> Result<()> {
    let token = std::env::var("VANTAGE_COORDINATOR_TOKEN")
        .ok()
        .filter(|t| !t.is_empty());
    match CoordinatorWs::connect_with_token(&format!("{coord}/ws/client"), token.as_deref()).await {
        Ok(ws) => via_coordinator(coord, token, ws, &robot, mode).await,
        Err(e) => {
            tracing::warn!("coordinator unreachable ({e}) — trying mDNS LAN fast path");
            via_mdns(&robot, mode).await
        }
    }
}

async fn via_coordinator(
    coord: String,
    token: Option<String>,
    mut ws: CoordinatorWs,
    robot: &str,
    mode: Mode,
) -> Result<()> {
    ws.send(&ClientMsg::ListRobots).await?;
    let robots = loop {
        match ws.recv::<ServerMsg>().await? {
            Some(ServerMsg::RobotList { robots }) => break robots,
            Some(_) => continue,
            None => anyhow::bail!("coordinator closed before sending robot list"),
        }
    };
    let target = robots
        .into_iter()
        .find(|r| r.id.0 == robot || r.name == robot)
        .with_context(|| format!("robot '{robot}' is not online"))?;
    let (required, hint) = mode.required();
    let missing: Vec<&str> = required
        .iter()
        .filter(|r| !target.capabilities.contains(r))
        .map(String::as_str)
        .collect();
    if !missing.is_empty() {
        anyhow::bail!(
            "robot '{robot}' does not offer {} ({hint})",
            missing.join(", ")
        );
    }
    ws.send(&ClientMsg::Connect {
        robot: target.id.clone(),
    })
    .await?;

    let ice = fetch_ice(&coord, token.as_deref()).await?;
    let peer = Arc::new(Peer::new(&ice)?);
    let (tx, rx) = ws.split();
    drive(peer, tx, rx, mode).await
}

async fn via_mdns(robot: &str, mode: Mode) -> Result<()> {
    let target = discovery::discover(Duration::from_secs(2))
        .await?
        .into_iter()
        .find(|r| r.id == robot || r.name == robot)
        .with_context(|| format!("robot '{robot}' not found on the LAN via mDNS"))?;
    tracing::info!("mDNS: discovered {} at {}", target.id, target.addr);
    let ws = CoordinatorWs::connect(&format!("ws://{}", target.addr)).await?;
    let peer = Arc::new(Peer::new(&default_ice())?);
    let (tx, rx) = ws.split();
    drive(peer, tx, rx, mode).await
}

/// Relay signalling until the session is up, then start `mode`'s tunnels and run
/// until they end or the session drops.
async fn drive(
    peer: Arc<Peer>,
    mut tx: CoordinatorWsTx,
    mut rx: CoordinatorWsRx,
    mode: Mode,
) -> Result<()> {
    // Headless: discard frames so the decode queue never backs up.
    let drain = {
        let peer = peer.clone();
        tokio::spawn(async move { while peer.recv_frame().await.is_some() {} })
    };

    let mut mode = Some(mode);
    let mut bridge: Option<tokio::task::JoinHandle<Result<()>>> = None;
    let connect_deadline = tokio::time::sleep(CONNECT_TIMEOUT);
    tokio::pin!(connect_deadline);
    let mut keepalive = tokio::time::interval(WS_KEEPALIVE_INTERVAL);
    let mut ping_failures = 0u32;

    let result = loop {
        tokio::select! {
            msg = rx.recv::<ServerMsg>() => match msg {
                Ok(Some(ServerMsg::Signal { signal, .. })) => {
                    if let Err(e) = peer.handle_signal(signal) {
                        tracing::warn!("failed to apply signal: {e}");
                    }
                }
                Ok(Some(ServerMsg::Error { message })) => break Err(anyhow::anyhow!("coordinator error: {message}")),
                Ok(Some(ServerMsg::RobotDisconnected { robot })) => break Err(anyhow::anyhow!("robot {robot} disconnected")),
                Ok(Some(_)) => {}
                Ok(None) => break Err(anyhow::anyhow!("signalling connection closed")),
                Err(e) => break Err(e),
            },
            ev = peer.recv_event() => match ev {
                Some(PeerEvent::LocalDescription(sig)) | Some(PeerEvent::LocalIce(sig)) => {
                    tx.send(&ClientMsg::Signal { signal: sig }).await?;
                }
                // The robot's telemetry channel opening means SCTP is up: open ours.
                Some(PeerEvent::DataChannelOpen) if bridge.is_none() => {
                    bridge = Some(match mode.take().expect("started once") {
                        Mode::Stdio => start_stdio(&peer)?,
                        Mode::Listen(listeners) => start_listeners(&peer, listeners),
                    });
                }
                _ => {}
            },
            res = async { bridge.as_mut().unwrap().await }, if bridge.is_some() => {
                break res.unwrap_or_else(|e| Err(anyhow::anyhow!("tunnel task failed: {e}")));
            }
            _ = &mut connect_deadline, if bridge.is_none() => {
                break Err(anyhow::anyhow!("WebRTC session did not come up within {CONNECT_TIMEOUT:?}"));
            }
            _ = keepalive.tick() => {
                match tx.send_ping().await {
                    Ok(()) => ping_failures = 0,
                    Err(e) => {
                        ping_failures += 1;
                        tracing::warn!("ws keepalive failed ({ping_failures}/{MAX_PING_FAILURES}): {e}");
                        if ping_failures >= MAX_PING_FAILURES {
                            break Err(anyhow::anyhow!("signalling connection lost"));
                        }
                    }
                }
            }
        }
    };

    drain.abort();
    if let Some(b) = &bridge {
        b.abort();
    }
    peer.shutdown();
    result
}

/// Open the `ssh` channel and copy it to/from stdio until either side closes.
fn start_stdio(peer: &Peer) -> Result<tokio::task::JoinHandle<Result<()>>> {
    let mut stream = peer.open_ssh_channel()?;
    tracing::info!("ssh channel requested");
    Ok(tokio::spawn(async move {
        let mut stdio = tokio::io::join(tokio::io::stdin(), tokio::io::stdout());
        let (up, down) = tokio::io::copy_bidirectional(&mut stdio, &mut stream)
            .await
            .context("ssh tunnel ended")?;
        tracing::info!("ssh tunnel closed ({up} B up, {down} B down)");
        Ok(())
    }))
}

/// Accept on every listener, one `tunnel:<name>` channel per connection. Only
/// returns (with an error) if a listener fails; aborting it drops every
/// connection it carries.
fn start_listeners(
    peer: &Arc<Peer>,
    listeners: Vec<(String, TcpListener)>,
) -> tokio::task::JoinHandle<Result<()>> {
    let mut accepts = JoinSet::new();
    for (name, listener) in listeners {
        let peer = peer.clone();
        accepts.spawn(async move {
            let mut conns = JoinSet::new();
            loop {
                let (mut tcp, from) = listener
                    .accept()
                    .await
                    .with_context(|| format!("tunnel '{name}': accept failed"))?;
                while conns.try_join_next().is_some() {}
                let mut stream = match peer.open_tunnel_channel(&name) {
                    Ok(s) => s,
                    Err(e) => {
                        tracing::warn!("tunnel '{name}': cannot open channel for {from}: {e:#}");
                        continue;
                    }
                };
                let _ = tcp.set_nodelay(true);
                tracing::info!("tunnel '{name}': {from} connected");
                let name = name.clone();
                conns.spawn(async move {
                    match tokio::io::copy_bidirectional(&mut tcp, &mut stream).await {
                        Ok((up, down)) => tracing::info!(
                            "tunnel '{name}': {from} closed ({up} B up, {down} B down)"
                        ),
                        Err(e) => tracing::warn!("tunnel '{name}': {from} ended: {e}"),
                    }
                });
            }
        });
    }
    tokio::spawn(async move {
        match accepts.join_next().await {
            Some(Ok(res)) => res,
            Some(Err(e)) => Err(anyhow::anyhow!("tunnel listener failed: {e}")),
            None => Ok(()),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::parse_spec;

    #[test]
    fn specs_parse() {
        assert_eq!(
            parse_spec("foxglove:8765").unwrap(),
            ("foxglove".into(), 8765)
        );
        assert_eq!(parse_spec("web_ui-2:0").unwrap(), ("web_ui-2".into(), 0));
        for bad in [
            "foxglove",
            "foxglove:",
            ":8765",
            "Fox:1",
            "a:b:1",
            "web:70000",
            "web:x",
        ] {
            assert!(parse_spec(bad).is_err(), "{bad:?}");
        }
    }
}
