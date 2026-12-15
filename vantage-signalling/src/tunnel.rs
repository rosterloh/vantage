//! Byte tunnels over WebRTC data channels (SSH and other allowlisted TCP ports).
//!
//! [`attach`] turns a reliable, ordered `WebRTCDataChannel` into a plain
//! `AsyncRead + AsyncWrite` stream. Everything above that — bridging to a TCP
//! target on the robot, or to stdio in `vantage-client ssh-proxy` — is transport-agnostic
//! byte copying, so the same callers would work unchanged over e.g. a QUIC stream.
//!
//! One channel is one TCP connection: there is no framing, and since data channels
//! have no half-close, EOF in either direction closes the channel.

use std::sync::Arc;
use std::time::Duration;

use gstreamer::glib;
use gstreamer_webrtc as gst_webrtc;
use gstreamer_webrtc::WebRTCDataChannelState;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::{Notify, mpsc};

/// Largest single `send-data` payload. Safe across SCTP implementations regardless
/// of the negotiated `max-message-size`.
pub const MAX_CHUNK: usize = 16 * 1024;
/// Stop reading the local side while this much is queued in the channel...
pub const HIGH_WATER: u64 = 1024 * 1024;
/// ...and resume once `on-buffered-amount-low` reports it has drained below this.
pub const LOW_WATER: u64 = 256 * 1024;
/// In-process buffer between the channel pump and the caller's stream.
const DUPLEX_CAPACITY: usize = 64 * 1024;
/// How long a freshly created channel may take to open before it is abandoned.
const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
/// How long to wait for queued bytes to drain before closing on local EOF.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// One allowlisted tunnel endpoint. Operators pick an endpoint by name; the
/// target is fixed by the robot, so the robot cannot be used as a pivot into its LAN.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TunnelEndpoint {
    /// Channel label `tunnel:<name>` and capability tag `tunnel:<name>`.
    pub name: String,
    /// `host:port` that tunnelled connections go to.
    pub target: String,
    /// Concurrent channels to this endpoint allowed per operator session.
    pub max_channels: usize,
    /// How long the robot waits for the TCP connect to `target`.
    pub connect_timeout: Duration,
}

impl TunnelEndpoint {
    pub const DEFAULT_MAX_CHANNELS: usize = 4;
    pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

    /// An endpoint with the default channel cap and connect timeout.
    pub fn new(name: impl Into<String>, target: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            target: target.into(),
            max_channels: Self::DEFAULT_MAX_CHANNELS,
            connect_timeout: Self::DEFAULT_CONNECT_TIMEOUT,
        }
    }
}

/// `VANTAGE_TUNNELS` entry as written by the operator of the robot.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEndpoint {
    name: String,
    target: String,
    #[serde(default = "default_max_channels")]
    max_channels: usize,
    #[serde(default = "default_connect_timeout_ms")]
    connect_timeout_ms: u64,
}

fn default_max_channels() -> usize {
    TunnelEndpoint::DEFAULT_MAX_CHANNELS
}

fn default_connect_timeout_ms() -> u64 {
    TunnelEndpoint::DEFAULT_CONNECT_TIMEOUT.as_millis() as u64
}

/// The robot's tunnel allowlist. Empty (the default) means no tunnels: every
/// operator-created channel is closed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TunnelConfig {
    endpoints: Vec<TunnelEndpoint>,
}

impl TunnelConfig {
    /// SSH target when `VANTAGE_SSH_ENABLE` is set without `VANTAGE_SSH_TARGET`.
    pub const DEFAULT_SSH_TARGET: &str = "127.0.0.1:22";

    /// Validate an allowlist: names valid and unique, targets `host:port`, caps
    /// and timeouts non-zero.
    pub fn new(endpoints: Vec<TunnelEndpoint>) -> anyhow::Result<Self> {
        let mut seen = std::collections::HashSet::new();
        for ep in &endpoints {
            let name = &ep.name;
            anyhow::ensure!(
                vantage_protocol::tunnel::is_valid_tunnel_name(name),
                "tunnel name {name:?} must be non-empty and use only a-z, 0-9, '-' and '_'"
            );
            anyhow::ensure!(
                seen.insert(name.as_str()),
                "tunnel {name:?} is defined twice"
            );
            anyhow::ensure!(
                is_host_port(&ep.target),
                "tunnel {name:?}: target {:?} is not host:port",
                ep.target
            );
            anyhow::ensure!(
                ep.max_channels > 0,
                "tunnel {name:?}: max_channels must be > 0"
            );
            anyhow::ensure!(
                !ep.connect_timeout.is_zero(),
                "tunnel {name:?}: connect_timeout_ms must be > 0"
            );
        }
        Ok(Self { endpoints })
    }

    /// `VANTAGE_TUNNELS` (a JSON array of `{name, target, max_channels?,
    /// connect_timeout_ms?}`) plus, when `VANTAGE_SSH_ENABLE` is set, an `ssh`
    /// entry from `VANTAGE_SSH_TARGET` / `VANTAGE_SSH_MAX_CHANNELS`. Any invalid
    /// entry is an error rather than silently dropped.
    pub fn from_env() -> anyhow::Result<Self> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    fn from_lookup(get: impl Fn(&str) -> Option<String>) -> anyhow::Result<Self> {
        use anyhow::Context as _;
        let mut endpoints = Vec::new();
        if let Some(json) = get("VANTAGE_TUNNELS").filter(|v| !v.trim().is_empty()) {
            let raw: Vec<RawEndpoint> = serde_json::from_str(&json)
                .context("VANTAGE_TUNNELS is not a valid tunnel list")?;
            endpoints.extend(raw.into_iter().map(|r| TunnelEndpoint {
                name: r.name,
                target: r.target,
                max_channels: r.max_channels,
                connect_timeout: Duration::from_millis(r.connect_timeout_ms),
            }));
        }
        if let Some(ssh) = ssh_from_lookup(&get) {
            anyhow::ensure!(
                endpoints.iter().all(|e| e.name != ssh.name),
                "VANTAGE_SSH_ENABLE is set and VANTAGE_TUNNELS also defines \"ssh\"; use one"
            );
            endpoints.push(ssh);
        }
        Self::new(endpoints)
    }

    pub fn endpoints(&self) -> &[TunnelEndpoint] {
        &self.endpoints
    }

    pub fn is_empty(&self) -> bool {
        self.endpoints.is_empty()
    }

    /// The allowlisted endpoint a channel label asks for (`tunnel:<name>`, or the
    /// legacy `ssh`), if any.
    pub fn endpoint_for_label(&self, label: &str) -> Option<&TunnelEndpoint> {
        let name = vantage_protocol::tunnel_name(label)?;
        self.endpoints.iter().find(|e| e.name == name)
    }

    /// Capability tags to advertise in `RobotInfo`: `tunnel:<name>` per endpoint,
    /// plus the legacy `ssh` tag when an `ssh` endpoint exists.
    pub fn capabilities(&self) -> Vec<String> {
        let mut caps: Vec<String> = self
            .endpoints
            .iter()
            .map(|e| vantage_protocol::tunnel_capability(&e.name))
            .collect();
        if self
            .endpoints
            .iter()
            .any(|e| e.name == vantage_protocol::SSH_LABEL)
        {
            caps.push(vantage_protocol::SSH_CAPABILITY.into());
        }
        caps
    }
}

/// The `ssh` endpoint from the legacy env: `VANTAGE_SSH_ENABLE=1` turns it on;
/// `VANTAGE_SSH_TARGET` (default `127.0.0.1:22`) and `VANTAGE_SSH_MAX_CHANNELS`
/// (default 4; invalid or 0 falls back to the default, as before) tune it.
fn ssh_from_lookup(get: impl Fn(&str) -> Option<String>) -> Option<TunnelEndpoint> {
    let enabled = get("VANTAGE_SSH_ENABLE").is_some_and(|v| v != "0" && !v.is_empty());
    if !enabled {
        return None;
    }
    let target = get("VANTAGE_SSH_TARGET")
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| TunnelConfig::DEFAULT_SSH_TARGET.into());
    let mut ep = TunnelEndpoint::new(vantage_protocol::SSH_LABEL, target);
    if let Some(n) = get("VANTAGE_SSH_MAX_CHANNELS")
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n > 0)
    {
        ep.max_channels = n;
    }
    Some(ep)
}

/// `host:port` with a non-empty host and a non-zero numeric port.
fn is_host_port(target: &str) -> bool {
    target
        .rsplit_once(':')
        .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok_and(|p| p > 0))
}

/// Live tunnel tasks of one operator session, grouped by endpoint so each
/// endpoint's `max_channels` is enforced on its own. Aborted when the session ends.
#[derive(Default)]
pub struct SessionTunnels {
    by_name: std::collections::HashMap<String, tokio::task::JoinSet<()>>,
}

impl SessionTunnels {
    /// Spawn `start()`'s task on `rt` if `ep` is below its per-session cap; returns
    /// false (without calling `start`) when the cap is reached.
    pub fn try_spawn<F>(
        &mut self,
        ep: &TunnelEndpoint,
        rt: &tokio::runtime::Handle,
        start: impl FnOnce() -> F,
    ) -> bool
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let set = self.by_name.entry(ep.name.clone()).or_default();
        while set.try_join_next().is_some() {}
        if set.len() >= ep.max_channels {
            return false;
        }
        set.spawn_on(start(), rt);
        true
    }

    /// Drop every tunnel riding on this session.
    pub fn abort_all(&mut self) {
        self.by_name.values_mut().for_each(|s| s.abort_all());
    }
}

/// How long a refused channel stays up before the robot closes it.
const REFUSE_DELAY: Duration = Duration::from_millis(200);

/// Close a channel the operator just created, once its DCEP ack has gone out.
/// Closing inside `on-data-channel` can beat webrtcbin's ack: the ack then fails
/// and the channel never reaches Closed, so it keeps its SCTP stream id and
/// swallows the next channel the operator opens on that id.
// shortcut: fixed delay, as webrtcbin signals nothing when the ack is sent;
// replace if it gains one or closes cleanly before the ack.
pub fn refuse(dc: gst_webrtc::WebRTCDataChannel, rt: &tokio::runtime::Handle) {
    rt.spawn(async move {
        tokio::time::sleep(REFUSE_DELAY).await;
        dc.close();
    });
}

/// True when a channel delivers every byte in order — the only kind a byte
/// tunnel can run over (`-1` means the limit is unset).
pub fn is_reliable_ordered(dc: &gst_webrtc::WebRTCDataChannel) -> bool {
    dc.is_ordered() && dc.max_retransmits() == -1 && dc.max_packet_lifetime() == -1
}

/// Bytes moved by one tunnel, for logging when it ends.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TunnelStats {
    /// Received from the remote peer and written to the local stream.
    pub bytes_in: u64,
    /// Read from the local stream and sent to the remote peer.
    pub bytes_out: u64,
}

enum Inbound {
    Data(Vec<u8>),
    Closed,
}

/// Wire `dc`'s signals and return the local end of a byte stream bridged to it,
/// plus the pump task moving bytes between the two (it resolves when the tunnel
/// ends). Must be called before the channel can deliver messages — synchronously
/// in `on-data-channel`, or right after `create-data-channel` — so none are missed.
///
/// Dropping or shutting down the returned stream closes the channel; the channel
/// closing makes the stream read EOF and fail writes.
pub fn attach(
    dc: gst_webrtc::WebRTCDataChannel,
    rt: &tokio::runtime::Handle,
) -> (DuplexStream, tokio::task::JoinHandle<TunnelStats>) {
    // Inbound is unbounded: SCTP gives the receiver no way to push back, so a
    // slow local writer can only be absorbed here. Both local sinks (sshd on
    // loopback, stdout) drain far faster than the link can fill this.
    let (in_tx, in_rx) = mpsc::unbounded_channel();
    let opened = Arc::new(Notify::new());
    let low = Arc::new(Notify::new());

    dc.set_buffered_amount_low_threshold(LOW_WATER);
    {
        let in_tx = in_tx.clone();
        dc.connect_on_message_data(move |_, bytes| {
            if let Some(b) = bytes {
                let _ = in_tx.send(Inbound::Data(b.to_vec()));
            }
        });
    }
    {
        // A text message means the peer is not speaking the byte-tunnel protocol.
        let in_tx = in_tx.clone();
        dc.connect_on_message_string(move |_, _| {
            tracing::warn!("text message on a byte tunnel — closing");
            let _ = in_tx.send(Inbound::Closed);
        });
    }
    {
        let in_tx = in_tx.clone();
        dc.connect_on_close(move |_| {
            let _ = in_tx.send(Inbound::Closed);
        });
    }
    {
        let in_tx = in_tx.clone();
        dc.connect_on_error(move |_, e| {
            tracing::warn!("tunnel data channel error: {e}");
            let _ = in_tx.send(Inbound::Closed);
        });
    }
    {
        let opened = opened.clone();
        dc.connect_on_open(move |_| opened.notify_one());
    }
    {
        let low = low.clone();
        dc.connect_on_buffered_amount_low(move |_| low.notify_one());
    }

    let (local, remote) = tokio::io::duplex(DUPLEX_CAPACITY);
    let task = rt.spawn(pump(dc, in_rx, opened, low, remote));
    (local, task)
}

async fn pump(
    dc: gst_webrtc::WebRTCDataChannel,
    mut inbound: mpsc::UnboundedReceiver<Inbound>,
    opened: Arc<Notify>,
    low: Arc<Notify>,
    io: DuplexStream,
) -> TunnelStats {
    let mut stats = TunnelStats::default();

    if !wait_open(&dc, &opened).await {
        tracing::warn!("tunnel data channel did not open within {OPEN_TIMEOUT:?}");
        dc.close();
        return stats;
    }

    let (mut rd, mut wr) = tokio::io::split(io);
    let mut buf = vec![0u8; MAX_CHUNK];
    loop {
        tokio::select! {
            ev = inbound.recv() => match ev {
                Some(Inbound::Data(bytes)) => {
                    if wr.write_all(&bytes).await.is_err() {
                        // Local side is gone; nothing left to deliver to.
                        dc.close();
                        break;
                    }
                    stats.bytes_in += bytes.len() as u64;
                }
                // Remote closed: dropping `io` gives the caller EOF.
                Some(Inbound::Closed) | None => break,
            },
            read = async {
                wait_for_room(&dc, &low).await;
                rd.read(&mut buf).await
            } => match read {
                Ok(0) | Err(_) => {
                    // Local EOF: let queued bytes reach the peer, then close.
                    drain(&dc).await;
                    dc.close();
                    break;
                }
                Ok(n) => {
                    let chunk = glib::Bytes::from(&buf[..n]);
                    if let Err(e) = dc.send_data_full(Some(&chunk)) {
                        tracing::warn!("tunnel send failed: {e}");
                        dc.close();
                        break;
                    }
                    stats.bytes_out += n as u64;
                }
            },
        }
    }
    stats
}

/// Wait for the channel to reach `Open`. Returns false on timeout or if it closed.
async fn wait_open(dc: &gst_webrtc::WebRTCDataChannel, opened: &Notify) -> bool {
    let deadline = tokio::time::Instant::now() + OPEN_TIMEOUT;
    loop {
        match dc.ready_state() {
            WebRTCDataChannelState::Open => return true,
            WebRTCDataChannelState::Closing | WebRTCDataChannelState::Closed => return false,
            _ => {}
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        // `on-open` may race the state check above; the short timeout covers it.
        let _ = tokio::time::timeout(Duration::from_millis(100), opened.notified()).await;
    }
}

/// Backpressure: hold off reading the local side while the channel is full.
async fn wait_for_room(dc: &gst_webrtc::WebRTCDataChannel, low: &Notify) {
    while dc.buffered_amount() > HIGH_WATER {
        // `on-buffered-amount-low` may fire between the check and the wait; the
        // timeout re-checks rather than relying on that edge.
        let _ = tokio::time::timeout(Duration::from_millis(50), low.notified()).await;
    }
}

/// Wait (bounded) for everything queued on the channel to be handed to SCTP.
async fn drain(dc: &gst_webrtc::WebRTCDataChannel) {
    let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    while dc.buffered_amount() > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Bridge a tunnel stream to a TCP connection to `target` until either side ends.
/// Used by the robot for each accepted tunnel channel.
pub async fn bridge_to_tcp(
    mut stream: DuplexStream,
    target: &str,
    connect_timeout: Duration,
) -> std::io::Result<(u64, u64)> {
    let mut tcp = tokio::time::timeout(connect_timeout, tokio::net::TcpStream::connect(target))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timed out"))??;
    let _ = tcp.set_nodelay(true);
    let res = tokio::io::copy_bidirectional(&mut stream, &mut tcp).await;
    let _ = stream.shutdown().await;
    res
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn lookup(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| map.get(k).cloned()
    }

    fn ssh_only(vars: &[(&str, &str)]) -> Option<TunnelEndpoint> {
        let cfg = TunnelConfig::from_lookup(lookup(vars)).unwrap();
        assert!(cfg.endpoints().len() <= 1, "{cfg:?}");
        cfg.endpoints().first().cloned()
    }

    #[test]
    fn tunnels_are_disabled_by_default() {
        let cfg = TunnelConfig::from_lookup(lookup(&[])).unwrap();
        assert!(cfg.is_empty());
        assert!(cfg.capabilities().is_empty());
        let cfg = TunnelConfig::from_lookup(lookup(&[("VANTAGE_TUNNELS", " ")])).unwrap();
        assert!(cfg.is_empty());
        let cfg = TunnelConfig::from_lookup(lookup(&[("VANTAGE_TUNNELS", "[]")])).unwrap();
        assert!(cfg.is_empty());
        assert_eq!(cfg.endpoint_for_label("ssh"), None);
        assert_eq!(cfg.endpoint_for_label("tunnel:ssh"), None);
    }

    #[test]
    fn ssh_is_disabled_by_default() {
        assert_eq!(ssh_only(&[]), None);
        assert_eq!(ssh_only(&[("VANTAGE_SSH_ENABLE", "0")]), None);
        // A target alone does not enable SSH.
        assert_eq!(ssh_only(&[("VANTAGE_SSH_TARGET", "10.0.0.1:22")]), None);
    }

    #[test]
    fn ssh_enabled_uses_loopback_defaults() {
        let ep = ssh_only(&[("VANTAGE_SSH_ENABLE", "1")]).unwrap();
        assert_eq!(ep.name, "ssh");
        assert_eq!(ep.target, "127.0.0.1:22");
        assert_eq!(ep.max_channels, 4);
        assert_eq!(ep.connect_timeout, Duration::from_secs(5));
    }

    #[test]
    fn ssh_config_overrides_and_rejects_zero_channels() {
        let ep = ssh_only(&[
            ("VANTAGE_SSH_ENABLE", "1"),
            ("VANTAGE_SSH_TARGET", "127.0.0.1:2222"),
            ("VANTAGE_SSH_MAX_CHANNELS", "0"),
        ])
        .unwrap();
        assert_eq!(ep.target, "127.0.0.1:2222");
        assert_eq!(ep.max_channels, TunnelEndpoint::DEFAULT_MAX_CHANNELS);
    }

    #[test]
    fn ssh_env_is_reachable_by_both_labels_and_advertised_both_ways() {
        let cfg = TunnelConfig::from_lookup(lookup(&[("VANTAGE_SSH_ENABLE", "1")])).unwrap();
        assert_eq!(cfg.endpoint_for_label("ssh").unwrap().name, "ssh");
        assert_eq!(cfg.endpoint_for_label("tunnel:ssh").unwrap().name, "ssh");
        assert_eq!(cfg.capabilities(), ["tunnel:ssh", "ssh"]);
    }

    #[test]
    fn tunnels_parse_from_json_with_defaults() {
        let cfg = TunnelConfig::from_lookup(lookup(&[
            (
                "VANTAGE_TUNNELS",
                r#"[{"name":"foxglove","target":"127.0.0.1:8765","max_channels":2,"connect_timeout_ms":1500},
                    {"name":"web","target":"localhost:8080"}]"#,
            ),
            ("VANTAGE_SSH_ENABLE", "1"),
        ]))
        .unwrap();
        let fox = cfg.endpoint_for_label("tunnel:foxglove").unwrap();
        assert_eq!(fox.target, "127.0.0.1:8765");
        assert_eq!(fox.max_channels, 2);
        assert_eq!(fox.connect_timeout, Duration::from_millis(1500));
        let web = cfg.endpoint_for_label("tunnel:web").unwrap();
        assert_eq!(web.max_channels, TunnelEndpoint::DEFAULT_MAX_CHANNELS);
        assert_eq!(web.connect_timeout, TunnelEndpoint::DEFAULT_CONNECT_TIMEOUT);
        assert_eq!(
            cfg.capabilities(),
            ["tunnel:foxglove", "tunnel:web", "tunnel:ssh", "ssh"]
        );
        // Only `ssh` has an unprefixed alias.
        assert_eq!(cfg.endpoint_for_label("foxglove"), None);
    }

    #[test]
    fn allowlist_rejects_unknown_names() {
        let cfg = TunnelConfig::new(vec![TunnelEndpoint::new("web", "127.0.0.1:8080")]).unwrap();
        for label in [
            "tunnel:other",
            "tunnel:ssh",
            "ssh",
            "tunnel:",
            "web",
            "telemetry",
        ] {
            assert_eq!(cfg.endpoint_for_label(label), None, "{label:?}");
        }
        assert!(cfg.endpoint_for_label("tunnel:web").is_some());
    }

    #[test]
    fn invalid_tunnel_lists_fail() {
        let bad = [
            "not json",
            r#"{"name":"web","target":"127.0.0.1:80"}"#,
            r#"[{"name":"web"}]"#,
            r#"[{"name":"web","target":"127.0.0.1:80","port":80}]"#,
            r#"[{"name":"Web","target":"127.0.0.1:80"}]"#,
            r#"[{"name":"","target":"127.0.0.1:80"}]"#,
            r#"[{"name":"web","target":"127.0.0.1"}]"#,
            r#"[{"name":"web","target":":80"}]"#,
            r#"[{"name":"web","target":"127.0.0.1:0"}]"#,
            r#"[{"name":"web","target":"127.0.0.1:80","max_channels":0}]"#,
            r#"[{"name":"web","target":"127.0.0.1:80","connect_timeout_ms":0}]"#,
            r#"[{"name":"web","target":"127.0.0.1:80"},{"name":"web","target":"127.0.0.1:81"}]"#,
        ];
        for json in bad {
            assert!(
                TunnelConfig::from_lookup(lookup(&[("VANTAGE_TUNNELS", json)])).is_err(),
                "{json}"
            );
        }
    }

    #[test]
    fn ssh_defined_twice_fails() {
        let res = TunnelConfig::from_lookup(lookup(&[
            (
                "VANTAGE_TUNNELS",
                r#"[{"name":"ssh","target":"127.0.0.1:22"}]"#,
            ),
            ("VANTAGE_SSH_ENABLE", "1"),
        ]));
        assert!(res.is_err());
        // Either source alone is fine.
        let cfg = TunnelConfig::from_lookup(lookup(&[(
            "VANTAGE_TUNNELS",
            r#"[{"name":"ssh","target":"127.0.0.1:2222"}]"#,
        )]))
        .unwrap();
        assert_eq!(
            cfg.endpoint_for_label("ssh").unwrap().target,
            "127.0.0.1:2222"
        );
    }

    #[tokio::test]
    async fn channel_cap_is_per_endpoint_per_session() {
        let rt = tokio::runtime::Handle::current();
        let mut a = TunnelEndpoint::new("a", "127.0.0.1:1");
        a.max_channels = 2;
        let mut b = TunnelEndpoint::new("b", "127.0.0.1:2");
        b.max_channels = 1;
        let pending = || std::future::pending::<()>();

        let mut session = SessionTunnels::default();
        assert!(session.try_spawn(&a, &rt, pending));
        assert!(session.try_spawn(&a, &rt, pending));
        let mut started = false;
        assert!(!session.try_spawn(&a, &rt, || {
            started = true;
            pending()
        }));
        assert!(!started, "a refused channel is never started");
        // `a` being full does not block `b`, which has its own cap.
        assert!(session.try_spawn(&b, &rt, pending));
        assert!(!session.try_spawn(&b, &rt, pending));

        // Another session has its own budget.
        let mut other = SessionTunnels::default();
        assert!(other.try_spawn(&b, &rt, pending));

        // A finished channel frees its slot.
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let mut c = TunnelEndpoint::new("c", "127.0.0.1:3");
        c.max_channels = 1;
        assert!(session.try_spawn(&c, &rt, || async {
            let _ = done_rx.await;
        }));
        assert!(!session.try_spawn(&c, &rt, pending));
        done_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !session.try_spawn(&c, &rt, pending) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("slot freed after the channel ended");

        session.abort_all();
        other.abort_all();
    }
}
