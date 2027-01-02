//! Driving the base from teleop over `cmd_vel`, against a mock graph: the real
//! robot binary, a stand-in coordinator, an operator WebRTC peer and a DDS
//! subscriber on the topic. Software only — no hardware, no odometry sim.
//!
//! Each test drives until the scaled command reaches the topic, then releases
//! the drive (watchdog trip, `Stop`, disconnect, or killing the process) and
//! checks what reaches the topic afterwards: zero for the stop window, then
//! silence, so the base's own timeout takes over.

#![cfg(feature = "ros")]

use std::io::Read;
use std::process::{Child, Command as Process, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rclrs::{Context, CreateBasicExecutor, IntoPrimitiveOptions, SpinOptions};
use ros_env::geometry_msgs::msg::rmw::TwistStamped;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use vantage_protocol::signalling::{RobotMsg, ServerMsg};
use vantage_protocol::{Command, ControlMsg, SessionId, Teleop};
use vantage_signalling::peer::{Peer, PeerEvent};
use vantage_signalling::ws::{PeerWs, PeerWsRx, PeerWsTx};

/// The driver below sends Move{0.5, 0}; with limits 0.6/0.3 that is 0.3 m/s.
const DRIVING: f64 = 0.3;
/// The zero window from `cmd_vel.rs`: zero is published this long, then silence.
const ZERO_WINDOW: Duration = Duration::from_secs(1);

struct Robot(Child);

impl Drop for Robot {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The robot under test, an operator peer driving it, and everything this
/// process receives on the topic.
struct Graph {
    robot: Robot,
    /// Messages on the topic, with the time this process saw them.
    obs: mpsc::UnboundedReceiver<(Instant, TwistStamped)>,
    /// Operator -> robot over the stand-in coordinator.
    to_robot: mpsc::UnboundedSender<ServerMsg>,
    /// Resume once, then Move every 100 ms; abort it to go quiet.
    drive: JoinHandle<()>,
    /// When the last non-zero command was published, if any.
    last_drive: Option<Instant>,
}

impl Graph {
    /// The next message on the topic.
    async fn next(&mut self) -> (Instant, TwistStamped) {
        let (at, msg) = tokio::time::timeout(Duration::from_secs(20), self.obs.recv())
            .await
            .expect("a message on the topic within 20s")
            .expect("the subscriber outlives the test");
        self.record(at, &msg);
        (at, msg)
    }

    /// Note a non-zero command's arrival: the zero window must follow it.
    fn record(&mut self, at: Instant, msg: &TwistStamped) {
        if msg.twist.linear.x != 0.0 || msg.twist.angular.z != 0.0 {
            self.last_drive = Some(at);
        }
    }

    /// Wait until the scaled drive command is published.
    async fn wait_driving(&mut self) {
        loop {
            let (_, msg) = self.next().await;
            if (msg.twist.linear.x - DRIVING).abs() < 1e-9 && msg.twist.angular.z == 0.0 {
                return;
            }
        }
    }

    /// Everything received since the last drain.
    fn drain(&mut self) -> Vec<(Instant, f64, f64)> {
        let mut out = Vec::new();
        while let Ok((at, msg)) = self.obs.try_recv() {
            self.record(at, &msg);
            out.push((at, msg.twist.linear.x, msg.twist.angular.z));
        }
        out
    }
}

/// After the drive is released: zero for the stop window, then silence.
/// `latency` bounds how long the release takes to reach the publisher — a
/// watchdog trip adds `CONTROL_TIMEOUT` plus a watchdog tick.
async fn assert_zero_then_silent(graph: &mut Graph, released: Instant, latency: Duration) {
    // Past the window plus a margin, so the silence is established, not hoped.
    tokio::time::sleep(latency + ZERO_WINDOW + Duration::from_millis(800)).await;
    let msgs = graph.drain();
    let last_drive = graph
        .last_drive
        .expect("the drive was published before the release");
    assert!(
        msgs.iter()
            .any(|(t, l, a)| *t > last_drive && *l == 0.0 && *a == 0.0),
        "zero was published after the release: {msgs:?}"
    );
    let last = msgs.iter().map(|(t, ..)| *t).max().unwrap();
    assert!(
        last < released + latency + ZERO_WINDOW + Duration::from_millis(500),
        "the topic stayed busy past the stop window: {msgs:?}"
    );
    // The silence is durable: nothing more arrives.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let more = graph.drain();
    assert!(
        more.is_empty(),
        "the topic kept publishing after the window: {more:?}"
    );
}

/// The robot under test, a stand-in coordinator, an operator peer and a DDS
/// subscriber on `topic`. The operator Resume's and then Moves every 100 ms;
/// the returned handle aborts that when the test wants the operator quiet.
async fn graph(topic: &str) -> Graph {
    // The robot's publisher must be findable from this process: localhost
    // discovery, which the default range does not do. Set once — every graph
    // here wants the same value.
    static DISCOVERY: std::sync::Once = std::sync::Once::new();
    DISCOVERY
        .call_once(|| unsafe { std::env::set_var("ROS_AUTOMATIC_DISCOVERY_RANGE", "LOCALHOST") });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut cmd = Process::new(env!("CARGO_BIN_EXE_vantage-robot"));
    for (key, _) in std::env::vars_os() {
        let name = key.to_string_lossy();
        if name.starts_with("VANTAGE_") || name.starts_with("OTEL_") {
            cmd.env_remove(&key);
        }
    }
    let robot = Robot(
        cmd.env("VANTAGE_COORDINATOR", format!("ws://{addr}"))
            .env("VANTAGE_CMD_VEL_TOPIC", topic)
            .env("VANTAGE_CMD_VEL_MAX_LINEAR", "0.6")
            .env("VANTAGE_CMD_VEL_MAX_ANGULAR", "0.3")
            .env("ROS_AUTOMATIC_DISCOVERY_RANGE", "LOCALHOST")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    // The robot's `/ice` fetch comes first and fails the upgrade; it then dials
    // the WebSocket, which this accept loop picks up.
    let ws = loop {
        let (stream, _) = listener.accept().await.unwrap();
        if let Ok(ws) = PeerWs::accept(stream).await {
            break ws;
        }
    };
    let (tx, rx) = ws.split();

    // A DDS subscriber on the topic, spun on its own thread. Node and
    // subscription are leaked like the robot's own ROS handles: dropping them
    // would cancel delivery, and the test process exits anyway.
    let (obs_tx, obs) = mpsc::unbounded_channel();
    let executor = Context::default_from_env().unwrap().create_basic_executor();
    let node = executor.create_node("vantage_cmd_vel_test").unwrap();
    let subscription = node
        .create_subscription::<TwistStamped, _>(
            topic.best_effort().keep_last(200),
            move |msg: TwistStamped| {
                let _ = obs_tx.send((Instant::now(), msg));
            },
        )
        .unwrap();
    std::mem::forget((node, subscription));
    std::thread::spawn(move || {
        let mut executor = executor;
        loop {
            if !executor.spin(SpinOptions::default()).is_empty() {
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    });

    // The operator: a WebRTC peer signalling through the stand-in coordinator.
    let session = SessionId("op".into());
    let peer = Arc::new(Peer::new(&[]).unwrap());
    let (to_robot_tx, to_robot_rx) = mpsc::unbounded_channel::<ServerMsg>();
    relay(peer.clone(), tx, rx, session.clone(), to_robot_rx);
    to_robot_tx
        .send(ServerMsg::ClientConnected { session })
        .unwrap();
    let drive_peer = peer.clone();
    let drive = tokio::spawn(async move {
        drive_peer.wait_command_open().await;
        drive_peer
            .send_control(&ControlMsg::Command(Command::Resume))
            .unwrap();
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            tick.tick().await;
            // Dropped until the control channel opens; then the latest command.
            let _ = drive_peer.send_control(&ControlMsg::Teleop(Teleop::Move {
                linear: 0.5,
                angular: 0.0,
            }));
        }
    });
    Graph {
        robot,
        obs,
        to_robot: to_robot_tx,
        drive,
        last_drive: None,
    }
}

/// Relay signalling between the operator peer and the robot through the
/// stand-in coordinator, until the robot closes the link.
fn relay(
    peer: Arc<Peer>,
    mut tx: PeerWsTx,
    mut rx: PeerWsRx,
    session: SessionId,
    mut to_robot: mpsc::UnboundedReceiver<ServerMsg>,
) {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                msg = rx.recv::<RobotMsg>() => match msg {
                    Ok(Some(RobotMsg::Signal { signal, .. })) => {
                        if peer.handle_signal(signal).is_err() {
                            break;
                        }
                    }
                    Ok(Some(_)) => {} // heartbeats, telemetry: not for the peer
                    Ok(None) | Err(_) => break,
                },
                ev = peer.recv_event() => match ev {
                    Some(PeerEvent::LocalDescription(sig) | PeerEvent::LocalIce(sig)) => {
                        let out = ServerMsg::Signal { from: Some(session.clone()), signal: sig };
                        if tx.send(&out).await.is_err() {
                            break;
                        }
                    }
                    Some(_) => {}
                    None => break,
                },
                Some(out) = to_robot.recv() => {
                    if tx.send(&out).await.is_err() {
                        break;
                    }
                }
            }
        }
    });
}

/// A watchdog trip (the operator goes quiet) zeroes the drive, then goes silent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_watchdog_trip_zeroes_the_drive_then_goes_silent() {
    let mut g = graph("/v93_cmd_vel_watchdog").await;
    g.wait_driving().await;
    // The operator stops sending: the watchdog trips CONTROL_TIMEOUT later.
    g.drive.abort();
    let released = Instant::now();
    assert_zero_then_silent(&mut g, released, Duration::from_millis(700)).await;
}

/// `Stop` zeroes the drive even while teleop keeps arriving, then goes silent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_zeroes_the_drive_then_goes_silent() {
    let mut g = graph("/v93_cmd_vel_stop").await;
    g.wait_driving().await;
    // The driver keeps Moving; the latch must still win.
    g.to_robot
        .send(ServerMsg::Command {
            from: SessionId("op".into()),
            id: 1,
            cmd: Command::Stop,
        })
        .unwrap();
    let released = Instant::now();
    assert_zero_then_silent(&mut g, released, Duration::from_millis(100)).await;
}

/// A disconnect zeroes the drive, then goes silent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_disconnect_zeroes_the_drive_then_goes_silent() {
    let mut g = graph("/v93_cmd_vel_disconnect").await;
    g.wait_driving().await;
    g.to_robot
        .send(ServerMsg::ClientDisconnected {
            session: SessionId("op".into()),
        })
        .unwrap();
    let released = Instant::now();
    assert_zero_then_silent(&mut g, released, Duration::from_millis(100)).await;
}

/// Killing the process leaves the topic silent: no zero window, no publisher.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killing_the_process_leaves_the_topic_silent() {
    let mut g = graph("/v93_cmd_vel_kill").await;
    g.wait_driving().await;
    g.robot.0.kill().unwrap();
    let killed = Instant::now();
    // In-flight DDS delivery is far below this; anything later is a leak.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let late: Vec<_> = g
        .drain()
        .into_iter()
        .filter(|(t, ..)| *t > killed + Duration::from_millis(300))
        .collect();
    assert!(
        late.is_empty(),
        "messages arrived after the robot died: {late:?}"
    );
}

/// A drive topic without limits refuses to start: the error names the missing
/// variable, and the robot exits before it dials the coordinator. The bogus
/// interface below is the backstop — if the refusal ever regressed, the robot
/// would die on it instead of hanging the test.
#[test]
fn a_topic_without_limits_refuses_to_start() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut cmd = Process::new(env!("CARGO_BIN_EXE_vantage-robot"));
    for (key, _) in std::env::vars_os() {
        let name = key.to_string_lossy();
        if name.starts_with("VANTAGE_") || name.starts_with("OTEL_") {
            cmd.env_remove(&key);
        }
    }
    let mut robot = Robot(
        cmd.env("VANTAGE_COORDINATOR", format!("ws://{addr}"))
            .env("VANTAGE_CMD_VEL_TOPIC", "/v93_cmd_vel_refusal")
            .env("VANTAGE_INTERFACES", "not-an-address")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut err = String::new();
    robot
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut err)
        .unwrap();
    let status = robot.0.wait().unwrap();
    assert_eq!(status.code(), Some(1), "{status}\n{err}");
    assert!(err.contains("VANTAGE_CMD_VEL_MAX_LINEAR"), "{err}");
}
