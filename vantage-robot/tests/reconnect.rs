//! The robot binary finds its coordinator again after losing it.

use std::process::{Child, Command, Stdio};
use std::time::Duration;

use tokio::net::TcpListener;
use vantage_protocol::SessionId;
use vantage_protocol::signalling::{RobotMsg, ServerMsg};
use vantage_signalling::ws::{PeerWs, PeerWsRx, PeerWsTx};

struct Robot(Child);

impl Drop for Robot {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start_robot(addr: std::net::SocketAddr) -> Robot {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_vantage-robot"));
    for (key, _) in std::env::vars_os() {
        let name = key.to_string_lossy();
        if name.starts_with("VANTAGE_") || name.starts_with("OTEL_") {
            cmd.env_remove(&key);
        }
    }
    cmd.env("VANTAGE_COORDINATOR", format!("ws://{addr}"))
        // Only read by a ros build: no files in /dev/shm, and no peers.
        .env("FASTDDS_BUILTIN_TRANSPORTS", "UDPv4")
        .env("ROS_AUTOMATIC_DISCOVERY_RANGE", "OFF")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    Robot(cmd.spawn().unwrap())
}

/// The robot's next WebSocket, once it has registered. Its `/ice` fetches are not
/// WebSockets and are refused.
async fn registered(listener: &TcpListener) -> (PeerWsTx, PeerWsRx) {
    let link = async {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            if let Ok(ws) = PeerWs::accept(stream).await {
                let (tx, mut rx) = ws.split();
                let first = rx.recv().await.unwrap();
                assert!(matches!(first, Some(RobotMsg::Register(_))), "{first:?}");
                return (tx, rx);
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(40), link)
        .await
        .expect("robot registers")
}

/// The software stop state in the next telemetry.
async fn stop_state(tx: &mut PeerWsTx, rx: &mut PeerWsRx) -> Option<bool> {
    let from = SessionId("a".into());
    tx.send(&ServerMsg::SubscribeTelemetry { from })
        .await
        .unwrap();
    loop {
        if let RobotMsg::Telemetry { info, .. } = rx.recv().await.unwrap().unwrap() {
            return info.stop_latched;
        }
    }
}

#[tokio::test]
async fn registers_again_after_the_link_drops_and_keeps_the_stop_state() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _robot = start_robot(listener.local_addr().unwrap());

    let (mut tx, mut rx) = registered(&listener).await;
    assert_eq!(stop_state(&mut tx, &mut rx).await, Some(true));
    let resume = ServerMsg::Command {
        from: SessionId("a".into()),
        id: 1,
        cmd: vantage_protocol::Command::Resume,
    };
    tx.send(&resume).await.unwrap();
    while stop_state(&mut tx, &mut rx).await != Some(false) {}
    drop((tx, rx));

    let (mut tx, mut rx) = registered(&listener).await;
    assert_eq!(stop_state(&mut tx, &mut rx).await, Some(false));
}

#[tokio::test]
async fn registers_with_a_coordinator_that_starts_later() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _robot = start_robot(addr);
    // Its first request, then nothing listens.
    drop(listener.accept().await.unwrap());
    drop(listener);
    tokio::time::sleep(Duration::from_secs(2)).await;

    registered(&TcpListener::bind(addr).await.unwrap()).await;
}

#[tokio::test]
async fn gives_up_on_a_silent_link() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _robot = start_robot(listener.local_addr().unwrap());
    // Open but never read again, so no ping is answered.
    let _silent = registered(&listener).await;
    registered(&listener).await;
}
