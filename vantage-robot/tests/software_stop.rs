//! The robot binary against a stand-in coordinator: two control-lane operators
//! share one software stop. No WebRTC peer is created.

use std::process::{Child, Command as Process, Stdio};
use std::time::Duration;

use tokio::net::TcpListener;
use vantage_protocol::signalling::{RobotMsg, ServerMsg};
use vantage_protocol::{Command, SessionId};
use vantage_signalling::ws::{PeerWs, PeerWsRx, PeerWsTx};

struct Robot(Child);

impl Drop for Robot {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn start_robot() -> (Robot, PeerWsTx, PeerWsRx) {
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
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    // The robot's `/ice` fetch comes first and fails the upgrade; it then falls
    // back to default ICE servers and dials the WebSocket.
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        if let Ok(ws) = PeerWs::accept(stream).await {
            let (tx, rx) = ws.split();
            return (robot, tx, rx);
        }
    }
}

/// The software stop state in the next telemetry sent to `to`.
async fn next_state(rx: &mut PeerWsRx, to: &SessionId) -> Option<bool> {
    loop {
        match rx.recv::<RobotMsg>().await.unwrap() {
            Some(RobotMsg::Telemetry { to: t, info }) if t == *to => return info.stop_latched,
            Some(_) => {}
            None => panic!("robot closed the connection"),
        }
    }
}

async fn subscribe(tx: &mut PeerWsTx, from: &SessionId) {
    let from = from.clone();
    tx.send(&ServerMsg::SubscribeTelemetry { from })
        .await
        .unwrap();
}

#[tokio::test]
async fn every_operator_sees_the_stop_and_any_can_resume_it() {
    let scenario = async {
        let (_robot, mut tx, mut rx) = start_robot().await;
        let [a, b, late] = ["a", "b", "late"].map(|s| SessionId(s.into()));
        subscribe(&mut tx, &a).await;
        subscribe(&mut tx, &b).await;
        // Starts latched, and says so.
        assert_eq!(next_state(&mut rx, &a).await, Some(true));
        assert_eq!(next_state(&mut rx, &b).await, Some(true));

        // Each change is sent by one operator and seen by the other.
        for (id, from, cmd, other) in [
            (1, &b, Command::Resume, &a),
            (2, &a, Command::Stop, &b),
            (3, &b, Command::Resume, &a),
            (4, &a, Command::Stop, &b),
        ] {
            let from = from.clone();
            tx.send(&ServerMsg::Command { from, id, cmd })
                .await
                .unwrap();
            while next_state(&mut rx, other).await != Some(cmd == Command::Stop) {}
        }

        // An operator who connects after the change learns it from the first sample.
        subscribe(&mut tx, &late).await;
        assert_eq!(next_state(&mut rx, &late).await, Some(true));
    };
    tokio::time::timeout(Duration::from_secs(30), scenario)
        .await
        .expect("robot reports every change");
}
