//! SIGTERM while the robot binary is still starting, or busy once it runs.
#![cfg(unix)]

use std::io::Read;
use std::net::TcpListener;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use vantage_protocol::signalling::{RobotMsg, ServerMsg};
use vantage_signalling::ws::PeerWs;

struct Robot(Child);

impl Drop for Robot {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Robot {
    fn start(coordinator: &str, env: &[(&str, &str)]) -> Self {
        Self::start_with_stderr(coordinator, env, Stdio::inherit())
    }

    fn start_with_stderr(coordinator: &str, env: &[(&str, &str)], stderr: Stdio) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_vantage-robot"));
        for (key, _) in std::env::vars_os() {
            let name = key.to_string_lossy();
            if name.starts_with("VANTAGE_") || name.starts_with("OTEL_") {
                cmd.env_remove(&key);
            }
        }
        cmd.env("VANTAGE_COORDINATOR", coordinator)
            // Only read by a ros build: no files in /dev/shm, and no peers.
            .env("FASTDDS_BUILTIN_TRANSPORTS", "UDPv4")
            .env("ROS_AUTOMATIC_DISCOVERY_RANGE", "OFF")
            .envs(env.iter().copied())
            .stderr(stderr);
        Self(cmd.spawn().unwrap())
    }

    fn sigterm(&self) {
        let pid = self.0.id().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status();
        assert!(kill.unwrap().success());
    }

    fn wait(&mut self) -> ExitStatus {
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("the robot did not stop");
    }
}

#[test]
fn stops_while_the_coordinator_does_not_answer() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut robot = Robot::start(&format!("ws://{addr}"), &[]);
    // The `/ice` fetch is refused; the WebSocket dial after it is never answered.
    drop(listener.accept().unwrap());
    let _dial = listener.accept().unwrap();
    robot.sigterm();
    let status = robot.wait();
    assert_eq!(status.code(), Some(0), "{status}");
}

/// The main loop is held in the middle of a pass: it logs a message longer than
/// the stderr pipe holds, and nobody reads the rest until the signal has arrived.
#[tokio::test]
async fn a_stop_while_the_main_loop_is_busy_is_not_lost() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let env = [("RUST_LOG", "warn")];
    let mut robot = Robot::start_with_stderr(&format!("ws://{addr}"), &env, Stdio::piped());
    // The `/ice` fetch comes first and is not a WebSocket.
    let (mut tx, mut rx) = loop {
        let (stream, _) = listener.accept().await.unwrap();
        if let Ok(ws) = PeerWs::accept(stream).await {
            break ws.split();
        }
    };
    // Heartbeats come from the main loop, so it has polled the signal before.
    while !matches!(rx.recv().await.unwrap(), Some(RobotMsg::Heartbeat)) {}
    let message = "x".repeat(1 << 20);
    tx.send(&ServerMsg::Error { message }).await.unwrap();

    let mut stderr = robot.0.stderr.take().unwrap();
    let mut seen = Vec::new();
    while !seen.ends_with(b"xxxx") {
        let mut buf = [0; 1024];
        let n = stderr.read(&mut buf).unwrap();
        assert_ne!(n, 0, "exited early");
        seen.extend_from_slice(&buf[..n]);
    }
    robot.sigterm();
    // Lets the signal reach its listeners, if any, before the loop goes on.
    tokio::time::sleep(Duration::from_millis(500)).await;
    std::thread::spawn(move || std::io::copy(&mut stderr, &mut std::io::sink()));
    let status = robot.wait();
    assert_eq!(status.code(), Some(0), "{status}");
}

#[cfg(feature = "ros")]
mod ros {
    use std::fs::File;
    use std::path::{Path, PathBuf};
    use std::sync::mpsc;

    use super::*;

    impl Robot {
        fn catches_sigterm(&self) -> bool {
            let status = std::fs::read_to_string(format!("/proc/{}/status", self.0.id())).unwrap();
            let caught = status.lines().find_map(|l| l.strip_prefix("SigCgt:"));
            // Bit 14 is signal 15, SIGTERM.
            u64::from_str_radix(caught.unwrap().trim(), 16).unwrap() & (1 << 14) != 0
        }
    }

    /// A robot whose ROS setup stops at the returned FIFO, where Fast DDS looks for
    /// its profiles, until a writer has opened and closed it.
    fn start_robot(test: &str) -> (Robot, PathBuf) {
        let name = format!("{test}-{}", std::process::id());
        let fifo = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        let mkfifo = Command::new("mkfifo").arg(&fifo).status();
        assert!(mkfifo.unwrap().success());
        let env = [
            ("RMW_IMPLEMENTATION", "rmw_fastrtps_cpp"),
            ("FASTDDS_DEFAULT_PROFILES_FILE", fifo.to_str().unwrap()),
        ];
        (Robot::start("ws://127.0.0.1:9", &env), fifo)
    }

    #[test]
    fn a_stop_waits_for_ros_setup() {
        let (mut robot, fifo) = start_robot("held");
        // Opening a FIFO for writing waits for its reader, so for ROS setup.
        let (tx, rx) = mpsc::channel();
        let path = fifo.clone();
        std::thread::spawn(move || tx.send(File::options().write(true).open(path)));
        let writer = rx.recv_timeout(Duration::from_secs(20));
        let _ = std::fs::remove_file(&fifo);
        let writer = writer.expect("Fast DDS never read its profiles").unwrap();
        robot.sigterm();
        drop(writer);
        // Not killed by the signal, which could be halfway through a file in /dev/shm.
        let status = robot.wait();
        assert_eq!(status.code(), Some(0), "{status}");
    }

    #[test]
    fn a_stop_does_not_wait_forever_for_ros_setup() {
        let (mut robot, fifo) = start_robot("stuck");
        while !robot.catches_sigterm() {
            assert_eq!(robot.0.try_wait().unwrap(), None, "exited during startup");
            std::thread::sleep(Duration::from_millis(10));
        }
        robot.sigterm();
        let status = robot.wait();
        let _ = std::fs::remove_file(&fifo);
        assert_eq!(status.code(), Some(1), "{status}");
    }
}
