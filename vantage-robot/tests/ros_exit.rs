//! A ROS build must end without running the global destructors of the ROS
//! libraries: Fast DDS threads are still using what they destroy.
#![cfg(feature = "ros")]

use std::io::{BufRead, BufReader, Read};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

/// Whether process `pid` has a handler for `signal`.
fn catches(pid: u32, signal: i32) -> bool {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    status
        .lines()
        .find_map(|l| l.strip_prefix("SigCgt:"))
        .and_then(|mask| u64::from_str_radix(mask.trim(), 16).ok())
        .is_some_and(|mask| mask >> (signal - 1) & 1 == 1)
}

/// Starts the robot, sends it `signal` (if any) once it is up, and checks its
/// exit status and that the dynamic loader finalised no ROS library.
fn check_exit(signal: Option<i32>, env: &[(&str, &str)], status: i32) -> String {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_vantage-robot"));
    for (key, _) in std::env::vars_os() {
        let name = key.to_string_lossy();
        if name.starts_with("VANTAGE_") || name.starts_with("OTEL_") {
            cmd.env_remove(&key);
        }
    }
    let mut robot = cmd
        .env("VANTAGE_COORDINATOR", "ws://127.0.0.1:9") // nothing listens here
        .env("RUST_LOG", "info")
        // No shared memory, where an exiting participant leaves files. Only `OFF` is
        // both local and lets Fast DDS read its own transport setting.
        .env("ROS_AUTOMATIC_DISCOVERY_RANGE", "OFF")
        .env("FASTDDS_BUILTIN_TRANSPORTS", "UDPv4")
        // glibc then reports every library it finalises, on stderr.
        .env("LD_DEBUG", "files")
        .envs(env.iter().copied())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = robot.id();
    let mut stderr = robot.stderr.take().unwrap();
    let stderr = std::thread::spawn(move || {
        let mut out = Vec::new();
        stderr.read_to_end(&mut out).unwrap();
        String::from_utf8_lossy(&out).into_owned()
    });
    // A hang fails the test instead of blocking it.
    let (done, waiting) = mpsc::channel::<()>();
    let watchdog = std::thread::spawn(move || {
        if waiting.recv_timeout(Duration::from_secs(60)) == Err(mpsc::RecvTimeoutError::Timeout) {
            // SAFETY: `robot` is waited for only after its output ends, so the pid is its own.
            unsafe { libc::kill(pid as i32, libc::SIGKILL) };
        }
    });

    let mut log = String::new();
    for line in BufReader::new(robot.stdout.take().unwrap()).lines() {
        let line = line.unwrap();
        // The robot logs every 30th frame, so this is retried until it is ready.
        if let Some(signal) = signal
            && catches(pid, signal)
        {
            // SAFETY: as above.
            unsafe { libc::kill(pid as i32, signal) };
        }
        log.push_str(&line);
        log.push('\n');
    }
    drop(done);
    watchdog.join().unwrap();
    let exit = robot.wait().unwrap();
    let stderr = stderr.join().unwrap();
    assert_eq!(exit.code(), Some(status), "{exit}\n{log}");

    // GStreamer's plugin scanner inherits LD_DEBUG, so match on the robot's pid.
    let ros_lib = |what: &str| {
        stderr.lines().any(|l| {
            l.trim_start().starts_with(&format!("{pid}:"))
                && l.contains(what)
                && l.contains("librmw_fastrtps")
        })
    };
    assert!(ros_lib("calling init"), "LD_DEBUG reported nothing");
    assert!(!ros_lib("calling fini"), "global destructors ran");
    log + &stderr
}

#[test]
fn signals_exit_cleanly() {
    for signal in [libc::SIGTERM, libc::SIGINT] {
        let output = check_exit(Some(signal), &[], 0);
        assert!(output.contains("shutdown signal received"), "{output}");
    }
}

#[test]
fn an_error_after_ros_has_started_is_reported() {
    let output = check_exit(None, &[("VANTAGE_INTERFACES", "eth0")], 1);
    assert!(
        output.contains("Error: VANTAGE_INTERFACES: 'eth0'"),
        "{output}"
    );
}
