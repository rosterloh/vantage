//! `ssh-proxy` carries the SSH byte stream on stdout, so no log may go there.

use std::process::{Command, Stdio};

/// `ssh-proxy` without a robot, which logs its OTLP setup and then fails.
fn ssh_proxy(otlp_endpoint: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_vantage-client"));
    cmd.arg("ssh-proxy")
        .env("RUST_LOG", "info")
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", otlp_endpoint);
    cmd
}

#[test]
fn logs_go_to_stderr_only() {
    for (endpoint, expected) in [
        ("http://127.0.0.1:9", "opentelemetry export enabled"),
        // Refused, so this one logs without the exporter.
        ("https://127.0.0.1:9", "OTLP setup failed"),
    ] {
        let output = ssh_proxy(endpoint).output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(expected), "{stderr}");
        assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    }
}

#[test]
fn a_closed_stderr_does_not_panic() {
    for endpoint in ["http://127.0.0.1:9", "https://127.0.0.1:9"] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let mut cmd = ssh_proxy(endpoint);
        let status = cmd.stdout(Stdio::null()).stderr(writer).status().unwrap();
        // A panic would be 101.
        assert_eq!(status.code(), Some(1), "{endpoint}: {status}");
    }
}
