//! ROS topic settings on a build that cannot use them.
#![cfg(not(feature = "ros"))]

use std::process::Command;

#[test]
fn topics_set_without_ros_support_are_named_in_a_warning() {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_vantage-robot"));
    for (key, _) in std::env::vars_os() {
        let name = key.to_string_lossy();
        if name.starts_with("VANTAGE_") || name.starts_with("OTEL_") {
            cmd.env_remove(&key);
        }
    }
    let output = cmd
        .env("RUST_LOG", "warn")
        .env("VANTAGE_COORDINATOR", "ws://127.0.0.1:9")
        .env("VANTAGE_ROS_BATTERY_TOPIC", "/battery_state")
        .env("VANTAGE_ROS_DIAGNOSTICS_TOPIC", "")
        .env("VANTAGE_ROS_JOINT_STATES_TOPIC", "/joint_states")
        .env("VANTAGE_CMD_VEL_TOPIC", "/cmd_vel")
        // Checked after the topics, and stops the robot so that this test ends.
        .env("VANTAGE_INTERFACES", "not-an-address")
        .output()
        .unwrap();
    let log = [output.stdout, output.stderr].concat();
    let log = String::from_utf8_lossy(&log);
    assert!(
        log.contains("ignoring VANTAGE_ROS_BATTERY_TOPIC, VANTAGE_ROS_JOINT_STATES_TOPIC:"),
        "{log}"
    );
    assert!(log.contains("ignoring VANTAGE_CMD_VEL_TOPIC:"), "{log}");
}
