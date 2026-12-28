//! The robot's own state from opt-in topics, for telemetry. Callbacks only store
//! the latest message; [`RobotState`] summarises it when telemetry is sampled.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::{Context, Result};
use rclrs::{IntoPrimitiveOptions, Node};
use ros_env::diagnostic_msgs::msg::rmw::DiagnosticArray;
use ros_env::sensor_msgs::msg::rmw::{BatteryState, JointState};
use rosidl_runtime_rs::Message;

use crate::convert;
use crate::telemetry::RobotState;

/// The newest message on a topic and when it arrived. Its age counts from then, not
/// from the header stamp, which some nodes leave at zero or take from another clock.
struct Latest<T>(Slot<T>);

type Slot<T> = Arc<Mutex<Option<(Instant, Arc<T>)>>>;

impl<T: Message + Sync> Latest<T> {
    /// Subscribe to the topic named by `var`; `None` if that is unset or empty.
    fn subscribe(node: &Node, var: &str) -> Result<Option<Self>> {
        let Some(topic) = std::env::var(var).ok().filter(|t| !t.is_empty()) else {
            return Ok(None);
        };
        let latest = Slot::<T>::default();
        let store = latest.clone();
        // Best effort matches every publisher; depth 1, as only the newest is used.
        let subscription = node
            .create_subscription::<T, _>(
                topic.as_str().best_effort().keep_last(1),
                move |msg: T| *store.lock().unwrap() = Some((Instant::now(), Arc::new(msg))),
            )
            .with_context(|| format!("{var}={topic}"))?;
        // Leaked like every ROS handle, also if a later step fails.
        std::mem::forget(subscription);
        tracing::info!("telemetry includes ros topic {topic} ({var})");
        Ok(Some(Self(latest)))
    }

    /// `summary` of the latest message and its age in ms, or the default if there is
    /// none. Runs without the lock, so it never holds up the callback.
    fn read<S: Default>(&self, summary: impl FnOnce(u64, &T) -> S) -> S {
        let latest = self.0.lock().unwrap().clone();
        latest.map_or_else(S::default, |(at, msg)| {
            summary(at.elapsed().as_millis() as u64, &msg)
        })
    }
}

pub fn subscribe(node: &Node) -> Result<RobotState> {
    #[cfg(test)]
    let _ = tests::BRIDGE_NODE.set(node.clone());
    let battery = Latest::<BatteryState>::subscribe(node, "VANTAGE_ROS_BATTERY_TOPIC")?;
    let diagnostics = Latest::<DiagnosticArray>::subscribe(node, "VANTAGE_ROS_DIAGNOSTICS_TOPIC")?;
    let joints = Latest::<JointState>::subscribe(node, "VANTAGE_ROS_JOINT_STATES_TOPIC")?;
    Ok(Arc::new(move |info| {
        info.battery = battery.as_ref().map(|latest| {
            latest.read(|age, m| {
                convert::battery(age, m.percentage, m.voltage, m.power_supply_status)
            })
        });
        info.diagnostics = diagnostics.as_ref().map(|latest| {
            latest.read(|age, m| {
                let status = m.status.iter().map(|s| convert::Status {
                    level: s.level,
                    name: &s.name,
                    message: &s.message,
                });
                convert::diagnostics(age, status)
            })
        });
        info.joints = joints.as_ref().map(|latest| {
            latest.read(|age, m| convert::joints(age, m.name.iter().map(|n| &**n), &m.position))
        });
    }))
}

#[cfg(test)]
mod tests {
    use std::process::{Command, Stdio};
    use std::sync::OnceLock;
    use std::time::Duration;

    use ros_env::diagnostic_msgs::msg::rmw::DiagnosticStatus;
    use rosidl_runtime_rs::Sequence;
    use tokio::net::TcpListener;
    use vantage_protocol::SessionId;
    use vantage_protocol::signalling::{RobotMsg, ServerMsg};
    use vantage_protocol::telemetry::{Battery, DeviceInfo, DiagnosticLevel, Diagnostics, Joints};
    use vantage_signalling::ws::{PeerWs, PeerWsRx};

    use super::*;

    const CHILD: &str = "VANTAGE_ROS_STATE_TEST_CHILD";
    const PASSED: &str = "robot state check passed";

    /// The test publishes from the bridge's own node: with discovery off, which keeps
    /// DDS from leaving files in /dev/shm, no other participant would be found.
    pub static BRIDGE_NODE: OnceLock<Node> = OnceLock::new();

    /// The whole robot, against a stand-in coordinator with one operator. A child
    /// process, because the settings come from the environment and ROS must not be
    /// torn down.
    #[test]
    fn published_state_reaches_an_operator() {
        if std::env::var_os(CHILD).is_some() {
            return check_published_state();
        }
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        for (key, _) in std::env::vars_os() {
            let name = key.to_string_lossy();
            if name.starts_with("VANTAGE_") || name.starts_with("OTEL_") {
                cmd.env_remove(&key);
            }
        }
        let output = cmd
            .args(["--exact", "--nocapture"])
            .arg("ros::state::tests::published_state_reaches_an_operator")
            .env(CHILD, "1")
            .env("VANTAGE_ROS_BATTERY_TOPIC", "/test/battery")
            .env("VANTAGE_ROS_DIAGNOSTICS_TOPIC", "/test/diagnostics")
            .env("VANTAGE_ROS_JOINT_STATES_TOPIC", "/test/joint_states")
            .env("ROS_AUTOMATIC_DISCOVERY_RANGE", "OFF")
            .env("FASTDDS_BUILTIN_TRANSPORTS", "UDPv4")
            .stderr(Stdio::inherit())
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains(PASSED), "{stdout}");
    }

    /// The next telemetry sent to the operator.
    async fn telemetry(rx: &mut PeerWsRx) -> DeviceInfo {
        loop {
            match rx.recv::<RobotMsg>().await.unwrap() {
                Some(RobotMsg::Telemetry { info, .. }) => return info,
                Some(_) => {}
                None => panic!("robot closed the connection"),
            }
        }
    }

    #[tokio::main(worker_threads = 2)]
    async fn check_published_state() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // SAFETY: nothing else in this process uses the environment yet.
        unsafe { std::env::set_var("VANTAGE_COORDINATOR", format!("ws://{addr}")) };
        let scenario = async {
            // The robot's `/ice` fetch comes first and fails the upgrade.
            let (mut tx, mut rx) = loop {
                let (stream, _) = listener.accept().await.unwrap();
                if let Ok(ws) = PeerWs::accept(stream).await {
                    break ws.split();
                }
            };
            let from = SessionId("op".into());
            tx.send(&ServerMsg::SubscribeTelemetry { from })
                .await
                .unwrap();
            // Set up but silent is not the same as not set up.
            let info = telemetry(&mut rx).await;
            assert_eq!(info.battery, Some(Battery::default()));
            assert_eq!(info.diagnostics, Some(Diagnostics::default()));
            assert_eq!(info.joints, Some(Joints::default()));

            let node = BRIDGE_NODE.get().unwrap();
            let battery = node
                .create_publisher::<BatteryState>("/test/battery")
                .unwrap();
            let diagnostics = node
                .create_publisher::<DiagnosticArray>("/test/diagnostics")
                .unwrap();
            let joints = node
                .create_publisher::<JointState>("/test/joint_states")
                .unwrap();
            let info = loop {
                // Repeats because the subscriptions are best effort.
                battery
                    .publish(&BatteryState {
                        percentage: 0.5,
                        voltage: f32::NAN,
                        power_supply_status: BatteryState::POWER_SUPPLY_STATUS_CHARGING,
                        ..Default::default()
                    })
                    .unwrap();
                let status = |level, name: &str| DiagnosticStatus {
                    level,
                    name: name.into(),
                    ..Default::default()
                };
                diagnostics
                    .publish(&DiagnosticArray {
                        status: Sequence::from_iter([
                            status(DiagnosticStatus::OK, "camera"),
                            status(DiagnosticStatus::WARN, "arm"),
                        ]),
                        ..Default::default()
                    })
                    .unwrap();
                joints
                    .publish(&JointState {
                        name: Sequence::from_iter(["elbow".into()]),
                        position: Sequence::from_iter([-1.5]),
                        ..Default::default()
                    })
                    .unwrap();
                let info = telemetry(&mut rx).await;
                let received = [
                    info.battery.as_ref().unwrap().age_ms,
                    info.diagnostics.as_ref().unwrap().age_ms,
                    info.joints.as_ref().unwrap().age_ms,
                ];
                if received.iter().all(Option::is_some) {
                    break info;
                }
            };
            let battery = info.battery.unwrap();
            assert_eq!(battery.charge_percent, Some(50.0));
            assert_eq!(battery.voltage, None);
            assert_eq!(battery.charging, Some(true));

            let diagnostics = info.diagnostics.unwrap();
            assert_eq!(diagnostics.worst, Some(DiagnosticLevel::Warn));
            assert_eq!(diagnostics.not_ok.len(), 1);
            assert_eq!(diagnostics.not_ok[0].name, "arm");

            let joints = info.joints.unwrap();
            assert_eq!(joints.positions.len(), 1);
            assert_eq!(joints.positions[0].name, "elbow");
            assert_eq!(joints.positions[0].position, Some(-1.5));

            // Nothing is published any more, so the values only get older.
            let later = telemetry(&mut rx).await.battery.unwrap();
            assert!(later.age_ms > battery.age_ms, "{later:?} after {battery:?}");
            println!("{PASSED}");
        };
        tokio::select! {
            result = crate::run() => panic!("the robot stopped: {result:?}"),
            done = tokio::time::timeout(Duration::from_secs(30), scenario) => {
                crate::ros::exit(Ok(done.map_err(Into::into)))
            }
        }
    }
}
