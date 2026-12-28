use serde::{Deserialize, Serialize};

/// A single temperature sensor reading.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TempReading {
    pub label: String,
    pub celsius: f32,
}

/// The robot's battery, from a ROS `sensor_msgs/BatteryState`. Missing values were
/// not measured, or make no sense.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Battery {
    /// Time since the robot received the values; `None` if it never did.
    pub age_ms: Option<u64>,
    pub charge_percent: Option<f32>,
    pub voltage: Option<f32>,
    pub charging: Option<bool>,
}

/// A `diagnostic_msgs/DiagnosticStatus` level, least to most severe. `Stale` ranks
/// below `Error`: a component gone quiet must not hide one that reports a fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticLevel {
    Ok,
    Warn,
    Stale,
    Error,
}

/// A component whose diagnostics are not OK.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiagnosticFault {
    pub level: DiagnosticLevel,
    pub name: String,
}

/// Summary of a ROS `diagnostic_msgs/DiagnosticArray`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Diagnostics {
    /// Time since the robot received the values; `None` if it never did.
    pub age_ms: Option<u64>,
    /// `None` if the message lists no components, which is not the same as OK.
    pub worst: Option<DiagnosticLevel>,
    /// The most severe first. The robot limits how many it sends.
    pub not_ok: Vec<DiagnosticFault>,
    /// How many are not OK, including any left out of `not_ok`.
    pub not_ok_total: u32,
}

/// One joint's position in radians or metres; `None` if the message has none.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JointPosition {
    pub name: String,
    pub position: Option<f32>,
}

/// Summary of a ROS `sensor_msgs/JointState`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Joints {
    /// Time since the robot received the values; `None` if it never did.
    pub age_ms: Option<u64>,
    /// In message order. The robot limits how many it sends.
    pub positions: Vec<JointPosition>,
    /// How many joints there are, including any left out of `positions`.
    pub total: u32,
}

/// Host/device metrics sampled by the robot and shown beside the video.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeviceInfo {
    pub cpu_percent: f32,
    pub mem_used_mb: u64,
    pub mem_total_mb: u64,
    pub temps: Vec<TempReading>,
    pub uptime_s: u64,
    /// The robot's software stop latch: `Some(true)` while it ignores teleop until
    /// a `Resume`. `None` (a robot or coordinator that predates the field) means
    /// unknown, never "not stopped". It says nothing about measured motion.
    #[serde(default)]
    pub stop_latched: Option<bool>,
    /// `None` when the robot is not set up to report it, here and below.
    #[serde(default)]
    pub battery: Option<Battery>,
    #[serde(default)]
    pub diagnostics: Option<Diagnostics>,
    #[serde(default)]
    pub joints: Option<Joints>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn device_info_json_round_trips() {
        let info = DeviceInfo {
            cpu_percent: 12.5,
            mem_used_mb: 2048,
            mem_total_mb: 8192,
            temps: vec![TempReading {
                label: "cpu".into(),
                celsius: 47.0,
            }],
            uptime_s: 3600,
            stop_latched: Some(true),
            battery: Some(Battery {
                age_ms: Some(120),
                charge_percent: Some(81.5),
                voltage: None,
                charging: Some(false),
            }),
            diagnostics: Some(Diagnostics {
                age_ms: Some(5),
                worst: Some(DiagnosticLevel::Stale),
                not_ok: vec![DiagnosticFault {
                    level: DiagnosticLevel::Stale,
                    name: "arm".into(),
                }],
                not_ok_total: 1,
            }),
            joints: Some(Joints {
                age_ms: Some(5),
                positions: vec![JointPosition {
                    name: "elbow".into(),
                    position: Some(-1.5),
                }],
                total: 1,
            }),
        };
        let json = serde_json::to_string(&info).unwrap();
        let back: DeviceInfo = serde_json::from_str(&json).unwrap();
        assert_eq!(info, back);
    }

    /// `DeviceInfo` as it was before `stop_latched`.
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct OldDeviceInfo {
        cpu_percent: f32,
        mem_used_mb: u64,
        mem_total_mb: u64,
        temps: Vec<TempReading>,
        uptime_s: u64,
    }

    fn old() -> OldDeviceInfo {
        OldDeviceInfo {
            cpu_percent: 1.0,
            mem_used_mb: 2,
            mem_total_mb: 3,
            temps: vec![],
            uptime_s: 4,
        }
    }

    #[test]
    fn older_client_decodes_telemetry_with_newer_fields() {
        for stop_latched in [None, Some(false), Some(true)] {
            let bytes = crate::codec::encode(&DeviceInfo {
                cpu_percent: 1.0,
                mem_used_mb: 2,
                mem_total_mb: 3,
                temps: vec![],
                uptime_s: 4,
                stop_latched,
                battery: Some(Battery::default()),
                diagnostics: Some(Diagnostics::default()),
                joints: Some(Joints::default()),
            })
            .unwrap();
            assert_eq!(
                crate::codec::decode::<OldDeviceInfo>(&bytes).unwrap(),
                old()
            );
        }
    }

    #[test]
    fn telemetry_from_an_older_robot_leaves_newer_fields_unset() {
        let bytes = crate::codec::encode(&old()).unwrap();
        let info: DeviceInfo = crate::codec::decode(&bytes).unwrap();
        assert_eq!(info.stop_latched, None);
        assert_eq!(info.battery, None);
        assert_eq!(info.diagnostics, None);
        assert_eq!(info.joints, None);
    }
}
