use serde::{Deserialize, Serialize};

/// A single temperature sensor reading.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TempReading {
    pub label: String,
    pub celsius: f32,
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
    fn older_client_decodes_telemetry_with_the_stop_latch() {
        for stop_latched in [None, Some(false), Some(true)] {
            let bytes = crate::codec::encode(&DeviceInfo {
                cpu_percent: 1.0,
                mem_used_mb: 2,
                mem_total_mb: 3,
                temps: vec![],
                uptime_s: 4,
                stop_latched,
            })
            .unwrap();
            assert_eq!(
                crate::codec::decode::<OldDeviceInfo>(&bytes).unwrap(),
                old()
            );
        }
    }

    #[test]
    fn telemetry_from_an_older_robot_leaves_the_stop_latch_unknown() {
        let bytes = crate::codec::encode(&old()).unwrap();
        let info: DeviceInfo = crate::codec::decode(&bytes).unwrap();
        assert_eq!(info.stop_latched, None);
    }
}
