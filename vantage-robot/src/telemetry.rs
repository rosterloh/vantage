use std::sync::Arc;

use sysinfo::{Components, System};
use vantage_protocol::telemetry::{DeviceInfo, TempReading};

/// Adds the robot's own state (battery and so on) to a sample. The ROS bridge
/// provides it.
pub type RobotState = Arc<dyn Fn(&mut DeviceInfo) + Send + Sync>;

pub struct Sampler {
    pub robot_state: Option<RobotState>,
    sys: System,
    components: Components,
}

impl Sampler {
    pub fn new() -> Result<Self, sysinfo::Error> {
        let mut sys = System::new()?;
        // Baseline so the first sample's CPU usage is a delta, not 0% or a since-boot average.
        sys.refresh_cpu_usage();
        Ok(Self {
            robot_state: None,
            sys,
            components: Components::new_with_refreshed_list()?,
        })
    }

    /// `stop_latched` is the software stop's state, sent along with every sample.
    pub fn sample(&mut self, stop_latched: bool) -> DeviceInfo {
        self.sys.refresh_cpu_usage();
        self.sys.refresh_memory();
        self.components.refresh(false);

        let cpu_percent = self.sys.global_cpu_usage();
        let temps = self
            .components
            .iter()
            .filter_map(|c| {
                let celsius = c.temperature()?;
                Some(TempReading {
                    label: c.label().to_string(),
                    celsius,
                })
            })
            .collect();

        let mut info = DeviceInfo {
            cpu_percent,
            mem_used_mb: self.sys.used_memory() / (1024 * 1024),
            mem_total_mb: self.sys.total_memory() / (1024 * 1024),
            temps,
            // 0 when unreadable, as sysinfo 0.39 reported it.
            uptime_s: System::uptime().unwrap_or(0),
            stop_latched: Some(stop_latched),
            battery: None,
            diagnostics: None,
            joints: None,
        };
        if let Some(add) = &self.robot_state {
            add(&mut info);
        }
        info
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sample_reports_nonzero_total_memory() {
        let mut s = Sampler::new().unwrap();
        let info = s.sample(true);
        assert!(info.mem_total_mb > 0, "total memory should be discoverable");
        assert_eq!(info.stop_latched, Some(true));
        assert_eq!(s.sample(false).stop_latched, Some(false));
    }

    #[test]
    fn first_sample_after_new_is_a_real_reading() {
        let mut s = Sampler::new().unwrap();
        assert!(!s.sys.cpus().is_empty(), "new() should take a CPU baseline");
        // Keep one core busy past the minimum interval so the delta is non-zero.
        let start = std::time::Instant::now();
        while start.elapsed() <= sysinfo::MINIMUM_CPU_UPDATE_INTERVAL {
            std::hint::black_box(0u64);
        }
        let cpu = s.sample(true).cpu_percent;
        assert!(cpu > 0.0 && cpu <= 100.0, "cpu_percent = {cpu}");
    }
}
