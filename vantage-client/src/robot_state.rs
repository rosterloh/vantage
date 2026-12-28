//! The robot's own state as lines of text, for the window and the headless log.

use vantage_protocol::telemetry::{Battery, DeviceInfo};

/// Values older than this are out of date. Batteries change slowly and some
/// drivers report them only every 10 s or so.
const BATTERY_STALE_MS: u64 = 30_000;

#[derive(Debug, PartialEq)]
pub struct Line {
    pub text: String,
    pub stale: bool,
}

/// What to show for the topics the robot is set up to report.
pub fn lines(info: &DeviceInfo) -> Vec<Line> {
    let mut out = vec![];
    if let Some(b) = &info.battery {
        out.push(headline(
            "Battery",
            &battery_text(b),
            b.age_ms,
            BATTERY_STALE_MS,
        ));
    }
    out
}

fn headline(what: &str, value: &str, age_ms: Option<u64>, stale_ms: u64) -> Line {
    Line {
        text: match age_ms {
            Some(age) => format!("{what}: {value} ({} s ago)", age / 1000),
            None => format!("{what}: nothing received yet"),
        },
        stale: age_ms.is_none_or(|age| age > stale_ms),
    }
}

fn battery_text(b: &Battery) -> String {
    let charge = b.charge_percent.map(|p| format!("{p:.0}%"));
    let voltage = b.voltage.map(|v| format!("{v:.1} V"));
    let charging = b.charging.map(|c| match c {
        true => "charging",
        false => "not charging",
    });
    [
        charge.unwrap_or("charge unknown".into()),
        voltage.unwrap_or("voltage unknown".into()),
        charging.unwrap_or("charging unknown").into(),
    ]
    .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info() -> DeviceInfo {
        DeviceInfo {
            cpu_percent: 1.0,
            mem_used_mb: 2,
            mem_total_mb: 3,
            temps: vec![],
            uptime_s: 4,
            stop_latched: None,
            battery: None,
        }
    }

    fn line(text: &str, stale: bool) -> Line {
        Line {
            text: text.into(),
            stale,
        }
    }

    #[test]
    fn unset_topics_are_not_shown() {
        assert_eq!(lines(&info()), []);
    }

    #[test]
    fn battery_goes_stale_and_says_what_is_unknown() {
        let mut info = info();
        for (age_ms, text, stale) in [
            (
                Some(1_900),
                "Battery: 82%, 24.1 V, charging (1 s ago)",
                false,
            ),
            (
                Some(30_000),
                "Battery: 82%, 24.1 V, charging (30 s ago)",
                false,
            ),
            (
                Some(30_001),
                "Battery: 82%, 24.1 V, charging (30 s ago)",
                true,
            ),
            (None, "Battery: nothing received yet", true),
        ] {
            info.battery = Some(Battery {
                age_ms,
                charge_percent: Some(81.6),
                voltage: Some(24.1),
                charging: Some(true),
            });
            assert_eq!(lines(&info), [line(text, stale)]);
        }
        info.battery = Some(Battery {
            age_ms: Some(0),
            ..Default::default()
        });
        let unknown = "Battery: charge unknown, voltage unknown, charging unknown (0 s ago)";
        assert_eq!(lines(&info), [line(unknown, false)]);
    }
}
