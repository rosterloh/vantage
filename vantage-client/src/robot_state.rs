//! The robot's own state as lines of text, for the window and the headless log.

use vantage_protocol::telemetry::{Battery, DeviceInfo, DiagnosticLevel, Diagnostics};

/// Values older than this are out of date. Batteries change slowly and some
/// drivers report them only every 10 s or so.
const BATTERY_STALE_MS: u64 = 30_000;
/// Diagnostics come once a second by convention.
const DIAGNOSTICS_STALE_MS: u64 = 5_000;
/// Joint states come many times a second, so this is a few missed samples.
const JOINTS_STALE_MS: u64 = 3_000;

#[derive(Debug, PartialEq)]
pub struct Line {
    pub text: String,
    /// A topic's summary, not an entry listed under one.
    pub headline: bool,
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
    if let Some(d) = &info.diagnostics {
        let head = headline(
            "Diagnostics",
            &diagnostics_text(d),
            d.age_ms,
            DIAGNOSTICS_STALE_MS,
        );
        let faults = d
            .not_ok
            .iter()
            .map(|f| format!("{} {}", level_text(f.level), f.name));
        push_list(&mut out, head, faults, d.not_ok_total);
    }
    if let Some(j) = &info.joints {
        let count = j.total.to_string();
        let head = headline("Joints", &count, j.age_ms, JOINTS_STALE_MS);
        let positions = j.positions.iter().map(|joint| match joint.position {
            Some(p) => format!("{} {p:.3}", joint.name),
            None => format!("{} unknown", joint.name),
        });
        push_list(&mut out, head, positions, j.total);
    }
    out
}

/// A headline and the entries under it, saying how many of `total` are left out.
fn push_list(
    out: &mut Vec<Line>,
    head: Line,
    entries: impl ExactSizeIterator<Item = String>,
    total: u32,
) {
    let stale = head.stale;
    let left_out = total.saturating_sub(entries.len() as u32);
    out.push(head);
    out.extend(
        entries
            .chain((left_out > 0).then(|| format!("and {left_out} more")))
            .map(|entry| Line {
                text: format!("    {entry}"),
                headline: false,
                stale,
            }),
    );
}

fn headline(what: &str, value: &str, age_ms: Option<u64>, stale_ms: u64) -> Line {
    Line {
        text: match age_ms {
            Some(age) => format!("{what}: {value} ({} s ago)", age / 1000),
            None => format!("{what}: nothing received yet"),
        },
        headline: true,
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

fn diagnostics_text(d: &Diagnostics) -> String {
    match d.worst {
        None => "no components listed".into(),
        Some(DiagnosticLevel::Ok) => "all OK".into(),
        Some(worst) => format!("{}, {} not OK", level_text(worst), d.not_ok_total),
    }
}

fn level_text(level: DiagnosticLevel) -> &'static str {
    match level {
        DiagnosticLevel::Ok => "OK",
        DiagnosticLevel::Warn => "WARN",
        DiagnosticLevel::Stale => "STALE",
        DiagnosticLevel::Error => "ERROR",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vantage_protocol::telemetry::{DiagnosticFault, JointPosition, Joints};

    fn info() -> DeviceInfo {
        DeviceInfo {
            cpu_percent: 1.0,
            mem_used_mb: 2,
            mem_total_mb: 3,
            temps: vec![],
            uptime_s: 4,
            stop_latched: None,
            battery: None,
            diagnostics: None,
            joints: None,
        }
    }

    fn line(text: &str, stale: bool) -> Line {
        Line {
            text: text.into(),
            headline: !text.starts_with(' '),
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

    #[test]
    fn diagnostics_list_what_is_not_ok_and_go_stale_together() {
        let mut info = info();
        let mut diagnostics = Diagnostics {
            age_ms: Some(1_000),
            worst: Some(DiagnosticLevel::Error),
            not_ok: vec![DiagnosticFault {
                level: DiagnosticLevel::Error,
                name: "arm".into(),
            }],
            not_ok_total: 3,
        };
        for (age_ms, stale) in [(5_000, false), (5_001, true)] {
            diagnostics.age_ms = Some(age_ms);
            info.diagnostics = Some(diagnostics.clone());
            assert_eq!(
                lines(&info),
                [
                    line("Diagnostics: ERROR, 3 not OK (5 s ago)", stale),
                    line("    ERROR arm", stale),
                    line("    and 2 more", stale),
                ]
            );
        }
        for (worst, text) in [
            (None, "Diagnostics: no components listed (0 s ago)"),
            (Some(DiagnosticLevel::Ok), "Diagnostics: all OK (0 s ago)"),
        ] {
            info.diagnostics = Some(Diagnostics {
                age_ms: Some(0),
                worst,
                ..Default::default()
            });
            assert_eq!(lines(&info), [line(text, false)]);
        }
    }

    #[test]
    fn joints_show_positions_by_name() {
        let mut info = info();
        let joint = |name: &str, position| JointPosition {
            name: name.into(),
            position,
        };
        for (age_ms, stale) in [(3_000, false), (3_001, true)] {
            info.joints = Some(Joints {
                age_ms: Some(age_ms),
                positions: vec![joint("elbow", Some(-1.5)), joint("wrist", None)],
                total: 40,
            });
            assert_eq!(
                lines(&info),
                [
                    line("Joints: 40 (3 s ago)", stale),
                    line("    elbow -1.500", stale),
                    line("    wrist unknown", stale),
                    line("    and 38 more", stale),
                ]
            );
        }
    }
}
