//! Pure, ROS-free conversion between vantage's types and plain message fields:
//! pre-encode tee frames out, robot state in. `ros/` maps these onto the message
//! types; this module never references `rclrs`/`sensor_msgs`, so it compiles and tests in the
//! default (ROS-free) lane.

use std::ffi::c_char;

use vantage_protocol::telemetry::{
    Battery, DiagnosticFault, DiagnosticLevel, Diagnostics, JointPosition, Joints,
};
use vantage_signalling::peer::RawFrame;
use vantage_signalling::robot_media::PixelFormat;

/// Plain description of a `sensor_msgs/Image` body.
pub struct ImageParts {
    pub height: u32,
    pub width: u32,
    pub encoding: String, // "rgb8"
    pub is_bigendian: u8, // 0
    pub step: u32,        // width * 3
    pub data: Vec<u8>,    // moved from RawFrame.data
}

/// Minimal `sensor_msgs/CameraInfo` body. No real calibration in 4b — the
/// streamer owns the device; width/height + header must match the image.
pub struct CameraInfoParts {
    pub height: u32,
    pub width: u32,
    pub distortion_model: String, // "plumb_bob"
}

/// Convert a raw tee frame into Image body parts. Moves the pixel buffer (no copy).
/// `rgb8` is 3 bytes/pixel, tightly packed, so `step = width * 3`.
pub fn image_parts(frame: RawFrame) -> ImageParts {
    ImageParts {
        height: frame.height,
        width: frame.width,
        is_bigendian: 0,
        step: frame.width * 3,
        encoding: frame.encoding,
        data: frame.data,
    }
}

/// Derive a placeholder `CameraInfo` body from a frame. Borrows (does not consume)
/// so the same frame can be handed to `image_parts` afterwards.
pub fn camera_info_parts(frame: &RawFrame) -> CameraInfoParts {
    CameraInfoParts {
        height: frame.height,
        width: frame.width,
        distortion_model: "plumb_bob".to_string(),
    }
}

/// The pipeline layout for a `sensor_msgs/Image` encoding, or `None` for one it
/// can't take (16-bit, Bayer, float).
pub fn pixel_format(encoding: &str) -> Option<PixelFormat> {
    Some(match encoding {
        "rgb8" => PixelFormat::Rgb,
        "bgr8" => PixelFormat::Bgr,
        "rgba8" => PixelFormat::Rgba,
        "bgra8" => PixelFormat::Bgra,
        "mono8" => PixelFormat::Gray8,
        // image_encodings.hpp: "yuv422" is UYVY, "yuv422_yuy2" is YUYV.
        "uyvy" | "yuv422" => PixelFormat::Uyvy,
        "yuyv" | "yuv422_yuy2" => PixelFormat::Yuy2,
        _ => return None,
    })
}

/// Summarise a `sensor_msgs/BatteryState`. JSON has no NaN, which the message uses
/// for "not measured". A percentage outside 0 to 1 is dropped too: some drivers
/// send 0 to 100, and guessing could show an empty battery as full.
pub fn battery(age_ms: u64, percentage: f32, voltage: f32, status: u8) -> Battery {
    Battery {
        age_ms: Some(age_ms),
        charge_percent: (0.0..=1.0)
            .contains(&percentage)
            .then_some(percentage * 100.0),
        voltage: voltage.is_finite().then_some(voltage),
        // POWER_SUPPLY_STATUS_*: 1 is charging, 2 to 4 are discharging, not
        // charging and full, anything else is unknown.
        charging: match status {
            1 => Some(true),
            2..=4 => Some(false),
            _ => None,
        },
    }
}

/// Limits on what another node's message adds to telemetry.
const MAX_NAME_CHARS: usize = 64;
const MAX_FAULTS: usize = 16;
const MAX_JOINTS: usize = 32;

/// A character takes at most 4 bytes, so this is enough to see one too many.
const MAX_NAME_BYTES: usize = (MAX_NAME_CHARS + 1) * 4;

/// Text from a message on one line, without control characters.
fn one_line(raw: &[c_char]) -> String {
    let bytes: Vec<u8> = raw.iter().map(|&c| c as u8).collect();
    String::from_utf8_lossy(&bytes)
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

/// A name from a message, fit to send and show: one line, and cut to
/// [`MAX_NAME_CHARS`].
fn name(raw: &[c_char]) -> String {
    let mut name = one_line(&raw[..raw.len().min(MAX_NAME_BYTES)]);
    if let Some((cut, _)) = name.char_indices().nth(MAX_NAME_CHARS) {
        name.truncate(cut);
        name.pop();
        name.push('…');
    }
    name
}

const SLASH: c_char = b'/' as c_char;

/// As [`name`], but a path such as `/Arm/motor` loses its start, not the component
/// at its end.
fn diagnostic_name(raw: &[c_char]) -> String {
    if raw.first() != Some(&SLASH) {
        return name(raw);
    }
    // Starting inside a character garbles only the first few, which are cut below:
    // the rest of this many bytes is still at least MAX_NAME_CHARS characters.
    let path = one_line(&raw[raw.len().saturating_sub(MAX_NAME_BYTES)..]);
    let chars = path.chars().count();
    if chars <= MAX_NAME_CHARS {
        return path;
    }
    let end = path.chars().skip(chars - (MAX_NAME_CHARS - 1));
    std::iter::once('…').chain(end).collect()
}

/// For each entry, whether one below it (its name plus `/`) is at least as severe.
/// `/diagnostics_agg` has an entry for every group too, which repeats the worst
/// level in it.
fn repeats_a_descendant(entries: &[(DiagnosticLevel, &[c_char])]) -> Vec<bool> {
    // With `/` sorted before any other byte, an entry's descendants come right after
    // it, so the next name that is severe enough is one of them if any is.
    let key = |i: usize| entries[i].1.iter().map(|&c| (c != SLASH).then_some(c));
    let mut order: Vec<usize> = (0..entries.len()).collect();
    order.sort_unstable_by(|&a, &b| key(a).cmp(key(b)));

    let mut repeats = vec![false; entries.len()];
    // By level: the nearest following name at least that severe.
    let mut next: [Option<&[c_char]>; DiagnosticLevel::Error as usize + 1] = Default::default();
    // Entries with the same name are not below each other.
    for same_name in order.chunk_by(|&a, &b| entries[a].1 == entries[b].1).rev() {
        for &i in same_name {
            let (level, name) = entries[i];
            repeats[i] = next[level as usize]
                .and_then(|n| n.strip_prefix(name))
                .is_some_and(|rest| rest.first() == Some(&SLASH));
        }
        for &i in same_name {
            let (level, name) = entries[i];
            next[..=level as usize].fill(Some(name));
        }
    }
    repeats
}

/// Summarise the `(level, name)` of each status in a `diagnostic_msgs/DiagnosticArray`.
/// `worst` covers every entry; the faults leave out groups that only repeat one.
pub fn diagnostics<'a>(
    age_ms: u64,
    statuses: impl Iterator<Item = (u8, &'a [c_char])>,
) -> Diagnostics {
    let mut worst = None;
    let mut not_ok = vec![];
    for (level, raw) in statuses {
        let level = match level {
            0 => DiagnosticLevel::Ok,
            1 => DiagnosticLevel::Warn,
            3 => DiagnosticLevel::Stale,
            // 2, or a level that doesn't exist, which is a fault too.
            _ => DiagnosticLevel::Error,
        };
        worst = worst.max(Some(level));
        if level != DiagnosticLevel::Ok {
            not_ok.push((level, raw));
        }
    }
    let mut repeats = repeats_a_descendant(&not_ok).into_iter();
    not_ok.retain(|_| repeats.next() == Some(false));
    let not_ok_total = not_ok.len() as u32;
    not_ok.sort_by_key(|&(level, _)| std::cmp::Reverse(level));
    Diagnostics {
        age_ms: Some(age_ms),
        worst,
        not_ok: not_ok
            .into_iter()
            .take(MAX_FAULTS)
            .map(|(level, raw)| DiagnosticFault {
                level,
                name: diagnostic_name(raw),
            })
            .collect(),
        not_ok_total,
    }
}

/// Summarise the names and positions of a `sensor_msgs/JointState`, whose position
/// array may be empty.
pub fn joints<'a>(
    age_ms: u64,
    names: impl ExactSizeIterator<Item = &'a [c_char]>,
    positions: &[f64],
) -> Joints {
    Joints {
        age_ms: Some(age_ms),
        total: names.len() as u32,
        positions: names
            .take(MAX_JOINTS)
            .enumerate()
            .map(|(i, raw)| JointPosition {
                name: name(raw),
                // Checked as f32, which a huge f64 overflows.
                position: positions
                    .get(i)
                    .map(|&p| p as f32)
                    .filter(|p| p.is_finite()),
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(name: &str) -> Vec<c_char> {
        name.bytes().map(|b| b as c_char).collect()
    }

    #[test]
    fn names_are_cut_and_kept_on_one_line() {
        assert_eq!(name(&raw("left\nwheel\u{1b}[31m")), "left wheel [31m");
        assert_eq!(name(&[-1i8 as c_char, b'a' as c_char]), "\u{fffd}a");
        for c in ["x", "é", "🤖"] {
            assert_eq!(name(&raw(&c.repeat(64))), c.repeat(64));
            assert_eq!(name(&raw(&c.repeat(100_000))), c.repeat(63) + "…");
        }
    }

    #[test]
    fn diagnostics_report_the_worst_level_and_what_is_not_ok() {
        let summary = |levels: &[(u8, &str)]| {
            let names: Vec<_> = levels.iter().map(|(l, n)| (*l, raw(n))).collect();
            diagnostics(7, names.iter().map(|(l, n)| (*l, n.as_slice())))
        };
        let fault = |level, name: &str| DiagnosticFault {
            level,
            name: name.into(),
        };
        assert_eq!(summary(&[]).worst, None);
        assert_eq!(summary(&[(0, "a")]).worst, Some(DiagnosticLevel::Ok));
        assert_eq!(
            summary(&[
                (1, "warn"),
                (0, "ok"),
                (3, "stale"),
                (2, "error"),
                (9, "odd")
            ]),
            Diagnostics {
                age_ms: Some(7),
                worst: Some(DiagnosticLevel::Error),
                not_ok: vec![
                    fault(DiagnosticLevel::Error, "error"),
                    fault(DiagnosticLevel::Error, "odd"),
                    fault(DiagnosticLevel::Stale, "stale"),
                    fault(DiagnosticLevel::Warn, "warn"),
                ],
                not_ok_total: 4,
            }
        );

        // The list is cut, but the count and the worst entry are not lost.
        let mut many = vec![(1, "warn"); 1000];
        many.push((2, "last"));
        let many = summary(&many);
        assert_eq!((many.not_ok.len(), many.not_ok_total), (16, 1001));
        assert_eq!(many.not_ok[0], fault(DiagnosticLevel::Error, "last"));
    }

    #[test]
    fn a_group_that_repeats_a_component_is_not_counted() {
        use DiagnosticLevel::{Error, Stale, Warn};
        let check = |entries: &[(u8, &str)], worst, not_ok: &[(DiagnosticLevel, &str)]| {
            let names: Vec<_> = entries.iter().map(|(l, n)| (*l, raw(n))).collect();
            let summary = diagnostics(7, names.iter().map(|(l, n)| (*l, n.as_slice())));
            let listed: Vec<_> = summary
                .not_ok
                .iter()
                .map(|f| (f.level, f.name.as_str()))
                .collect();
            assert_eq!(listed, not_ok, "{entries:?}");
            assert_eq!(summary.not_ok_total as usize, not_ok.len(), "{entries:?}");
            assert_eq!(summary.worst, Some(worst), "{entries:?}");
        };
        // One faulty component, in either order.
        let agg = [(1, "/Arm"), (1, "/Arm/motor"), (0, "/Arm/gripper")];
        check(&agg, Warn, &[(Warn, "/Arm/motor")]);
        check(&[agg[1], agg[0]], Warn, &[(Warn, "/Arm/motor")]);
        // Nested groups; the severe component is not next to its group.
        check(
            &[
                (2, "/Robot"),
                (2, "/Robot/Arm"),
                (1, "/Robot/Arm/a"),
                (2, "/Robot/Arm/b"),
                (1, "/Robot/Base"),
                (1, "/Robot/Base/wheel"),
            ],
            Error,
            &[
                (Error, "/Robot/Arm/b"),
                (Warn, "/Robot/Arm/a"),
                (Warn, "/Robot/Base/wheel"),
            ],
        );
        // More severe than anything below it: the group is the reason, once.
        check(
            &[(2, "/Robot"), (2, "/Robot/Arm"), (3, "/Robot/Arm/motor")],
            Error,
            &[(Error, "/Robot/Arm"), (Stale, "/Robot/Arm/motor")],
        );
        // Whole segments only, also with a byte that sorts before `/` in between.
        check(
            &[(1, "/Arm"), (1, "/Arm2")],
            Warn,
            &[(Warn, "/Arm"), (Warn, "/Arm2")],
        );
        check(
            &[(1, "/Arm"), (1, "/Arm-2"), (1, "/Arm 3"), (1, "/Arm/motor")],
            Warn,
            &[(Warn, "/Arm-2"), (Warn, "/Arm 3"), (Warn, "/Arm/motor")],
        );
        // The same name twice is two entries, unless both repeat a component.
        check(&[(1, "/a"), (1, "/a")], Warn, &[(Warn, "/a"), (Warn, "/a")]);
        check(
            &[(1, "/a"), (1, "/a"), (1, "/a/b")],
            Warn,
            &[(Warn, "/a/b")],
        );
    }

    #[test]
    fn a_long_diagnostics_path_keeps_its_end() {
        assert_eq!(diagnostic_name(&raw("/Arm/left\nmotor")), "/Arm/left motor");
        // Every way the byte limit can fall inside a character.
        for c in ["x", "é", "€", "🤖"] {
            for pad in ["", "x", "xx", "xxx"] {
                let path = format!("/{}/motor{pad}", c.repeat(100_000));
                let end = format!("/motor{pad}");
                let expected = format!("…{}{end}", c.repeat(63 - end.len()));
                assert_eq!(diagnostic_name(&raw(&path)), expected);
            }
        }
        let fits = format!("/{}", "🤖".repeat(63));
        assert_eq!(diagnostic_name(&raw(&fits)), fits);
        // Not a path: cut at the end, like any other name.
        let flat = "x".repeat(100);
        assert_eq!(diagnostic_name(&raw(&flat)), name(&raw(&flat)));
    }

    #[test]
    fn joints_without_a_usable_position_are_still_listed() {
        let names = ["a", "b", "c", "d"].map(raw);
        let summary = joints(7, names.iter().map(Vec::as_slice), &[1.5, f64::NAN, 1e300]);
        let positions: Vec<_> = summary.positions.iter().map(|j| j.position).collect();
        assert_eq!(positions, [Some(1.5), None, None, None]);
        assert_eq!(
            (summary.positions[3].name.as_str(), summary.total),
            ("d", 4)
        );
    }

    /// Lane telemetry shares the coordinator's 64 KiB message limit with signalling.
    #[test]
    fn the_largest_robot_state_is_small() {
        // Four bytes a character; `"` and `\` double in JSON but take only two.
        let long = raw(&"🤖".repeat(1000));
        let faults = diagnostics(u64::MAX, (0..10_000).map(|_| (3, long.as_slice())));
        let joints = joints(
            u64::MAX,
            (0..10_000).map(|_| long.as_slice()),
            &[f64::from(f32::MIN_POSITIVE); 10_000],
        );
        assert_eq!((joints.positions.len(), joints.total), (32, 10_000));
        let bytes = vantage_protocol::codec::encode(&faults).unwrap().len()
            + vantage_protocol::codec::encode(&joints).unwrap().len();
        assert!(bytes < 20_000, "{bytes}");
    }

    #[test]
    fn unmeasured_battery_values_are_missing_and_survive_json() {
        use vantage_protocol::codec;
        let nan = battery(7, f32::NAN, f32::NAN, 0);
        let unknown = Battery {
            age_ms: Some(7),
            ..Default::default()
        };
        assert_eq!(nan, unknown);
        let bytes = codec::encode(&nan).unwrap();
        assert_eq!(codec::decode::<Battery>(&bytes).unwrap(), unknown);

        assert_eq!(battery(7, 85.0, f32::INFINITY, 9), unknown);
        assert_eq!(
            battery(7, 0.5, 24.0, 1),
            Battery {
                age_ms: Some(7),
                charge_percent: Some(50.0),
                voltage: Some(24.0),
                charging: Some(true),
            }
        );
        assert_eq!(battery(7, 1.0, 24.0, 4).charging, Some(false));
    }

    #[test]
    fn pixel_format_maps_ros_encodings() {
        assert_eq!(pixel_format("rgb8"), Some(PixelFormat::Rgb));
        assert_eq!(pixel_format("yuv422"), Some(PixelFormat::Uyvy));
        assert_eq!(pixel_format("yuv422_yuy2"), Some(PixelFormat::Yuy2));
        assert_eq!(pixel_format("16UC1"), None, "depth is not video");
    }
    use vantage_signalling::peer::RawFrame;

    fn frame(w: u32, h: u32) -> RawFrame {
        RawFrame {
            width: w,
            height: h,
            encoding: "rgb8".to_string(),
            data: vec![0u8; (w * h * 3) as usize],
            stamp: std::time::SystemTime::UNIX_EPOCH,
        }
    }

    #[test]
    fn image_parts_sets_step_and_preserves_encoding_and_data() {
        let parts = image_parts(frame(4, 2));
        assert_eq!(parts.width, 4);
        assert_eq!(parts.height, 2);
        assert_eq!(parts.step, 12); // width * 3
        assert_eq!(parts.encoding, "rgb8");
        assert_eq!(parts.is_bigendian, 0);
        assert_eq!(parts.data.len(), 4 * 2 * 3);
    }

    #[test]
    fn camera_info_matches_image_dimensions() {
        let info = camera_info_parts(&frame(640, 480));
        assert_eq!(info.width, 640);
        assert_eq!(info.height, 480);
        assert_eq!(info.distortion_model, "plumb_bob");
    }
}
