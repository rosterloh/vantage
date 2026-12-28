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

/// A name from a message, fit to send and show: one line, no control characters,
/// and cut to [`MAX_NAME_CHARS`].
fn name(raw: &[c_char]) -> String {
    // A character takes at most 4 bytes; look at just enough to see one too many.
    let bytes: Vec<u8> = raw
        .iter()
        .take((MAX_NAME_CHARS + 1) * 4)
        .map(|&c| c as u8)
        .collect();
    let mut name: String = String::from_utf8_lossy(&bytes)
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(MAX_NAME_CHARS + 1)
        .collect();
    if let Some((cut, _)) = name.char_indices().nth(MAX_NAME_CHARS) {
        name.truncate(cut);
        name.pop();
        name.push('…');
    }
    name
}

/// Summarise the `(level, name)` of each status in a `diagnostic_msgs/DiagnosticArray`.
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
                name: name(raw),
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
