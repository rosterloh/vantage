//! Pure, ROS-free conversion between vantage's types and plain message fields:
//! pre-encode tee frames out, robot state in. `ros/` maps these onto the message
//! types; this module never references `rclrs`/`sensor_msgs`, so it compiles and tests in the
//! default (ROS-free) lane.

use vantage_protocol::telemetry::Battery;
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

#[cfg(test)]
mod tests {
    use super::*;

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
