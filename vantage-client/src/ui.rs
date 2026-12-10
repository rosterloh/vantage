use std::sync::Arc;

use slint::{
    ComponentHandle, Image, Rgba8Pixel, SharedPixelBuffer, SharedString, StyledText, Weak,
};
use tokio::sync::mpsc;
use vantage_protocol::telemetry::DeviceInfo;
use vantage_protocol::{CommandKind, ControlMsg, OperatorMsg};
use vantage_signalling::peer::VideoFrame;

use crate::session::UiSink;

slint::include_modules!();

/// Map a pressed WASD key to a normalized teleop command and its on-screen
/// label; other keys ⇒ None.
fn key_to_move(text: &str) -> Option<(ControlMsg, &'static str)> {
    let (linear, angular, label) = match text {
        "w" | "W" => (1.0, 0.0, "▲ forward"),
        "s" | "S" => (-1.0, 0.0, "▼ reverse"),
        "a" | "A" => (0.0, -1.0, "◀ left"),
        "d" | "D" => (0.0, 1.0, "▶ right"),
        _ => return None,
    };
    Some((ControlMsg::Move { linear, angular }, label))
}

/// Wire keyboard teleop input and a 100 ms keepalive onto the control channel.
/// A key press sends a directional Move; release sends a neutral Move; Space sends
/// a reliable Stop command; the keepalive beat keeps the robot watchdog armed
/// during an idle hold.
pub fn wire_control_input(ui: &AppWindow, control_tx: mpsc::UnboundedSender<OperatorMsg>) {
    {
        let tx = control_tx.clone();
        let weak = ui.as_weak();
        ui.on_key_pressed_text(move |text| {
            if text == " " {
                let _ = tx.send(OperatorMsg::Command(CommandKind::Stop));
                if let Some(ui) = weak.upgrade() {
                    ui.set_drive_text("■ stop".into());
                }
            } else if let Some((msg, label)) = key_to_move(&text) {
                let _ = tx.send(OperatorMsg::Teleop(msg));
                if let Some(ui) = weak.upgrade() {
                    ui.set_drive_text(label.into());
                }
            }
        });
    }
    {
        let tx = control_tx.clone();
        let weak = ui.as_weak();
        ui.on_key_released_text(move |_| {
            let _ = tx.send(OperatorMsg::Teleop(ControlMsg::Move {
                linear: 0.0,
                angular: 0.0,
            }));
            if let Some(ui) = weak.upgrade() {
                ui.set_drive_text("idle".into());
            }
        });
    }
    // Keepalive so an idle hold does not trip the watchdog. The timer lives on the
    // UI thread for the app's lifetime.
    let timer = Box::leak(Box::new(slint::Timer::default()));
    timer.start(
        slint::TimerMode::Repeated,
        std::time::Duration::from_millis(100),
        move || {
            let _ = control_tx.send(OperatorMsg::Teleop(ControlMsg::KeepAlive));
        },
    );
}

/// Bridges session callbacks (any thread) onto the Slint event loop.
pub struct SlintSink {
    ui: Weak<AppWindow>,
}

impl SlintSink {
    pub fn new(ui: Weak<AppWindow>) -> Arc<Self> {
        Arc::new(Self { ui })
    }
}

impl UiSink for SlintSink {
    fn frame(&self, frame: VideoFrame) {
        // SharedPixelBuffer is Send; Image is not, so build it inside the event loop.
        let buf = SharedPixelBuffer::<Rgba8Pixel>::clone_from_slice(
            &frame.rgba,
            frame.width,
            frame.height,
        );
        let _ = self
            .ui
            .upgrade_in_event_loop(move |ui| ui.set_video_frame(Image::from_rgba8(buf)));
    }
    fn telemetry(&self, info: &DeviceInfo) {
        let md = format!(
            "- **CPU** {:.1}%\n- **Mem** {}/{} MB\n- **Temps** {}\n- **Uptime** {}s",
            info.cpu_percent,
            info.mem_used_mb,
            info.mem_total_mb,
            info.temps.len(),
            info.uptime_s
        );
        let _ = self.ui.upgrade_in_event_loop(move |ui| {
            let text =
                StyledText::from_markdown(&md).unwrap_or_else(|_| StyledText::from_plain_text(&md));
            ui.set_telemetry_text(text);
        });
    }
    fn status(&self, text: &str) {
        let text: SharedString = text.to_string().into();
        let _ = self
            .ui
            .upgrade_in_event_loop(move |ui| ui.set_status_text(text));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wasd_maps_to_move_and_label() {
        let (msg, label) = key_to_move("w").unwrap();
        assert!(
            matches!(msg, ControlMsg::Move { linear, angular } if linear == 1.0 && angular == 0.0)
        );
        assert_eq!(label, "▲ forward");
        assert!(key_to_move("x").is_none());
    }

    #[test]
    fn telemetry_markdown_parses() {
        assert!(StyledText::from_markdown("- **CPU** 1.0%\n- **Mem** 1/2 MB").is_ok());
    }
}
