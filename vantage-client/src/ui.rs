use std::sync::Arc;

use slint::{
    ComponentHandle, Image, ModelRc, Rgba8Pixel, SharedPixelBuffer, SharedString, StyledText, Weak,
};
use tokio::sync::mpsc;
use vantage_protocol::telemetry::DeviceInfo;
use vantage_protocol::{Command, ControlMsg, Teleop};
use vantage_signalling::peer::VideoFrame;

use crate::input::{Input, NOT_CONNECTED, STOP_LOST};
use crate::robot_state;
use crate::session::{UiSink, stop_text};

slint::include_modules!();

/// Map a pressed WASD key to a normalized teleop command, or space to a stop
/// command, with its on-screen label; other keys ⇒ None.
fn key_to_move(text: &str) -> Option<(ControlMsg, &'static str)> {
    let (linear, angular, label) = match text {
        " " => return Some((Command::Stop.into(), "■ stop requested")),
        "r" | "R" => return Some((Command::Resume.into(), "▶ resume requested")),
        "w" | "W" => (1.0, 0.0, "▲ forward"),
        "s" | "S" => (-1.0, 0.0, "▼ reverse"),
        "a" | "A" => (0.0, -1.0, "◀ left"),
        "d" | "D" => (0.0, 1.0, "▶ right"),
        _ => return None,
    };
    Some((Teleop::Move { linear, angular }.into(), label))
}

/// Which keys are down, as far as sending is concerned.
#[derive(Default)]
struct Keys {
    /// The move of the last movement key pressed, until any key is released.
    held: Option<Teleop>,
    /// Key auto-repeat must not queue a command per repeat on the reliable channel.
    command_held: bool,
}

impl Keys {
    /// What to send for a key press, with its on-screen label.
    fn press(&mut self, text: &str) -> Option<(ControlMsg, &'static str)> {
        let (msg, label) = key_to_move(text)?;
        match msg {
            ControlMsg::Teleop(teleop) => self.held = Some(teleop),
            ControlMsg::Command(_) => {
                self.held = None;
                if std::mem::replace(&mut self.command_held, true) {
                    return None;
                }
            }
        }
        Some((msg, label))
    }

    /// Any key released, or the focus lost: stop.
    fn release(&mut self) -> Teleop {
        *self = Self::default();
        Teleop::Move {
            linear: 0.0,
            angular: 0.0,
        }
    }

    /// What the timer sends: the robot drops a move that is not repeated, and trips
    /// its watchdog on silence.
    fn beat(&self) -> Teleop {
        self.held.unwrap_or(Teleop::KeepAlive)
    }
}

/// Wire keyboard teleop input onto the control channel. A key press sends a
/// directional Move and release a neutral one; every 100 ms the held Move is
/// repeated, or a keepalive keeps the robot watchdog armed while idle.
pub fn wire_control_input(ui: &AppWindow, control_tx: mpsc::UnboundedSender<Input>) {
    let keys = std::rc::Rc::new(std::cell::RefCell::new(Keys::default()));
    {
        let tx = control_tx.clone();
        let weak = ui.as_weak();
        let keys = keys.clone();
        ui.on_key_pressed_text(move |text| {
            let pressed = keys.borrow_mut().press(&text);
            if let Some((msg, label)) = pressed {
                let sent = tx.send(Input::now(msg)).is_ok();
                if let Some(ui) = weak.upgrade() {
                    if sent {
                        ui.set_drive_text(label.into());
                    } else if msg == Command::Stop.into() {
                        ui.set_input_text(STOP_LOST.into());
                    } else {
                        ui.set_input_text(NOT_CONNECTED.into());
                    }
                }
            }
        });
    }
    {
        let tx = control_tx.clone();
        let weak = ui.as_weak();
        let keys = keys.clone();
        ui.on_key_released_text(move |_| {
            let neutral = keys.borrow_mut().release();
            let _ = tx.send(Input::now(neutral));
            if let Some(ui) = weak.upgrade() {
                ui.set_drive_text("idle".into());
            }
        });
    }
    // The timer lives on the UI thread for the app's lifetime.
    let timer = Box::leak(Box::new(slint::Timer::default()));
    timer.start(
        slint::TimerMode::Repeated,
        std::time::Duration::from_millis(100),
        move || {
            let _ = control_tx.send(Input::repeat(keys.borrow().beat()));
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
        let lines: Vec<StateLine> = robot_state::lines(info)
            .into_iter()
            .map(|l| StateLine {
                text: l.text.into(),
                stale: l.stale,
            })
            .collect();
        let _ = self.ui.upgrade_in_event_loop(move |ui| {
            let text =
                StyledText::from_markdown(&md).unwrap_or_else(|_| StyledText::from_plain_text(&md));
            ui.set_telemetry_text(text);
            ui.set_robot_state(ModelRc::from(lines.as_slice()));
            ui.set_telemetry_lost(false);
        });
    }
    fn telemetry_lost(&self) {
        let _ = self
            .ui
            .upgrade_in_event_loop(|ui| ui.set_telemetry_lost(true));
    }
    fn stop_state(&self, latched: Option<bool>) {
        let _ = self
            .ui
            .upgrade_in_event_loop(move |ui| ui.set_stop_text(stop_text(latched).into()));
    }
    fn status(&self, text: &str) {
        let text: SharedString = text.to_string().into();
        let _ = self
            .ui
            .upgrade_in_event_loop(move |ui| ui.set_status_text(text));
    }
    fn input_note(&self, note: &'static str) {
        let _ = self
            .ui
            .upgrade_in_event_loop(move |ui| ui.set_input_text(note.into()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wasd_maps_to_move_and_label() {
        let (msg, label) = key_to_move("w").unwrap();
        assert!(
            matches!(msg, ControlMsg::Teleop(Teleop::Move { linear, angular }) if linear == 1.0 && angular == 0.0)
        );
        assert_eq!(label, "▲ forward");
        assert_eq!(
            key_to_move(" ").unwrap().0,
            ControlMsg::Command(Command::Stop)
        );
        assert!(key_to_move("x").is_none());
    }

    #[test]
    fn a_held_move_repeats_until_released() {
        let mut keys = Keys::default();
        assert_eq!(keys.beat(), Teleop::KeepAlive);
        // Left is negative on the wire; the robot flips it for ROS.
        let left = Teleop::Move {
            linear: 0.0,
            angular: -1.0,
        };
        assert_eq!(keys.press("a").unwrap().0, left.into());
        assert_eq!((keys.beat(), keys.beat()), (left, left));
        let neutral = Teleop::Move {
            linear: 0.0,
            angular: 0.0,
        };
        assert_eq!(keys.release(), neutral);
        assert_eq!(keys.beat(), Teleop::KeepAlive);
    }

    #[test]
    fn a_command_ends_a_held_move_and_is_sent_once() {
        let mut keys = Keys::default();
        keys.press("w");
        assert!(keys.press(" ").is_some());
        assert!(keys.press(" ").is_none());
        assert_eq!(keys.beat(), Teleop::KeepAlive);
    }

    #[test]
    fn telemetry_markdown_parses() {
        assert!(StyledText::from_markdown("- **CPU** 1.0%\n- **Mem** 1/2 MB").is_ok());
    }
}
