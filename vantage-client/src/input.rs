//! Decides which operator input may reach the robot. Input is acted on only if it
//! was made after the command channel opened; an earlier `Stop` is the exception
//! and is sent once the channel opens.

use std::sync::Arc;
use std::time::Instant;

use tokio::sync::mpsc;
use vantage_protocol::{Command, ControlMsg, Teleop};

use crate::session::UiSink;

// What to tell the operator. These describe what was sent, never what the robot did.
pub const NOT_CONNECTED: &str = "NOT sent: no connection to the robot";
pub const STOP_LOST: &str = "Stop NOT sent: no connection to the robot";
const TOO_EARLY: &str = "NOT sent: pressed before the command channel opened";
const STOP_WAITING: &str = "Stop NOT sent yet: waiting for the command channel to open";
const STOP_WAITING_REST_DROPPED: &str =
    "Stop NOT sent yet: waiting for the command channel to open. Other keys are not sent";
const STOP_SENT: &str = "Stop sent now, pressed before the command channel opened";
const HELD: &str = "NOT sent: key held since before the command channel opened, release it first";

/// Operator input and when it was made.
pub struct Input {
    msg: ControlMsg,
    at: Instant,
    /// Sent by the timer for a held key, not by a key event.
    repeat: bool,
}

impl Input {
    pub fn now(msg: impl Into<ControlMsg>) -> Self {
        Self {
            msg: msg.into(),
            at: Instant::now(),
            repeat: false,
        }
    }

    /// The timer's beat: a `Move` still held, or a `KeepAlive`.
    pub fn repeat(teleop: Teleop) -> Self {
        Self {
            repeat: true,
            ..Self::now(teleop)
        }
    }
}

/// One session's input gate. A new session needs a new gate.
pub struct Gate {
    ui: Arc<dyn UiSink>,
    opened: Option<Instant>,
    stop_pending: bool,
    /// A movement key pressed too early has not been released: its auto-repeat
    /// arrives with fresh times but is still the old press.
    held: bool,
    note: &'static str,
}

impl Gate {
    pub fn new(ui: Arc<dyn UiSink>) -> Self {
        Self {
            ui,
            opened: None,
            stop_pending: false,
            held: false,
            note: "",
        }
    }

    pub fn is_open(&self) -> bool {
        self.opened.is_some()
    }

    /// The command channel opened at `at`. Returns a `Stop` that was waiting for it.
    pub fn open(&mut self, at: Instant) -> Option<ControlMsg> {
        if self.is_open() {
            return None;
        }
        self.opened = Some(at);
        self.ui.input_open();
        std::mem::take(&mut self.stop_pending).then(|| {
            self.tell(STOP_SENT);
            Command::Stop.into()
        })
    }

    /// The message to send for `input`, if it may be sent.
    pub fn admit(&mut self, input: Input) -> Option<ControlMsg> {
        let early = self.opened.is_none_or(|opened| input.at < opened);
        let note = match input.msg {
            ControlMsg::Teleop(Teleop::KeepAlive) => return (!early).then_some(input.msg),
            msg if is_release(&msg) => {
                self.held = false;
                return (!early).then_some(msg);
            }
            ControlMsg::Command(Command::Stop) if early && !self.is_open() => {
                self.stop_pending = true;
                STOP_WAITING
            }
            // Made before the channel opened but only read now: still send it.
            ControlMsg::Command(Command::Stop) => "",
            ControlMsg::Command(Command::Resume) if !early => "",
            ControlMsg::Teleop(_) if !early && !self.held => "",
            ControlMsg::Teleop(_) if !early => {
                self.tell(HELD);
                // The held move replaced the timer's keepalive.
                return input.repeat.then_some(Teleop::KeepAlive.into());
            }
            msg => {
                self.held |= matches!(msg, ControlMsg::Teleop(_));
                if self.stop_pending {
                    STOP_WAITING_REST_DROPPED
                } else {
                    TOO_EARLY
                }
            }
        };
        self.tell(note);
        note.is_empty().then_some(input.msg)
    }

    /// The session is over: discard input it never sent, and say so.
    pub fn end(mut self, mut inputs: mpsc::UnboundedReceiver<Input>) {
        inputs.close();
        let mut stop = self.stop_pending;
        let mut other = false;
        while let Ok(Input { msg, .. }) = inputs.try_recv() {
            match msg {
                ControlMsg::Command(Command::Stop) => stop = true,
                ControlMsg::Teleop(Teleop::KeepAlive) => {}
                msg => other |= !is_release(&msg),
            }
        }
        if stop {
            self.tell(STOP_LOST);
        } else if other {
            self.tell(NOT_CONNECTED);
        }
    }

    fn tell(&mut self, note: &'static str) {
        if note != self.note {
            self.note = note;
            self.ui.input_note(note);
        }
    }
}

/// The neutral move the client sends when a key is released.
fn is_release(msg: &ControlMsg) -> bool {
    matches!(msg, ControlMsg::Teleop(Teleop::Move { linear, angular }) if *linear == 0.0 && *angular == 0.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::test_sink::TestSink;
    use std::time::Duration;

    const FORWARD: Teleop = Teleop::Move {
        linear: 1.0,
        angular: 0.0,
    };
    const RELEASE: Teleop = Teleop::Move {
        linear: 0.0,
        angular: 0.0,
    };

    fn gate() -> (Gate, Arc<TestSink>) {
        let ui = Arc::new(TestSink::default());
        (Gate::new(ui.clone()), ui)
    }

    #[test]
    fn early_resume_is_dropped_and_reported() {
        let (mut g, ui) = gate();
        assert_eq!(g.admit(Input::now(Command::Resume)), None);
        assert_eq!(ui.last_note(), TOO_EARLY);
        assert_eq!(g.open(Instant::now()), None);
        // Pressed again once open: sent, and the old note goes away.
        let resume = g.admit(Input::now(Command::Resume));
        assert_eq!(resume, Some(Command::Resume.into()));
        assert_eq!(ui.last_note(), "");
    }

    #[test]
    fn early_stop_is_sent_once_on_open_without_the_resume_after_it() {
        let (mut g, ui) = gate();
        assert_eq!(g.admit(Input::now(Command::Stop)), None);
        assert_eq!(ui.last_note(), STOP_WAITING);
        assert_eq!(g.admit(Input::now(Command::Resume)), None);
        assert_eq!(ui.last_note(), STOP_WAITING_REST_DROPPED);
        assert_eq!(g.open(Instant::now()), Some(Command::Stop.into()));
        assert_eq!(ui.last_note(), STOP_SENT);
        assert_eq!(g.open(Instant::now()), None);
    }

    #[test]
    fn input_made_before_the_open_but_read_after_it_is_still_early() {
        let (mut g, ui) = gate();
        let resume = Input::now(Command::Resume);
        let forward = Input::now(FORWARD);
        let stop = Input::now(Command::Stop);
        g.open(Instant::now() + Duration::from_millis(1));
        assert_eq!(g.admit(resume), None);
        assert_eq!(g.admit(forward), None);
        assert_eq!(ui.last_note(), TOO_EARLY);
        assert_eq!(g.admit(stop), Some(Command::Stop.into()));
    }

    #[test]
    fn key_held_across_the_open_moves_nothing_until_released() {
        let (mut g, ui) = gate();
        assert_eq!(g.admit(Input::now(FORWARD)), None);
        g.open(Instant::now());
        // Auto-repeat of the same press, now with fresh times.
        assert_eq!(g.admit(Input::now(FORWARD)), None);
        assert_eq!(ui.last_note(), HELD);
        // Stop and the keepalive are not affected.
        assert!(g.admit(Input::now(Teleop::KeepAlive)).is_some());
        assert!(g.admit(Input::now(Command::Stop)).is_some());
        assert!(g.admit(Input::now(RELEASE)).is_some());
        assert_eq!(g.admit(Input::now(FORWARD)), Some(FORWARD.into()));
    }

    #[test]
    fn repeats_of_a_key_held_across_the_open_only_keep_the_session_alive() {
        let (mut g, ui) = gate();
        assert_eq!(g.admit(Input::now(FORWARD)), None);
        assert_eq!(g.admit(Input::repeat(FORWARD)), None);
        g.open(Instant::now());
        let keepalive = Some(Teleop::KeepAlive.into());
        assert_eq!(g.admit(Input::repeat(FORWARD)), keepalive);
        assert_eq!(ui.last_note(), HELD);
        assert!(g.admit(Input::now(RELEASE)).is_some());
        assert_eq!(g.admit(Input::now(FORWARD)), Some(FORWARD.into()));
        assert_eq!(g.admit(Input::repeat(FORWARD)), Some(FORWARD.into()));
    }

    #[test]
    fn a_stop_that_never_went_out_is_reported_when_the_session_ends() {
        // Waiting for a channel that never opened.
        let (mut g, ui) = gate();
        let (_tx, rx) = mpsc::unbounded_channel();
        g.admit(Input::now(Command::Stop));
        g.end(rx);
        assert_eq!(ui.last_note(), STOP_LOST);

        // Still queued when an open session ended; later input is refused.
        let (mut g, ui) = gate();
        let (tx, rx) = mpsc::unbounded_channel();
        g.open(Instant::now());
        tx.send(Input::now(Command::Stop)).ok().unwrap();
        tx.send(Input::now(Command::Resume)).ok().unwrap();
        g.end(rx);
        assert_eq!(ui.last_note(), STOP_LOST);
        assert!(tx.send(Input::now(Command::Stop)).is_err());
    }
}
