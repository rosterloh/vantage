//! The one dispatcher for operator input. The coordinator path, the LAN path and
//! the coordinator control lane all go through it, so their rules can't diverge.

use std::sync::Arc;
use std::time::Instant;

use tokio::sync::watch;
use vantage_protocol::{Command, CommandResult, ControlEnvelope, ControlMsg, SessionId, Teleop};

use crate::cmd_vel::{CmdVel, Refusal};
use crate::safety::{Admit, Freshness, Watchdog};

/// Robot-wide software stop, shared by every path: set by `Stop`, cleared only by
/// `Resume`. Starts latched, so a restart never clears a stop.
#[derive(Clone)]
pub struct StopLatch(Arc<watch::Sender<bool>>);

impl Default for StopLatch {
    fn default() -> Self {
        Self(Arc::new(watch::Sender::new(true)))
    }
}

impl StopLatch {
    pub fn is_latched(&self) -> bool {
        *self.0.borrow()
    }

    /// Wakes on every change after this call.
    pub fn subscribe(&self) -> watch::Receiver<bool> {
        self.0.subscribe()
    }

    /// With a drive configured, latch through [`CmdVel::on_stop`] instead.
    pub(crate) fn set(&self, latched: bool) {
        self.0
            .send_if_modified(|cur| std::mem::replace(cur, latched) != latched);
    }
}

pub struct Control {
    pub watchdog: Watchdog,
    pub freshness: Freshness,
    epoch: Instant,
    stop: StopLatch,
    /// The teleop drive, when a cmd_vel topic is configured: fresh `Move`s
    /// become its command; `Stop`, lost sessions and a lack of `Move`s release it.
    pub cmd_vel: Option<Arc<CmdVel>>,
}

impl Control {
    pub fn new(stop: StopLatch, cmd_vel: Option<Arc<CmdVel>>) -> Self {
        Self {
            watchdog: Watchdog::default(),
            freshness: Freshness::default(),
            epoch: Instant::now(),
            stop,
            cmd_vel,
        }
    }

    /// Bytes from the unreliable `control` channel: teleop only.
    pub fn on_teleop(&mut self, s: &SessionId, bytes: &[u8]) {
        let env = match vantage_protocol::codec::decode::<ControlEnvelope>(bytes) {
            Ok(env) => env,
            Err(e) => return tracing::warn!("bad control message from {s}: {e}"),
        };
        let ControlMsg::Teleop(teleop) = env.msg else {
            return tracing::warn!("dropping command from {s}: sent on the unreliable channel");
        };
        let arrival_ms = self.epoch.elapsed().as_millis() as u64;
        match self.freshness.admit(s, env.seq, env.sent_ms, arrival_ms) {
            Admit::Fresh => {
                // A fresh command re-arms the watchdog (and clears any prior
                // staleness trip — a momentary stall self-heals).
                self.watchdog.feed(s, Instant::now());
                // SAFETY GATE: only act while the session is live and the robot
                // isn't stopped; otherwise hold the neutral command.
                if self.watchdog.is_live(s) && !self.stop.is_latched() {
                    self.act_on_teleop(s, teleop);
                }
            }
            verdict => tracing::warn!("dropping control from {s}: {verdict:?} (seq {})", env.seq),
        }
    }

    /// Bytes from the reliable `command` channel: the result to send back, if
    /// the bytes held a command.
    pub fn on_command(&mut self, s: &SessionId, bytes: &[u8]) -> Option<CommandResult> {
        let env = match vantage_protocol::codec::decode::<ControlEnvelope>(bytes) {
            Ok(env) => env,
            Err(e) => {
                tracing::warn!("bad command message from {s}: {e}");
                return None;
            }
        };
        let ControlMsg::Command(cmd) = env.msg else {
            tracing::warn!("dropping teleop from {s}: sent on the command channel");
            return None;
        };
        // Teleop this sender sent before the command must not act after it.
        self.freshness.fence(s, env.seq);
        Some(self.execute(s, env.seq, cmd))
    }

    /// Run a command; `id` is echoed in the result.
    pub fn execute(&mut self, s: &SessionId, id: u64, cmd: Command) -> CommandResult {
        // Holding neutral means not acting on teleop; with a drive configured,
        // the latest command is also zeroed for its window, then released.
        match cmd {
            Command::Stop => {
                match &self.cmd_vel {
                    Some(cv) => cv.on_stop(&self.stop),
                    None => self.stop.set(true),
                }
                tracing::warn!("stop from {s}: holding neutral for every operator until resume");
            }
            Command::Resume => {
                self.stop.set(false);
                tracing::warn!("resume from {s}: teleop enabled");
            }
        }
        CommandResult { id, result: Ok(()) }
    }

    /// Act on a live teleop command: a fresh `Move` becomes the drive command
    /// (or is refused), a `KeepAlive` carries no motion — it only re-armed the
    /// watchdog at the call site and does not refresh the drive command.
    fn act_on_teleop(&self, session: &SessionId, msg: Teleop) {
        match msg {
            Teleop::Move { linear, angular } => {
                let Some(cmd_vel) = &self.cmd_vel else {
                    tracing::info!(
                        "acting on control {session}: move linear={linear} angular={angular}"
                    );
                    return;
                };
                match cmd_vel.on_move(session, linear, angular, &self.stop) {
                    Ok(()) => {
                        tracing::info!(
                            "acting on control {session}: move linear={linear} angular={angular}"
                        )
                    }
                    Err(Refusal::NonFinite) => {
                        tracing::warn!(
                            "rejecting control from {session}: move values must be finite"
                        )
                    }
                    // Another path's stop landed after the gate in `on_teleop`.
                    Err(Refusal::Stopped) => {}
                    Err(Refusal::LeaseHeld(holder)) => {
                        tracing::warn!(
                            "rejecting control from {session}: {holder} holds the drive lease"
                        )
                    }
                }
            }
            Teleop::KeepAlive => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(seq: u64, msg: ControlMsg) -> Vec<u8> {
        vantage_protocol::codec::encode(&ControlEnvelope {
            seq,
            sent_ms: 0,
            msg,
        })
        .unwrap()
    }

    #[test]
    fn commands_are_refused_on_the_teleop_channel_and_vice_versa() {
        let s = SessionId("s".into());
        let mut c = Control::new(StopLatch::default(), None);
        c.stop.set(false);
        c.watchdog.arm(s.clone(), Instant::now());
        assert_eq!(c.on_command(&s, &env(1, Teleop::KeepAlive.into())), None);
        // Refused on the teleop channel: nothing fenced, nothing latched.
        c.on_teleop(&s, &env(2, Command::Stop.into()));
        assert!(!c.stop.is_latched());
        assert_eq!(c.freshness.admit(&s, 3, 0, 0), Admit::Fresh);
    }

    #[test]
    fn stop_answers_and_fences_older_teleop() {
        let s = SessionId("s".into());
        let mut c = Control::new(StopLatch::default(), None);
        assert_eq!(
            c.on_command(&s, &env(5, Command::Stop.into())),
            Some(CommandResult {
                id: 5,
                result: Ok(())
            })
        );
        assert_eq!(c.freshness.admit(&s, 4, 0, 0), Admit::OutOfOrder);
    }

    #[test]
    fn stop_latches_every_path_until_resume() {
        let latch = StopLatch::default();
        latch.set(false);
        let (mut lane, mut lan) = (
            Control::new(latch.clone(), None),
            Control::new(latch.clone(), None),
        );
        lane.execute(&SessionId("lane".into()), 1, Command::Stop);
        // Another path's teleop keeps its watchdog fed but must not act.
        let s = SessionId("op".into());
        lan.watchdog.arm(s.clone(), Instant::now());
        lan.on_teleop(
            &s,
            &env(
                1,
                Teleop::Move {
                    linear: 1.0,
                    angular: 0.0,
                }
                .into(),
            ),
        );
        assert!(lan.watchdog.is_live(&s));
        assert!(latch.is_latched());
        lan.execute(&s, 2, Command::Resume);
        assert!(!latch.is_latched());
    }

    #[test]
    fn starts_latched_until_a_resume() {
        let latch = StopLatch::default();
        assert!(latch.is_latched());
        let mut c = Control::new(latch.clone(), None);
        c.execute(&SessionId("s".into()), 1, Command::Resume);
        assert!(!latch.is_latched());
    }

    #[test]
    fn second_operator_sees_the_first_ones_stop_and_can_resume_it() {
        let latch = StopLatch::default();
        latch.set(false);
        let (mut first, mut second) = (
            Control::new(latch.clone(), None),
            Control::new(latch.clone(), None),
        );
        let mut second_changes = latch.subscribe();

        first.on_command(&SessionId("a".into()), &env(1, Command::Stop.into()));
        // Woken at once, and the telemetry this wake-up sends carries the stop.
        assert!(second_changes.has_changed().unwrap());
        assert!(*second_changes.borrow_and_update());
        // Repeating the stop changes nothing, so it wakes nobody.
        first.on_command(&SessionId("a".into()), &env(2, Command::Stop.into()));
        assert!(!second_changes.has_changed().unwrap());

        let mut first_changes = latch.subscribe();
        second.on_command(&SessionId("b".into()), &env(1, Command::Resume.into()));
        assert!(!latch.is_latched());
        assert!(first_changes.has_changed().unwrap());
        assert!(!*first_changes.borrow_and_update());
    }

    #[test]
    fn a_second_driver_is_refused_while_the_first_holds_the_drive_lease() {
        use crate::cmd_vel::Limits;
        use crate::safety::CONTROL_TIMEOUT;
        use std::time::Duration;
        let cv = CmdVel::new(
            "/cmd",
            Limits {
                max_linear: 0.6,
                max_angular: 0.3,
            },
        );
        let mut c = Control::new(StopLatch::default(), Some(cv.clone()));
        // The latch starts closed; teleop only acts after a Resume.
        c.stop.set(false);
        let (a, b) = (SessionId("a".into()), SessionId("b".into()));
        c.watchdog.arm(a.clone(), Instant::now());
        c.watchdog.arm(b.clone(), Instant::now());
        let move_ = |linear, angular| Teleop::Move { linear, angular }.into();

        c.on_teleop(&a, &env(1, move_(1.0, 0.0)));
        assert_eq!(cv.sample(), Some((0.6, 0.0)));
        // A second operator's move is refused; the first one's command stands.
        c.on_teleop(&b, &env(1, move_(-1.0, 1.0)));
        assert_eq!(cv.sample(), Some((0.6, 0.0)));
        // The leasing driver can still update its own command.
        c.on_teleop(&a, &env(2, move_(0.0, 0.5)));
        assert_eq!(cv.sample(), Some((0.0, 0.15)));
        // When the driver's watchdog trips, the lease is released: zero for the
        // window, then the next mover takes over.
        let trip_at = Instant::now() + CONTROL_TIMEOUT + Duration::from_millis(1);
        for (s, _) in c.watchdog.tick(trip_at) {
            cv.on_session_lost(&s);
        }
        assert_eq!(cv.sample(), Some((0.0, 0.0)));
        c.on_teleop(&b, &env(2, move_(1.0, 0.0)));
        assert_eq!(cv.sample(), Some((0.6, 0.0)));
    }

    /// A drive, two paths sharing it and its latch, and a live session on the first.
    fn driven() -> (Arc<CmdVel>, Control, Control, SessionId) {
        let cv = CmdVel::new(
            "/cmd",
            crate::cmd_vel::Limits {
                max_linear: 0.6,
                max_angular: 0.3,
            },
        );
        let latch = StopLatch::default();
        latch.set(false);
        let mut lan = Control::new(latch.clone(), Some(cv.clone()));
        let lane = Control::new(latch, Some(cv.clone()));
        let s = SessionId("op".into());
        lan.watchdog.arm(s.clone(), Instant::now());
        (cv, lan, lane, s)
    }

    const FORWARD: Teleop = Teleop::Move {
        linear: 1.0,
        angular: 0.0,
    };

    #[test]
    fn keepalives_alone_do_not_keep_a_move_alive() {
        use crate::safety::CONTROL_TIMEOUT;
        use std::time::Duration;
        let (cv, mut lan, _, s) = driven();
        lan.on_teleop(&s, &env(1, FORWARD.into()));
        let expired = Instant::now() + CONTROL_TIMEOUT + Duration::from_millis(1);
        // The release was lost; keepalives follow, later than the move.
        std::thread::sleep(Duration::from_millis(5));
        lan.on_teleop(&s, &env(3, Teleop::KeepAlive.into()));
        assert!(lan.watchdog.is_live(&s));
        assert_eq!(cv.sample_at(expired), Some((0.0, 0.0)));
    }

    #[test]
    fn a_move_past_the_latch_check_cannot_drive_after_a_stop() {
        let (cv, mut lan, mut lane, s) = driven();
        lan.on_teleop(&s, &env(1, FORWARD.into()));
        assert_eq!(cv.sample(), Some((0.6, 0.0)));
        // The LAN path has passed the gate in `on_teleop` when the lane stops.
        lane.execute(&SessionId("lane".into()), 1, Command::Stop);
        lan.act_on_teleop(&s, FORWARD);
        assert_eq!(cv.sample(), Some((0.0, 0.0)));
    }
}
