//! The one dispatcher for operator input. The coordinator path, the LAN path and
//! the coordinator control lane all go through it, so their rules can't diverge.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use vantage_protocol::{Command, CommandResult, ControlEnvelope, ControlMsg, SessionId, Teleop};

use crate::safety::{Admit, Freshness, Watchdog};

/// Robot-wide stop, shared by every path: set by `Stop`, cleared only by `Resume`.
pub type StopLatch = Arc<AtomicBool>;

pub struct Control {
    pub watchdog: Watchdog,
    pub freshness: Freshness,
    epoch: Instant,
    stop: StopLatch,
}

impl Control {
    pub fn new(stop: StopLatch) -> Self {
        Self {
            watchdog: Watchdog::default(),
            freshness: Freshness::default(),
            epoch: Instant::now(),
            stop,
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
                if self.watchdog.is_live(s) && !self.stop.load(Ordering::SeqCst) {
                    act_on_teleop(s, teleop);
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
        // The PoC has no actuator: holding neutral means not acting on teleop.
        match cmd {
            Command::Stop => {
                self.stop.store(true, Ordering::SeqCst);
                tracing::warn!("stop from {s}: holding neutral for every operator until resume");
            }
            Command::Resume => {
                self.stop.store(false, Ordering::SeqCst);
                tracing::warn!("resume from {s}: teleop enabled");
            }
        }
        CommandResult { id, result: Ok(()) }
    }
}

/// Act on a live teleop command. The PoC has no actuator, so "acting" means logging
/// the command (a real robot would drive its motion layer here). KeepAlive carries no
/// motion — it only re-armed the watchdog at the call site.
fn act_on_teleop(session: &SessionId, msg: Teleop) {
    match msg {
        Teleop::Move { linear, angular } => {
            tracing::info!("acting on control {session}: move linear={linear} angular={angular}");
        }
        Teleop::KeepAlive => {}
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
        let mut c = Control::new(StopLatch::default());
        c.watchdog.arm(s.clone(), Instant::now());
        assert_eq!(c.on_command(&s, &env(1, Teleop::KeepAlive.into())), None);
        // Refused on the teleop channel: nothing fenced, nothing latched.
        c.on_teleop(&s, &env(2, Command::Stop.into()));
        assert!(!c.stop.load(Ordering::SeqCst));
        assert_eq!(c.freshness.admit(&s, 3, 0, 0), Admit::Fresh);
    }

    #[test]
    fn stop_answers_and_fences_older_teleop() {
        let s = SessionId("s".into());
        let mut c = Control::new(StopLatch::default());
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
        let (mut lane, mut lan) = (Control::new(latch.clone()), Control::new(latch.clone()));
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
        assert!(latch.load(Ordering::SeqCst));
        lan.execute(&s, 2, Command::Resume);
        assert!(!latch.load(Ordering::SeqCst));
    }
}
