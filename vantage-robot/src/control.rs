//! The one dispatcher for operator input. The coordinator path, the LAN path and
//! the coordinator control lane all go through it, so their rules can't diverge.

use std::time::Instant;

use vantage_protocol::{Command, CommandResult, ControlEnvelope, ControlMsg, SessionId, Teleop};

use crate::safety::{Admit, Freshness, Watchdog};

pub struct Control {
    pub watchdog: Watchdog,
    pub freshness: Freshness,
    epoch: Instant,
}

impl Default for Control {
    fn default() -> Self {
        Self {
            watchdog: Watchdog::default(),
            freshness: Freshness::default(),
            epoch: Instant::now(),
        }
    }
}

impl Control {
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
                // SAFETY GATE: only act while the session is live; otherwise
                // hold the neutral command.
                if self.watchdog.is_live(s) {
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
        match cmd {
            // The PoC has no actuator: holding neutral means not acting on
            // teleop older than the stop (fenced by the caller) and logging it.
            Command::Stop => tracing::warn!("stop from {s}: holding the neutral command"),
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
        let mut c = Control::default();
        c.watchdog.arm(s.clone(), Instant::now());
        assert_eq!(c.on_command(&s, &env(1, Teleop::KeepAlive.into())), None);
        // Refused on the teleop channel, so it fenced nothing.
        c.on_teleop(&s, &env(2, Command::Stop.into()));
        assert_eq!(
            c.freshness.admit(&s, 3, 0, 0),
            Admit::Fresh,
            "teleop seq 3 still fresh"
        );
    }

    #[test]
    fn stop_answers_and_fences_older_teleop() {
        let s = SessionId("s".into());
        let mut c = Control::default();
        assert_eq!(
            c.on_command(&s, &env(5, Command::Stop.into())),
            Some(CommandResult {
                id: 5,
                result: Ok(())
            })
        );
        assert_eq!(c.freshness.admit(&s, 4, 0, 0), Admit::OutOfOrder);
    }
}
