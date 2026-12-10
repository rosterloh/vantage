//! Operator commands: one dispatcher for every path a command can arrive on, so
//! the rules cannot diverge between them.

use vantage_protocol::{Command, CommandKind, CommandResult, SessionId};

use crate::safety::{Freshness, Watchdog};

/// Act on `cmd` from `session` and build its reply.
pub fn dispatch(
    session: &SessionId,
    cmd: &Command,
    watchdog: &mut Watchdog,
    freshness: &mut Freshness,
) -> CommandResult {
    match cmd.kind {
        CommandKind::Stop => {
            // Teleop the operator sent before the stop must not restart motion.
            freshness.fence(session, cmd.teleop_seq);
            for s in watchdog.trip_all() {
                tracing::warn!("safe-state entered: {s} (stop from {session})");
            }
        }
    }
    CommandResult {
        id: cmd.id,
        result: Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::safety::Admit;

    #[test]
    fn stop_halts_teleop_and_drops_moves_sent_before_it() {
        let s = SessionId("s".into());
        let now = std::time::Instant::now();
        let (mut w, mut f) = (Watchdog::default(), Freshness::default());
        w.arm(s.clone(), now);
        f.admit(&s, 1, 0, 10);
        let cmd = Command {
            id: 7,
            teleop_seq: 3,
            kind: CommandKind::Stop,
        };
        assert_eq!(dispatch(&s, &cmd, &mut w, &mut f).id, 7);
        assert!(!w.is_live(&s));
        // Move #3 was sent before the stop but arrives after it.
        assert_eq!(f.admit(&s, 3, 20, 30), Admit::OutOfOrder);
    }
}
