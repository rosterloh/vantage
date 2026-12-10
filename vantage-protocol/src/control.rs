use serde::{Deserialize, Serialize};

/// Label of the operator→robot control data channel, distinct from `telemetry`.
pub const CONTROL_LABEL: &str = "control";

/// Label of the reliable, ordered channel carrying `Command`s and their results.
pub const COMMAND_LABEL: &str = "command";

/// Teleop command sent operator→robot over the control data channel.
///
/// Sent unreliable/unordered (latest-command-wins); the robot's disconnect
/// watchdog — not retransmission — provides the safety guarantee.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ControlMsg {
    /// Normalized teleop command; `linear` and `angular` each in [-1.0, 1.0].
    Move { linear: f32, angular: f32 },
    /// Liveness beat so the watchdog does not trip during an idle hold.
    KeepAlive,
}

/// A one-shot operator command. Unlike teleop it must arrive and gets a reply, so
/// it travels on the reliable `command` channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CommandKind {
    /// Halt teleop now. A `Move` sent before the stop that arrives after it is ignored.
    Stop,
}

/// Wire form of a command. `id` pairs it with its `CommandResult`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub id: u64,
    /// The sender's last teleop `seq` when it sent this: teleop at or below it is
    /// older than the command. 0 for senders without teleop.
    #[serde(default)]
    pub teleop_seq: u64,
    pub kind: CommandKind,
}

/// The robot's reply to `Command { id, .. }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandResult {
    pub id: u64,
    pub result: Result<(), String>,
}

/// Everything an operator sends. The kind decides the channel: teleop goes
/// unreliable (latest wins), commands go reliable with a reply.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum OperatorMsg {
    Teleop(ControlMsg),
    Command(CommandKind),
}

/// Wire envelope for control-channel messages. `seq` strictly increases per sender
/// so reordered/duplicated datagrams on the unordered channel can be rejected;
/// `sent_ms` (milliseconds since the sender's arbitrary epoch) lets the robot
/// estimate command age without synchronized clocks and drop commands too old to
/// act on safely.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ControlEnvelope {
    pub seq: u64,
    pub sent_ms: u64,
    pub msg: ControlMsg,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_msg_round_trips_each_variant() {
        for msg in [
            ControlMsg::Move {
                linear: 0.5,
                angular: -0.25,
            },
            ControlMsg::KeepAlive,
        ] {
            let bytes = crate::codec::encode(&msg).unwrap();
            assert_eq!(crate::codec::decode::<ControlMsg>(&bytes).unwrap(), msg);
        }
    }

    #[test]
    fn control_envelope_round_trips() {
        let env = ControlEnvelope {
            seq: 7,
            sent_ms: 1234,
            msg: ControlMsg::Move {
                linear: 0.5,
                angular: -0.25,
            },
        };
        let bytes = crate::codec::encode(&env).unwrap();
        assert_eq!(
            crate::codec::decode::<ControlEnvelope>(&bytes).unwrap(),
            env
        );
    }

    #[test]
    fn command_and_result_round_trip() {
        let cmd = Command {
            id: 3,
            teleop_seq: 41,
            kind: CommandKind::Stop,
        };
        let bytes = crate::codec::encode(&cmd).unwrap();
        assert_eq!(crate::codec::decode::<Command>(&bytes).unwrap(), cmd);
        for result in [Ok(()), Err("busy".to_string())] {
            let r = CommandResult { id: 3, result };
            let bytes = crate::codec::encode(&r).unwrap();
            assert_eq!(crate::codec::decode::<CommandResult>(&bytes).unwrap(), r);
        }
    }

    #[test]
    fn bare_control_msg_fails_envelope_decode() {
        let bytes = crate::codec::encode(&ControlMsg::KeepAlive).unwrap();
        assert!(crate::codec::decode::<ControlEnvelope>(&bytes).is_err());
    }
}
