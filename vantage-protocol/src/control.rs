use serde::{Deserialize, Serialize};

/// Label of the operator→robot teleop data channel: unreliable, unordered.
pub const CONTROL_LABEL: &str = "control";
/// Label of the operator↔robot command channel: reliable, ordered. Carries
/// `Command`s to the robot and `CommandResult`s back.
pub const COMMAND_LABEL: &str = "command";

/// Continuous teleop, latest wins. Sent unreliable/unordered; the robot's
/// disconnect watchdog, not retransmission, provides the safety guarantee.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Teleop {
    /// Normalized teleop command; `linear` and `angular` each in [-1.0, 1.0].
    /// Positive `linear` is forward; positive `angular` turns right (clockwise from
    /// above), the opposite of ROS. Repeat it while it should hold: the robot stops
    /// driving when no `Move` arrives for 500 ms.
    Move { linear: f32, angular: f32 },
    /// Liveness beat so the watchdog does not trip while idle. It does not keep an
    /// earlier `Move` going.
    KeepAlive,
}

/// A request that must be delivered and answered with a `CommandResult`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Command {
    /// Hold the neutral command for every operator, on every path, until a
    /// `Resume`. Teleop the sender sent before the stop is discarded even if it
    /// arrives afterwards. A software stop: it only blocks teleop sent through
    /// vantage. The robot also starts in this state.
    Stop,
    /// Clear a `Stop`, whoever sent it, or the stop the robot starts with; teleop
    /// acts again.
    Resume,
}

/// The robot's answer to a `Command`; `id` is the command envelope's `seq`. `Ok`
/// to a `Stop` means the stop is latched, not that the robot has stopped moving.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandResult {
    pub id: u64,
    pub result: Result<(), String>,
}

/// Anything an operator sends the robot. The variant picks the data channel, so
/// a command can never go out on the unreliable teleop path. Untagged, so teleop
/// keeps the wire format it had before commands existed (a `Teleop` object; a
/// `Command` is a bare string) and older clients and robots still interoperate.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ControlMsg {
    Teleop(Teleop),
    Command(Command),
}

impl From<Teleop> for ControlMsg {
    fn from(t: Teleop) -> Self {
        Self::Teleop(t)
    }
}

impl From<Command> for ControlMsg {
    fn from(c: Command) -> Self {
        Self::Command(c)
    }
}

/// Wire envelope for control and command messages. `seq` strictly increases per
/// sender across both channels, so reordered/duplicated teleop can be rejected
/// and a `Stop` can fence off teleop sent before it; `sent_ms` (milliseconds
/// since the sender's arbitrary epoch) lets the robot estimate command age
/// without synchronized clocks and drop commands too old to act on safely.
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
            Teleop::Move {
                linear: 0.5,
                angular: -0.25,
            }
            .into(),
            Teleop::KeepAlive.into(),
            Command::Stop.into(),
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
            msg: Teleop::Move {
                linear: 0.5,
                angular: -0.25,
            }
            .into(),
        };
        let bytes = crate::codec::encode(&env).unwrap();
        assert_eq!(
            crate::codec::decode::<ControlEnvelope>(&bytes).unwrap(),
            env
        );
    }

    #[test]
    fn teleop_keeps_the_pre_command_wire_format() {
        let old = r#"{"seq":1,"sent_ms":2,"msg":{"kind":"move","linear":0.5,"angular":0.0}}"#;
        let env: ControlEnvelope = serde_json::from_str(old).unwrap();
        assert_eq!(
            env.msg,
            ControlMsg::Teleop(Teleop::Move {
                linear: 0.5,
                angular: 0.0
            })
        );
        assert_eq!(serde_json::to_string(&env).unwrap(), old);
    }

    #[test]
    fn command_result_round_trips() {
        let r = CommandResult {
            id: 3,
            result: Err("busy".into()),
        };
        let bytes = crate::codec::encode(&r).unwrap();
        assert_eq!(crate::codec::decode::<CommandResult>(&bytes).unwrap(), r);
    }

    #[test]
    fn bare_control_msg_fails_envelope_decode() {
        let bytes = crate::codec::encode(&ControlMsg::from(Teleop::KeepAlive)).unwrap();
        assert!(crate::codec::decode::<ControlEnvelope>(&bytes).is_err());
    }
}
