//! Driving the base from teleop over a ROS `cmd_vel` topic: the scaling, the
//! one-driver lease and the stop behaviour as pure logic, so every path is
//! tested without ROS. The `ros` feature turns [`CmdVel`] into actual
//! `geometry_msgs/TwistStamped` messages (see [`crate::ros::cmd_vel`]); with no
//! topic configured nothing is published at all.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use vantage_protocol::SessionId;

use crate::control::StopLatch;
use crate::safety::CONTROL_TIMEOUT;

/// The topic to publish on. Set it to drive; leave it unset to stay silent.
pub const TOPIC_VAR: &str = "VANTAGE_CMD_VEL_TOPIC";
/// The maximum linear speed (m/s) scaled teleop may ask for. Required with a topic.
pub const MAX_LINEAR_VAR: &str = "VANTAGE_CMD_VEL_MAX_LINEAR";
/// The maximum angular speed (rad/s) scaled teleop may ask for. Required with a topic.
pub const MAX_ANGULAR_VAR: &str = "VANTAGE_CMD_VEL_MAX_ANGULAR";

/// The latest command goes out at a fixed rate, not once per packet.
pub const PUBLISH_PERIOD: Duration = Duration::from_millis(50);

/// After the drive is released (no fresh `Move`, `Stop`, disconnect), zero is
/// published for this long, then the topic goes silent so the base's own
/// timeout takes over and another command source is not blocked.
pub const ZERO_WINDOW: Duration = Duration::from_secs(1);

/// Maximum linear (m/s) and angular (rad/s) speeds the scaled teleop may ask
/// for. Set them from the safe operating speed, not the robot's maximum.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Limits {
    pub max_linear: f64,
    pub max_angular: f64,
}

impl Limits {
    /// Both limits are required with a drive topic: missing or invalid values
    /// are a configuration error, not a default.
    fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let limit = |name: &str| -> Result<f64> {
            let raw = get(name).ok_or_else(|| anyhow!("{name} is required with {TOPIC_VAR}"))?;
            let value: f64 = raw
                .trim()
                .parse()
                .map_err(|_| anyhow!("{name}={raw:?} is not a number"))?;
            if !value.is_finite() || value <= 0.0 {
                anyhow::bail!("{name}={raw:?} must be a finite positive speed");
            }
            Ok(value)
        };
        Ok(Self {
            max_linear: limit(MAX_LINEAR_VAR)?,
            max_angular: limit(MAX_ANGULAR_VAR)?,
        })
    }
}

/// A configured drive: off unless [`TOPIC_VAR`] is set. With a topic, the
/// maximum speeds are required — a topic without them refuses to start.
#[derive(Debug)]
pub struct CmdVel {
    topic: String,
    limits: Limits,
    inner: Mutex<Inner>,
}

#[derive(Debug)]
struct Inner {
    state: State,
}

#[derive(Debug)]
enum State {
    /// No driver: nothing is published.
    Idle,
    /// The leasing session's latest command, published at [`PUBLISH_PERIOD`].
    Driving {
        session: SessionId,
        linear: f64,
        angular: f64,
        /// When its last `Move` arrived. Past [`CONTROL_TIMEOUT`] it is released.
        refreshed: Instant,
    },
    /// Released: zero until the deadline, then [`State::Idle`].
    Zeroing { until: Instant },
}

/// Why a `Move` did not become the published command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// The values were not finite: never scaled or published.
    NonFinite,
    /// Another session holds the drive lease; its latest command stands.
    LeaseHeld(SessionId),
    /// The software stop is latched.
    Stopped,
}

impl Inner {
    /// Publish zero for [`ZERO_WINDOW`], then go silent.
    fn release(&mut self, now: Instant) {
        self.state = State::Zeroing {
            until: now + ZERO_WINDOW,
        };
    }

    /// Apply the deadlines. Only a `Move` refreshes a command: a lost key release
    /// must not leave keepalives holding it.
    fn expire(&mut self, now: Instant) {
        match self.state {
            State::Driving { refreshed, .. } if now.duration_since(refreshed) > CONTROL_TIMEOUT => {
                self.release(now)
            }
            State::Zeroing { until } if now >= until => self.state = State::Idle,
            _ => {}
        }
    }
}

impl CmdVel {
    /// `None` when the topic is unset or empty; `Err` when the topic is set but
    /// the limits are missing or invalid: refuse to start rather than drive
    /// unbounded.
    pub fn from_env() -> Result<Option<Arc<Self>>> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Option<Arc<Self>>> {
        let Some(topic) = get(TOPIC_VAR).filter(|t| !t.is_empty()) else {
            return Ok(None);
        };
        let limits = Limits::from_lookup(&get)?;
        Ok(Some(Self::new(&topic, limits)))
    }

    /// For tests and the ROS bridge; production goes through [`CmdVel::from_env`].
    pub fn new(topic: &str, limits: Limits) -> Arc<Self> {
        Arc::new(Self {
            topic: topic.to_string(),
            limits,
            inner: Mutex::new(Inner { state: State::Idle }),
        })
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// The latest command of a fresh `Move`, clamped to [-1, 1] and scaled by
    /// the limits. The first session to move takes the drive lease; while it
    /// holds, moves from anyone else are refused. A move during the zero window
    /// cancels it: a live driver supersedes the release. `stop` is read under the
    /// lock [`CmdVel::on_stop`] latches it under, so no move can slip past a stop.
    pub fn on_move(
        &self,
        session: &SessionId,
        linear: f32,
        angular: f32,
        stop: &StopLatch,
    ) -> Result<(), Refusal> {
        let (linear, angular) = scale(linear, angular, &self.limits).ok_or(Refusal::NonFinite)?;
        let mut inner = self.inner.lock().unwrap();
        if stop.is_latched() {
            return Err(Refusal::Stopped);
        }
        let now = Instant::now();
        inner.expire(now);
        let held = match &inner.state {
            State::Driving { session, .. } => Some(session.clone()),
            _ => None,
        };
        if let Some(held) = held
            && held != *session
        {
            return Err(Refusal::LeaseHeld(held));
        }
        inner.state = State::Driving {
            session: session.clone(),
            linear,
            angular,
            refreshed: now,
        };
        Ok(())
    }

    /// Latch `stop` and, if driving, publish zero for [`ZERO_WINDOW`], then go
    /// silent. If nothing was published, stay silent — another command source
    /// is not blocked by a stop this robot never drove.
    pub fn on_stop(&self, stop: &StopLatch) {
        let mut inner = self.inner.lock().unwrap();
        stop.set(true);
        if matches!(inner.state, State::Driving { .. }) {
            inner.release(Instant::now());
        }
    }

    /// The session is gone (watchdog trip, disconnect): the same zero window,
    /// but only if it was the one driving.
    pub fn on_session_lost(&self, session: &SessionId) {
        let mut inner = self.inner.lock().unwrap();
        let driving =
            matches!(&inner.state, State::Driving { session: held, .. } if held == session);
        if driving {
            inner.release(Instant::now());
        }
    }

    /// What the publisher sends now: the latest command while driving, zero
    /// through the window, `None` (silent) once it has passed.
    pub fn sample(&self) -> Option<(f64, f64)> {
        self.sample_at(Instant::now())
    }

    pub(crate) fn sample_at(&self, now: Instant) -> Option<(f64, f64)> {
        let mut inner = self.inner.lock().unwrap();
        inner.expire(now);
        match &inner.state {
            State::Driving {
                linear, angular, ..
            } => Some((*linear, *angular)),
            State::Zeroing { .. } => Some((0.0, 0.0)),
            State::Idle => None,
        }
    }
}

/// Clamp the normalized command to [-1, 1] and scale by the limits; `None` if
/// either value is not finite.
fn scale(linear: f32, angular: f32, limits: &Limits) -> Option<(f64, f64)> {
    let unit = |v: f32| {
        if v.is_finite() {
            Some(v.clamp(-1.0, 1.0) as f64)
        } else {
            None
        }
    };
    Some((
        unit(linear)? * limits.max_linear,
        unit(angular)? * limits.max_angular,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    const LIMITS: Limits = Limits {
        max_linear: 0.6,
        max_angular: 0.3,
    };

    fn lookup(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let vars: HashMap<&str, &str> = vars.iter().copied().collect();
        move |k| vars.get(k).map(|v| v.to_string())
    }

    /// A latch that lets teleop act.
    fn resumed() -> StopLatch {
        let latch = StopLatch::default();
        latch.set(false);
        latch
    }

    #[test]
    fn scales_by_the_limits_and_clamps_to_range() {
        assert_eq!(scale(1.0, -1.0, &LIMITS), Some((0.6, -0.3)));
        assert_eq!(scale(0.5, 0.25, &LIMITS), Some((0.3, 0.075)));
        // Out of range: clamped, not rejected.
        assert_eq!(scale(3.0, -7.5, &LIMITS), Some((0.6, -0.3)));
    }

    #[test]
    fn non_finite_moves_are_never_published() {
        let go = resumed();
        for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            assert_eq!(scale(bad, 0.0, &LIMITS), None);
            assert_eq!(scale(0.0, bad, &LIMITS), None);
            let cv = CmdVel::new("/cmd", LIMITS);
            let a = SessionId("a".into());
            assert_eq!(cv.on_move(&a, bad, 0.0, &go), Err(Refusal::NonFinite));
            assert!(cv.sample().is_none());
        }
    }

    #[test]
    fn off_without_a_topic_and_refused_with_a_topic_but_no_limits() {
        assert!(CmdVel::from_lookup(lookup(&[])).unwrap().is_none());
        let empty = [(TOPIC_VAR, "")];
        assert!(CmdVel::from_lookup(lookup(&empty)).unwrap().is_none());

        // Topic set, limits missing or invalid: refuse to start.
        let topic_only = [(TOPIC_VAR, "/cmd")];
        let err = CmdVel::from_lookup(lookup(&topic_only)).unwrap_err();
        assert!(err.to_string().contains(MAX_LINEAR_VAR), "{err:#}");
        for bad in ["abc", "0", "-1", "nan", "inf", "1e400"] {
            let vars = [
                (TOPIC_VAR, "/cmd"),
                (MAX_LINEAR_VAR, "0.6"),
                (MAX_ANGULAR_VAR, bad),
            ];
            assert!(CmdVel::from_lookup(lookup(&vars)).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_second_driver_is_refused_while_the_first_holds_the_lease() {
        let go = resumed();
        let cv = CmdVel::new("/cmd", LIMITS);
        let a = SessionId("a".into());
        let b = SessionId("b".into());
        assert!(cv.on_move(&a, 0.5, 0.0, &go).is_ok());
        assert_eq!(cv.sample(), Some((0.3, 0.0)));
        // The second driver's move is refused; the first one's command stands.
        assert_eq!(
            cv.on_move(&b, -1.0, 1.0, &go),
            Err(Refusal::LeaseHeld(a.clone()))
        );
        assert_eq!(cv.sample(), Some((0.3, 0.0)));
        // The leasing driver can still update its own command.
        assert!(cv.on_move(&a, 0.0, 0.25, &go).is_ok());
        assert_eq!(cv.sample(), Some((0.0, 0.075)));
        // When the driver is gone the lease is free: zero for the window, then
        // the next mover takes over.
        cv.on_session_lost(&a);
        assert_eq!(cv.sample(), Some((0.0, 0.0)));
        assert!(cv.on_move(&b, 1.0, 0.0, &go).is_ok());
        assert_eq!(cv.sample(), Some((0.6, 0.0)));
    }

    #[test]
    fn a_stop_zeroes_only_a_live_drive() {
        let go = resumed();
        let cv = CmdVel::new("/cmd", LIMITS);
        // Nothing was published: a stop keeps the topic silent.
        cv.on_stop(&go);
        assert!(cv.sample().is_none());
        go.set(false);

        let a = SessionId("a".into());
        assert!(cv.on_move(&a, 1.0, 0.0, &go).is_ok());
        cv.on_stop(&go);
        assert_eq!(cv.sample(), Some((0.0, 0.0)));
        go.set(false);
        // A lost session only zeroes if it was the one driving.
        let cv = CmdVel::new("/cmd", LIMITS);
        assert!(cv.on_move(&a, 1.0, 0.0, &go).is_ok());
        cv.on_session_lost(&SessionId("other".into()));
        assert_eq!(cv.sample(), Some((0.6, 0.0)));
    }

    #[test]
    fn an_unrefreshed_move_is_zeroed_then_silent_and_frees_the_lease() {
        let go = resumed();
        let cv = CmdVel::new("/cmd", LIMITS);
        let (a, b) = (SessionId("a".into()), SessionId("b".into()));
        assert!(cv.on_move(&a, 1.0, 0.0, &go).is_ok());
        let expired = Instant::now() + CONTROL_TIMEOUT + Duration::from_millis(1);
        assert_eq!(cv.sample_at(expired), Some((0.0, 0.0)));
        assert_eq!(cv.sample_at(expired + ZERO_WINDOW), None);
        assert!(cv.on_move(&b, 1.0, 0.0, &go).is_ok());
    }
}
