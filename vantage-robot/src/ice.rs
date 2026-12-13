//! ICE servers from the coordinator, and when to refresh their TURN credentials.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use vantage_protocol::RobotId;
use vantage_protocol::signalling::IceServer;

/// Fetch STUN plus this robot's TURN relay (only robots are offered one).
pub async fn fetch_ice(
    coord: &str,
    token: Option<&str>,
    robot: &RobotId,
) -> Result<Vec<IceServer>> {
    let http = coord.replacen("ws", "http", 1); // ws://host -> http://host, wss:// -> https://
    let mut url = reqwest::Url::parse(&format!("{http}/ice"))?;
    url.query_pairs_mut().append_pair("robot", &robot.0);
    let mut req = reqwest::Client::new().get(url);
    if let Some(t) = token {
        req = req.bearer_auth(t);
    }
    let servers = req
        .send()
        .await?
        .error_for_status()?
        .json::<Vec<IceServer>>()
        .await?;
    Ok(servers)
}

/// Retry interval after a failed fetch.
pub const RETRY: Duration = Duration::from_secs(30);

/// Half the remaining lifetime of the soonest-expiring minted TURN credential
/// (username `<expiry unix secs>:<robot>`); `None` when nothing expires.
/// Clamped, because the expiry comes from the coordinator's clock: a robot clock
/// far ahead would otherwise refetch in a tight loop, far behind never refetch.
pub fn refresh_after(ice: &[IceServer], now: SystemTime) -> Option<Duration> {
    let expiry = ice
        .iter()
        .filter_map(|s| {
            s.username
                .as_deref()?
                .split_once(':')?
                .0
                .parse::<u64>()
                .ok()
        })
        .min()?;
    let now = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    // Max is half the coordinator's 1 h TTL.
    Some(
        Duration::from_secs(expiry.saturating_sub(now) / 2).clamp(RETRY, Duration::from_secs(1800)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turn(username: &str) -> IceServer {
        IceServer {
            urls: vec!["turn:relay.example:3478".into()],
            username: Some(username.into()),
            credential: Some("x".into()),
        }
    }

    #[test]
    fn refreshes_at_half_the_remaining_lifetime() {
        let now = UNIX_EPOCH + Duration::from_secs(1_000);
        assert_eq!(
            refresh_after(&[turn("3400:robot-1")], now),
            Some(Duration::from_secs(1_200))
        );
        // Robot clock ahead of the coordinator: already "expired", but no tight loop.
        assert_eq!(refresh_after(&[turn("500:r")], now), Some(RETRY));
        // Robot clock far behind: still refreshed within the TTL.
        assert_eq!(
            refresh_after(&[turn("99999999:r")], now),
            Some(Duration::from_secs(1_800))
        );
    }

    #[test]
    fn static_or_missing_credentials_never_refresh() {
        let now = UNIX_EPOCH;
        assert_eq!(
            refresh_after(&vantage_protocol::signalling::default_ice(), now),
            None
        );
        assert_eq!(refresh_after(&[turn("vantage")], now), None);
    }
}
