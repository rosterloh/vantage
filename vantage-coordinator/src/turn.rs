//! TURN credentials, handed to robots only. One relay candidate is enough for a
//! connection, so operators get STUN only and never hold a relay credential.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use vantage_protocol::RobotId;
use vantage_protocol::signalling::IceServer;

/// Default lifetime of minted credentials.
pub const DEFAULT_TTL: Duration = Duration::from_secs(3600);

pub enum TurnCreds {
    /// Long-lived pair (metered.ca dashboard, coturn `user=`).
    Static {
        username: String,
        credential: String,
    },
    /// TURN REST API (coturn `use-auth-secret`): credentials expire after `ttl`.
    Ephemeral { secret: String, ttl: Duration },
}

pub struct Turn {
    pub url: String,
    pub creds: TurnCreds,
}

impl Turn {
    /// `VANTAGE_TURN_URL` plus either `VANTAGE_TURN_SECRET` (minted credentials,
    /// `VANTAGE_TURN_TTL_SECS`) or `VANTAGE_TURN_USER`/`VANTAGE_TURN_PASS`.
    pub fn from_env() -> Option<Self> {
        let url = std::env::var("VANTAGE_TURN_URL").ok()?;
        let var = |k| std::env::var(k).ok().filter(|v: &String| !v.is_empty());
        let creds = if let Some(secret) = var("VANTAGE_TURN_SECRET") {
            let ttl = var("VANTAGE_TURN_TTL_SECS")
                .and_then(|s| s.parse().ok())
                .map(Duration::from_secs)
                .unwrap_or(DEFAULT_TTL);
            TurnCreds::Ephemeral { secret, ttl }
        } else {
            TurnCreds::Static {
                username: var("VANTAGE_TURN_USER").unwrap_or_default(),
                credential: var("VANTAGE_TURN_PASS").unwrap_or_default(),
            }
        };
        Some(Self { url, creds })
    }

    /// The TURN entry for `robot`, minted fresh for ephemeral credentials.
    pub fn ice_server(&self, robot: &RobotId, now: SystemTime) -> IceServer {
        let (username, credential) = match &self.creds {
            TurnCreds::Static {
                username,
                credential,
            } => (username.clone(), credential.clone()),
            TurnCreds::Ephemeral { secret, ttl } => mint(secret, robot, now + *ttl),
        };
        IceServer {
            urls: vec![self.url.clone()],
            username: Some(username),
            credential: Some(credential),
        }
    }
}

/// TURN REST API credentials: `username = <expiry unix secs>:<robot>`,
/// `credential = base64(HMAC-SHA1(secret, username))`.
pub fn mint(secret: &str, robot: &RobotId, expires: SystemTime) -> (String, String) {
    let expiry = expires
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let username = format!("{expiry}:{}", robot.0);
    let mut mac =
        Hmac::<sha1::Sha1>::new_from_slice(secret.as_bytes()).expect("HMAC takes any key length");
    mac.update(username.as_bytes());
    let credential = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
    (username, credential)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mint_matches_turn_rest_api() {
        let expires = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let (user, pass) = mint("secret", &RobotId("robot-1".into()), expires);
        assert_eq!(user, "1700000000:robot-1");
        // python: base64(hmac.new(b"secret", user, sha1).digest())
        assert_eq!(pass, "TYwiChgeN3xHBt1j+/nvLexUaoc=");
    }

    #[test]
    fn ephemeral_entry_expires_after_ttl() {
        let turn = Turn {
            url: "turn:relay:3478".into(),
            creds: TurnCreds::Ephemeral {
                secret: "s".into(),
                ttl: Duration::from_secs(600),
            },
        };
        let now = UNIX_EPOCH + Duration::from_secs(1000);
        let e = turn.ice_server(&RobotId("r".into()), now);
        assert_eq!(e.username.as_deref(), Some("1600:r"));
    }
}
