//! TURN relay credentials, handed to robots only (#69). One relay candidate per
//! connection is enough, so operators get STUN only and never hold a relay
//! credential.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use sha1::Sha1;
use vantage_protocol::signalling::IceServer;

/// Lifetime of minted credentials; robots refresh at half of it.
pub const TURN_TTL: Duration = Duration::from_secs(3600);

#[derive(Clone)]
pub enum TurnAuth {
    /// coturn `static-auth-secret` (`use-auth-secret`): mint time-limited
    /// credentials per request (TURN REST API).
    Secret(String),
    /// Long-lived pair (metered.ca dashboard, coturn `user=`).
    Static {
        username: Option<String>,
        credential: Option<String>,
    },
}

#[derive(Clone)]
pub struct Turn {
    pub url: String,
    pub auth: TurnAuth,
}

impl Turn {
    /// `VANTAGE_TURN_URL` plus `VANTAGE_TURN_SECRET`, or else the static
    /// `VANTAGE_TURN_USER`/`VANTAGE_TURN_PASS`.
    pub fn from_env() -> Option<Self> {
        let url = std::env::var("VANTAGE_TURN_URL").ok()?;
        let auth = match std::env::var("VANTAGE_TURN_SECRET") {
            Ok(secret) if !secret.is_empty() => TurnAuth::Secret(secret),
            _ => TurnAuth::Static {
                username: std::env::var("VANTAGE_TURN_USER").ok(),
                credential: std::env::var("VANTAGE_TURN_PASS").ok(),
            },
        };
        Some(Self { url, auth })
    }

    /// The relay entry for `robot`, valid for `TURN_TTL` from `now` when minted.
    pub fn ice_server(&self, robot: &str, now: SystemTime) -> IceServer {
        let (username, credential) = match &self.auth {
            TurnAuth::Secret(secret) => {
                let expiry = now.duration_since(UNIX_EPOCH).unwrap_or_default() + TURN_TTL;
                let (u, c) = rest_credential(secret, expiry.as_secs(), robot);
                (Some(u), Some(c))
            }
            TurnAuth::Static {
                username,
                credential,
            } => (username.clone(), credential.clone()),
        };
        IceServer {
            urls: vec![self.url.clone()],
            username,
            credential,
        }
    }
}

/// TURN REST API credential: `username = "<expiry>:<robot>"`,
/// `credential = base64(HMAC-SHA1(secret, username))`.
fn rest_credential(secret: &str, expiry_unix: u64, robot: &str) -> (String, String) {
    let username = format!("{expiry_unix}:{robot}");
    let mut mac =
        Hmac::<Sha1>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(username.as_bytes());
    let credential = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
    (username, credential)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rest_credential_matches_coturn_scheme() {
        // Reference: python3 hmac.new(b"north", b"1700003600:robot-1", sha1), base64.
        assert_eq!(
            rest_credential("north", 1_700_003_600, "robot-1"),
            (
                "1700003600:robot-1".to_string(),
                "5oM3nbL/P81Cv1qSeh/WB153Ff0=".to_string()
            )
        );
    }

    #[test]
    fn minted_credentials_expire_after_the_ttl() {
        let turn = Turn {
            url: "turn:relay.example:3478".into(),
            auth: TurnAuth::Secret("north".into()),
        };
        let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let ice = turn.ice_server("robot-1", now);
        assert_eq!(ice.username.as_deref(), Some("1700003600:robot-1"));
        assert_eq!(
            ice.credential.as_deref(),
            Some("5oM3nbL/P81Cv1qSeh/WB153Ff0=")
        );
    }
}
