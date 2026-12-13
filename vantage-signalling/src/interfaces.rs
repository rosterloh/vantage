//! `VANTAGE_INTERFACES`: the local addresses ICE and mDNS may advertise.
//!
//! By default both advertise every interface, including docker0, VPN and
//! link-local ones, so a peer on another host can try an address it cannot reach.

use std::net::IpAddr;

use anyhow::{Context, Result};

pub const ENV: &str = "VANTAGE_INTERFACES";

/// Addresses from `VANTAGE_INTERFACES` (comma-separated IPs). Empty when unset,
/// which means every interface.
pub fn from_env() -> Result<Vec<IpAddr>> {
    parse(&std::env::var(ENV).unwrap_or_default())
}

fn parse(value: &str) -> Result<Vec<IpAddr>> {
    value
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            s.parse()
                .with_context(|| format!("{ENV}: '{s}' is not an IP address"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_comma_separated_addresses() {
        assert!(parse("").unwrap().is_empty());
        let addrs = parse(" 192.168.1.10, fe80::1 ,").unwrap();
        assert_eq!(
            addrs,
            [
                "192.168.1.10".parse::<IpAddr>().unwrap(),
                "fe80::1".parse().unwrap()
            ]
        );
        assert!(parse("eth0").is_err());
    }
}
