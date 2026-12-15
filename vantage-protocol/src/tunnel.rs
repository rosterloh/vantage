//! Byte tunnels carried over WebRTC data channels. The operator opens a reliable,
//! ordered channel labelled `tunnel:<name>` and the robot bridges it to the TCP
//! target it has configured for `<name>`. The channel itself carries raw TCP bytes
//! — no framing — so one channel is exactly one TCP connection and a channel close
//! is EOF.
//!
//! [`SSH_LABEL`] (`ssh`) predates named tunnels and is an alias for `tunnel:ssh`.

/// Label of an operator-created SSH tunnel data channel; same as `tunnel:ssh`.
pub const SSH_LABEL: &str = "ssh";

/// Capability tag a robot advertises in `RobotInfo::capabilities` when it accepts
/// SSH tunnels. Kept alongside `tunnel:ssh` for clients that predate named tunnels.
pub const SSH_CAPABILITY: &str = "ssh";

/// Prefix of a named tunnel's channel label and capability tag.
pub const TUNNEL_PREFIX: &str = "tunnel:";

/// Data channel label for the tunnel `name`.
pub fn tunnel_label(name: &str) -> String {
    format!("{TUNNEL_PREFIX}{name}")
}

/// Capability tag a robot advertises for each tunnel it accepts.
pub fn tunnel_capability(name: &str) -> String {
    tunnel_label(name)
}

/// The tunnel a channel label asks for: `tunnel:<name>` gives `<name>`, and the
/// legacy `ssh` label gives `ssh`. `None` for any other label or an invalid name.
pub fn tunnel_name(label: &str) -> Option<&str> {
    if label == SSH_LABEL {
        return Some(SSH_LABEL);
    }
    label
        .strip_prefix(TUNNEL_PREFIX)
        .filter(|n| is_valid_tunnel_name(n))
}

/// Tunnel names are non-empty and use only `a-z`, `0-9`, `-` and `_`.
pub fn is_valid_tunnel_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_parse_to_tunnel_names() {
        assert_eq!(tunnel_name("tunnel:foxglove"), Some("foxglove"));
        assert_eq!(tunnel_name("tunnel:web_ui-2"), Some("web_ui-2"));
        assert_eq!(tunnel_name("tunnel:ssh"), Some("ssh"));
        // The legacy label is an alias for tunnel:ssh.
        assert_eq!(tunnel_name("ssh"), Some("ssh"));
    }

    #[test]
    fn other_labels_are_not_tunnels() {
        for label in [
            "",
            "tunnel:",
            "tunnel:Foxglove",
            "tunnel:a b",
            "tunnel:a:b",
            "tunnel:../x",
            "foxglove",
            "telemetry",
            "control",
            "SSH",
            " tunnel:ssh",
        ] {
            assert_eq!(tunnel_name(label), None, "{label:?}");
        }
    }

    #[test]
    fn label_and_capability_round_trip() {
        assert_eq!(tunnel_label("web"), "tunnel:web");
        assert_eq!(tunnel_capability("web"), "tunnel:web");
        assert_eq!(tunnel_name(&tunnel_label("web")), Some("web"));
    }
}
