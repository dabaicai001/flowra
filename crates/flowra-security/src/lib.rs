//! P03 security primitives shared by Flowra processes and the operator CLI.
//!
//! This crate deliberately contains no implicit development fallback:
//! deployment mode validation is explicit, loopback listeners are accepted
//! only in `development` mode, and production endpoints require an explicit
//! non-loopback address with TLS credentials configured by the caller.

pub mod cli;
pub mod pki;
pub mod transport;
pub mod vault;

use serde::{Deserialize, Serialize};
use std::net::{IpAddr, SocketAddr};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Development,
    #[default]
    Production,
}

impl Mode {
    pub fn is_production(self) -> bool {
        self == Self::Production
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Development => "development",
            Self::Production => "production",
        }
    }
}

/// Validate a server bind address. Production permits wildcard binds only
/// when a concrete advertised address is supplied separately, and permits
/// non-loopback concrete addresses with a fixed port. Development is
/// intentionally limited to loopback so a mislabelled dev config cannot
/// expose plaintext listeners on an external interface.
pub fn validate_listen(
    address: SocketAddr,
    mode: Mode,
    advertised: Option<SocketAddr>,
) -> Result<(), String> {
    if address.port() == 0 && mode == Mode::Production {
        return Err("production listen port must be non-zero".into());
    }
    if address.ip().is_multicast() {
        return Err("multicast listen address is not allowed".into());
    }
    if address.ip().is_unspecified() && mode == Mode::Production && advertised.is_none() {
        return Err("wildcard production listen requires an explicit advertise address".into());
    }
    if address.ip().is_loopback() {
        if mode == Mode::Production {
            return Err("loopback listen is only allowed in explicit development mode".into());
        }
    } else if mode == Mode::Development {
        return Err("development listen must use a loopback address".into());
    }
    if let Some(advertised) = advertised {
        validate_connect(advertised, mode)?;
        if advertised.port() == 0 {
            return Err("advertise port must be non-zero".into());
        }
    }
    Ok(())
}

/// Validate a client/destination address.
pub fn validate_connect(address: SocketAddr, mode: Mode) -> Result<(), String> {
    if address.port() == 0 {
        return Err("connect address port must be non-zero".into());
    }
    let ip = address.ip();
    if ip.is_unspecified() || ip.is_multicast() {
        return Err("connect address must be a concrete unicast address".into());
    }
    match mode {
        Mode::Development if !ip.is_loopback() => {
            Err("development connect address must be loopback".into())
        }
        Mode::Production if ip.is_loopback() => {
            Err("loopback connect address is only allowed in explicit development mode".into())
        }
        _ => Ok(()),
    }
}

/// Validate a remote database host name (not a socket address). Loopback
/// literals are reserved for development fixtures; production accepts a
/// bounded non-empty DNS name or a concrete non-loopback IP literal.
pub fn validate_remote_host(
    host: &str,
    mode: Mode,
    allow_loopback_fixture: bool,
) -> Result<(), String> {
    if host.is_empty() || host.len() > 253 || !host.is_ascii() {
        return Err("remote host must be a bounded ASCII hostname".into());
    }
    if host.starts_with('-') || host.ends_with('-') || host.contains("://") {
        return Err("remote host is not a valid hostname".into());
    }
    let ip: Option<IpAddr> = host.parse().ok();
    let loopback = match ip {
        Some(ip) => ip.is_loopback(),
        None => host.eq_ignore_ascii_case("localhost"),
    };
    if loopback && !(mode == Mode::Development && allow_loopback_fixture) {
        return Err("loopback database host requires explicit development fixture mode".into());
    }
    if mode == Mode::Production && ip.is_some_and(|ip| ip.is_unspecified() || ip.is_multicast()) {
        return Err("production database host must be a concrete unicast address".into());
    }
    if ip.is_none() {
        let valid = host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-' || b == b'_');
        if !valid {
            return Err("remote host contains invalid characters".into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn production_rejects_loopback_and_requires_nonzero_fixed_ports() {
        let loopback: SocketAddr = "127.0.0.1:9751".parse().unwrap();
        let remote: SocketAddr = "192.0.2.10:9751".parse().unwrap();
        assert!(validate_listen(loopback, Mode::Production, None).is_err());
        assert!(validate_listen(remote, Mode::Production, None).is_ok());
        assert!(validate_connect(loopback, Mode::Production).is_err());
        assert!(validate_connect(remote, Mode::Production).is_ok());
        assert!(validate_listen("0.0.0.0:9751".parse().unwrap(), Mode::Production, None).is_err());
        assert!(
            validate_listen(
                "0.0.0.0:9751".parse().unwrap(),
                Mode::Production,
                Some(remote)
            )
            .is_ok()
        );
        assert!(validate_listen("0.0.0.0:0".parse().unwrap(), Mode::Development, None).is_err());
        assert!(validate_listen("127.0.0.1:0".parse().unwrap(), Mode::Development, None).is_ok());
        assert!(validate_connect("10.0.0.2:0".parse().unwrap(), Mode::Development).is_err());
    }

    #[test]
    fn development_is_loopback_only_and_production_remote_host_rules_are_strict() {
        let remote: SocketAddr = "192.0.2.10:9751".parse().unwrap();
        assert!(validate_connect(remote, Mode::Development).is_err());
        assert!(validate_listen(remote, Mode::Development, None).is_err());
        assert!(validate_remote_host("mysql.internal", Mode::Production, true).is_ok());
        assert!(validate_remote_host("127.0.0.1", Mode::Production, true).is_err());
        assert!(validate_remote_host("127.0.0.1", Mode::Development, false).is_err());
        assert!(validate_remote_host("127.0.0.1", Mode::Development, true).is_ok());
        assert!(validate_remote_host("0.0.0.0", Mode::Production, true).is_err());
        assert!(validate_remote_host("bad host", Mode::Production, true).is_err());
    }
}
