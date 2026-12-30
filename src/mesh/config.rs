//! Mesh settings: the `REVERB_SCALING` peer list, timings and sizes. Pure; nothing here reads the environment or DNS.

use super::keys::{MeshKey, keys_from};
use std::net::Ipv6Addr;
use std::time::Duration;

/// One `REVERB_SCALING` entry: a host (name or IP, kept as text) and a port.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct PeerEntry {
    pub host: String,
    pub port: u16,
}

/// Parse a comma-separated list of `host`, `host:port`, `[v6]`, `[v6]:port` or bare `v6` entries.
pub(crate) fn parse_scaling(list: &str, default_port: u16) -> Result<Vec<PeerEntry>, String> {
    list.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(|entry| parse_entry(entry, default_port))
        .collect()
}

fn parse_entry(entry: &str, default_port: u16) -> Result<PeerEntry, String> {
    let bad = |why: &str| format!("bad REVERB_SCALING entry \"{entry}\": {why}");
    let (host, port) = if let Some(rest) = entry.strip_prefix('[') {
        let (host, after) = rest.split_once(']').ok_or_else(|| bad("missing ]"))?;
        host.parse::<Ipv6Addr>()
            .map_err(|_| bad("not an IPv6 address inside [ ]"))?;
        match after {
            "" => (host, None),
            _ => (
                host,
                Some(after.strip_prefix(':').ok_or_else(|| bad("expected :port after ]"))?),
            ),
        }
    } else if entry.matches(':').count() > 1 {
        // A bare IPv6 address has no port...
        entry
            .parse::<Ipv6Addr>()
            .map_err(|_| bad("several colons, but not an IPv6 address; write [v6]:port for a port"))?;
        (entry, None)
    } else {
        match entry.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (entry, None),
        }
    };
    if host.is_empty() {
        return Err(bad("missing host"));
    }
    let port = match port {
        Some(port) => port
            .parse::<u16>()
            .ok()
            .filter(|port| *port != 0)
            .ok_or_else(|| bad("invalid port"))?,
        None => default_port,
    };
    Ok(PeerEntry {
        host: host.to_owned(),
        port,
    })
}

/// Every interval and deadline the mesh uses.
#[derive(Clone, Debug)]
pub(crate) struct Timing {
    pub resolve_every: Duration,
    pub ask_timeout: Duration,
    pub ping_every: Duration,
    pub liveness_timeout: Duration,
    pub crash_grace: Duration,
    pub bye_grace: Duration,
    pub ready_after: Duration,
    pub dial_timeout: Duration,
    pub handshake_timeout: Duration,
    pub backoff_min: Duration,
    pub backoff_max: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Timing {
            resolve_every: Duration::from_secs(30),
            ask_timeout: Duration::from_secs(1),
            ping_every: Duration::from_secs(3),
            liveness_timeout: Duration::from_secs(10),
            crash_grace: Duration::from_secs(10),
            bye_grace: Duration::from_secs(5),
            ready_after: Duration::from_secs(2),
            dial_timeout: Duration::from_secs(2),
            handshake_timeout: Duration::from_secs(5),
            backoff_min: Duration::from_millis(250),
            backoff_max: Duration::from_secs(10),
        }
    }
}

impl Timing {
    /// Short timings for tests.
    #[cfg(test)]
    pub(crate) fn fast() -> Timing {
        Timing {
            resolve_every: Duration::from_millis(200),
            ask_timeout: Duration::from_millis(300),
            ping_every: Duration::from_millis(100),
            liveness_timeout: Duration::from_millis(600),
            crash_grace: Duration::from_millis(500),
            bye_grace: Duration::from_millis(800),
            ready_after: Duration::from_secs(1),
            dial_timeout: Duration::from_millis(300),
            handshake_timeout: Duration::from_millis(500),
            backoff_min: Duration::from_millis(50),
            backoff_max: Duration::from_millis(200),
        }
    }
}

/// Everything a server instance needs to join the mesh.
#[derive(Clone, Debug)]
pub(crate) struct MeshSettings {
    pub peers: Vec<PeerEntry>,
    pub keys: Vec<MeshKey>,
    pub timing: Timing,
    pub queue_capacity: usize,
    /// About how large a presence snapshot's or an answer's parts are.
    pub chunk_bytes: usize,
}

impl MeshSettings {
    pub(crate) fn new(peers: Vec<PeerEntry>, keys: Vec<MeshKey>) -> Self {
        MeshSettings {
            peers,
            keys,
            timing: Timing::default(),
            queue_capacity: 8192,
            chunk_bytes: 32 * 1024,
        }
    }
}

/// `Ok(None)` when scaling is unset or blank (a single server).
pub(crate) fn from_env(
    scaling: Option<&str>,
    default_port: u16,
    app_key: Option<&str>,
    previous_keys: &[String],
) -> Result<Option<MeshSettings>, String> {
    let Some(scaling) = scaling.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let app_key = app_key
        .filter(|key| !key.trim().is_empty())
        .ok_or("scaling across servers needs APP_KEY, which every server shares")?;
    let peers = parse_scaling(scaling, default_port)?;
    Ok(Some(MeshSettings::new(peers, keys_from(app_key, previous_keys))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(host: &str, port: u16) -> PeerEntry {
        PeerEntry {
            host: host.into(),
            port,
        }
    }

    #[test]
    fn parses_hosts_ports_and_names() {
        assert_eq!(
            parse_scaling("10.0.0.10, 10.0.0.11:9000,reverb.internal", 8080).unwrap(),
            vec![
                entry("10.0.0.10", 8080),
                entry("10.0.0.11", 9000),
                entry("reverb.internal", 8080)
            ]
        );
    }

    #[test]
    fn skips_empty_entries() {
        assert_eq!(parse_scaling(" ,a,,", 8080).unwrap(), vec![entry("a", 8080)]);
    }

    #[test]
    fn parses_ipv6_with_and_without_ports() {
        assert_eq!(
            parse_scaling("[fd00::1]:8081,fd00::2,[fd00::3]", 8080).unwrap(),
            vec![entry("fd00::1", 8081), entry("fd00::2", 8080), entry("fd00::3", 8080)]
        );
    }

    #[test]
    fn rejects_bad_ports_naming_the_entry() {
        let error = parse_scaling("a:99999", 8080).unwrap_err();
        assert!(error.contains("a:99999"), "{error}");
        assert!(parse_scaling("a:", 8080).is_err());
        assert!(parse_scaling("[fd00::1", 8080).is_err());
    }

    #[test]
    fn rejects_entries_that_arent_ipv6_with_several_colons_and_port_zero() {
        for bad in ["a:b:c", "host:80:90", "[a:b:c]", "[host]:80", "a:0", "[fd00::1]:0"] {
            let error = parse_scaling(bad, 8080).unwrap_err();
            assert!(error.contains(bad), "{error}");
        }
    }

    #[test]
    fn scaling_off_when_unset_or_blank_and_needs_app_key_when_on() {
        assert!(from_env(None, 8080, None, &[]).unwrap().is_none());
        assert!(from_env(Some("  "), 8080, None, &[]).unwrap().is_none());
        assert!(from_env(Some("a"), 8080, None, &[]).unwrap_err().contains("APP_KEY"));
        let settings = from_env(Some("a"), 8080, Some("base64:k1"), &["base64:k0".into(), "".into()])
            .unwrap()
            .unwrap();
        assert_eq!(settings.keys.len(), 2); // empty previous keys are dropped
    }
}
