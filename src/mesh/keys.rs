//! The mesh's authentication keys, derived from `APP_KEY` (and `APP_PREVIOUS_KEYS`); the app key itself never signs
//! anything or goes on the wire.

use crate::crypt::hmac::{sign, verify};
use std::fmt;

/// A key derived from an app key.
#[derive(Clone)]
pub(crate) struct MeshKey {
    secret: String,
    fingerprint: String,
}

impl MeshKey {
    /// Derive from the app key string exactly as configured (no trimming, no base64 decoding).
    pub(crate) fn derive(app_key: &str) -> MeshKey {
        let secret = sign(app_key.as_bytes(), ["reverb-mesh v1"]);
        let fingerprint = sign(secret.as_bytes(), ["reverb-mesh fingerprint v1"])[..16].to_owned();
        MeshKey { secret, fingerprint }
    }

    pub(crate) fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    /// A proof of holding this key, bound to the role, both nodes and both nonces.
    pub(crate) fn prove(&self, role: Role, transcript: &Transcript) -> String {
        sign(self.secret.as_bytes(), Self::message(role, transcript))
    }

    /// Checks a peer's proof in constant time.
    pub(crate) fn verify(&self, role: Role, transcript: &Transcript, proof: &str) -> bool {
        verify(self.secret.as_bytes(), Self::message(role, transcript), proof)
    }

    fn message<'a>(role: Role, t: &Transcript<'a>) -> [&'a str; 10] {
        let role = match role {
            Role::Dialer => "dialer",
            Role::Listener => "listener",
        };
        [
            "reverb-mesh proof v1\n",
            role,
            "\n",
            t.dialer,
            "\n",
            t.listener,
            "\n",
            t.dialer_nonce,
            "\n",
            t.listener_nonce,
        ]
    }
}

impl fmt::Debug for MeshKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MeshKey({})", self.fingerprint)
    }
}

/// Our keys: the current one first, then the previous ones in order, blanks skipped.
pub(crate) fn keys_from(app_key: &str, previous: &[String]) -> Vec<MeshKey> {
    std::iter::once(app_key)
        .chain(previous.iter().map(String::as_str))
        .filter(|key| !key.trim().is_empty())
        .map(MeshKey::derive)
        .collect()
}

/// The first of our keys whose fingerprint the peer also lists.
pub(crate) fn choose_key<'a>(ours: &'a [MeshKey], theirs: &[String]) -> Option<&'a MeshKey> {
    ours.iter()
        .find(|key| theirs.iter().any(|fingerprint| fingerprint == key.fingerprint()))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    Dialer,
    Listener,
}

/// What a proof covers: both node IDs and both nonces.
pub(crate) struct Transcript<'a> {
    pub dialer: &'a str,
    pub listener: &'a str,
    pub dialer_nonce: &'a str,
    pub listener_nonce: &'a str,
}

/// Identifies the set of app IDs a node serves, independent of order.
pub(crate) fn apps_fingerprint<'a>(ids: impl IntoIterator<Item = &'a str>) -> String {
    let mut ids: Vec<&str> = ids.into_iter().collect();
    ids.sort_unstable();
    sign(b"reverb-mesh apps v1", [ids.join("\n")])[..16].to_owned()
}

/// A fresh random nonce, 32 hex characters.
pub(crate) fn nonce() -> String {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("the operating system's random number generator is unavailable");
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derived_keys_never_equal_or_reveal_the_app_key() {
        let key = MeshKey::derive("base64:abc");
        assert_ne!(key.secret, "base64:abc");
        assert_eq!(key.fingerprint().len(), 16);
        assert!(!format!("{key:?}").contains(&key.secret));
    }

    #[test]
    fn rotation_finds_a_shared_key_in_both_directions() {
        let upgraded = keys_from("new", &["old".into()]);
        let not_yet = keys_from("old", &[]);
        let fps = |keys: &[MeshKey]| keys.iter().map(|k| k.fingerprint().to_owned()).collect::<Vec<_>>();
        assert_eq!(
            choose_key(&upgraded, &fps(&not_yet)).unwrap().fingerprint(),
            not_yet[0].fingerprint()
        );
        assert_eq!(
            choose_key(&not_yet, &fps(&upgraded)).unwrap().fingerprint(),
            not_yet[0].fingerprint()
        );
        assert!(choose_key(&keys_from("other", &[]), &fps(&upgraded)).is_none());
    }

    #[test]
    fn proofs_bind_role_nodes_and_nonces() {
        let key = MeshKey::derive("k");
        let t = Transcript {
            dialer: "a",
            listener: "b",
            dialer_nonce: "1",
            listener_nonce: "2",
        };
        let proof = key.prove(Role::Dialer, &t);
        assert!(key.verify(Role::Dialer, &t, &proof));
        assert!(!key.verify(Role::Listener, &t, &proof));
        assert!(!key.verify(
            Role::Dialer,
            &Transcript {
                listener_nonce: "3",
                ..t
            },
            &proof
        ));
        assert!(!MeshKey::derive("other").verify(Role::Dialer, &t, &proof));
    }

    #[test]
    fn apps_fingerprint_ignores_order() {
        assert_eq!(apps_fingerprint(["a", "b"]), apps_fingerprint(["b", "a"]));
        assert_ne!(apps_fingerprint(["a"]), apps_fingerprint(["a", "b"]));
    }

    #[test]
    fn nonces_are_32_hex_chars_and_differ() {
        let (a, b) = (nonce(), nonce());
        assert_eq!(a.len(), 32);
        assert!(a.bytes().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(a, b);
    }
}
