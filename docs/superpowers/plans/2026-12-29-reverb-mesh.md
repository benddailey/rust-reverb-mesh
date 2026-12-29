# reverb-mesh Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A `reverb-mesh` crate whose `reverb:start` runs the Laravel for Rust Reverb server so that several copies, listed in `REVERB_SCALING`, act as one cluster by talking to each other directly, with no broker.

**Architecture:** Fork the framework's `crates/reverb` (0.7.0) into `src/server/` with its structure intact, and add `src/mesh/`: peers link over a WebSocket route `/_mesh` on the normal Reverb listener, authenticate with a key derived from `APP_KEY`, and exchange JSON envelopes (deliver, presence delta/snapshot, terminate, ask/answer, bye). The server keeps each server's local state as upstream does; a channel additionally holds the presence members of other nodes, and the HTTP API gathers the other counts from peers with a short timeout.

**Tech Stack:** Rust 2024 (rust-version 1.99), `laravel-rust` 0.7 + internal crates `laravel-rust-core`, `laravel-rust-console`, `laravel-rust-reverb` 0.7, axum 0.8 (ws), tokio, tokio-tungstenite 0.29 (peer dialing), rustls 0.23 / tokio-rustls 0.26, serde_json.

**Spec:** `docs/superpowers/specs/2026-12-29-reverb-mesh-design.md`

**Upstream source to fork:** `~/projects/rust-framework/crates/reverb` at tag `v0.7.0` (`git -C ~/projects/rust-framework diff --stat v0.7.0 -- crates/reverb` is empty, so the working tree is that tag).

## Global Constraints

- Depend on `laravel-rust = "0.7"` (as `laravel`, `default-features = false`) and on the internal crates with caret ranges: `laravel_core = { package = "laravel-rust-core", version = "0.7" }`, `laravel_console = { package = "laravel-rust-console", version = "0.7" }`, `laravel_reverb = { package = "laravel-rust-reverb", version = "0.7" }`. Never path or git dependencies.
- The fork uses `laravel_reverb::reverb::Front` and `laravel_reverb::reverb::front()` themselves; it never defines its own `Front`.
- The framework's command macro expands to `::laravel::console::…`, so the facade dependency must be named `laravel`. Do not write `extern crate self as laravel`.
- Forked files keep upstream's structure, names and comments; mesh additions are marked and kept in new files where possible, so upstream fixes can be carried over.
- Keep the framework's MIT notice: `LICENSE-UPSTREAM.md` holds upstream's `LICENSE.md` verbatim ("Copyright (c) Laravel Holdings Inc."); the crate's own license is MIT in `LICENSE.md`; `Cargo.toml` `license = "MIT"`.
- Crate name `reverb-mesh`; no name that imitates `laravel-rust-*`. Confirm the name is free on crates.io before any publish (not part of this plan).
- With `REVERB_SCALING` unset or empty, `reverb:start` behaves exactly like the framework's (same flags `--host`, `--port`, `--path`, `--debug`, same output, `/ready` answers 200 once listening).
- Peers authenticate with keys derived from `APP_KEY` and `APP_PREVIOUS_KEYS`; never `REVERB_APP_KEY`, never `APP_KEY` itself on the wire or as an HMAC key for the wire.
- Mesh settings and the node ID are passed into each server instance; nothing under `src/server` or `src/mesh` reads `config()` or the environment except `src/server/commands.rs`.
- Nothing on a publish, delivery or API path waits unboundedly on a peer: sends are `try_send` into a bounded queue; questions have a timeout.
- Lock order (document it in `src/server/app.rs`'s module doc): app presence gate → channel shard → channel lock → link table. Nothing holding a later lock takes an earlier one.
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

Defaults (spec suggestions, adopted here; all live in `Timing` / `MeshSettings`):

| Setting | Default | Tests (`Timing::fast()`) |
|---|---|---|
| re-resolve interval | 30 s | 200 ms |
| ask timeout (API questions, cache asks) | 1 s | 300 ms |
| link ping interval | 3 s | 100 ms |
| liveness timeout | 10 s | 600 ms |
| crash grace | 10 s | 500 ms |
| bye (reconnect) grace | 5 s | 800 ms |
| readiness deadline | 2 s | 1 s |
| dial timeout (TCP + TLS + WS upgrade) | 2 s | 300 ms |
| handshake timeout | 5 s | 500 ms |
| redial backoff | 250 ms doubling to 10 s | 50 ms doubling to 200 ms |
| link queue capacity | 8192 envelopes | 8192 (tests that need overflow set 64) |
| snapshot chunk size | 32 KiB | 32 KiB (chunk test sets 1 KiB) |

## Review Focus

1. **Path prefix set (`REVERB_SERVER_PATH=/reverb`):** peers must dial `…/reverb/_mesh` and `/ready` must answer at `/reverb/ready`; a cluster with a prefix connects. Test added to Task 7.
2. **TLS on (`REVERB_SERVER_TLS_*` with a certificate whose name isn't the IP):** peers dial `wss://` by IP without verifying names and connect. Test added to Task 7.
3. **IPv6 entries (`[fd00::1]:8080`, bare `fd00::1`):** parse as host + port / host + default port, not as an error or a bogus port. Test added to Task 2.
4. **A server restarted at the same address gets a new node ID:** that must not log the "load balancer listed" warning; only two *live* node IDs behind one address do. Test added to Task 8.
5. **User ID `1` on one server and `"1"` on another:** one member, counted once, removed once, as a single server's `user_key` already treats them. Test added to Task 11.

---

## File Structure

```
Cargo.toml                         crate manifest
LICENSE.md, LICENSE-UPSTREAM.md    MIT (ours) + upstream's MIT notice
README.md                          adoption, REVERB_SCALING, APP_KEY, LB setup, per-server max_connections
.github/workflows/ci.yml           fmt, clippy, test on newest 0.7.x; weekly newer-release check
src/lib.rs                         pub fn register; crate-root re-exports so forked `crate::` paths resolve
src/server/                        the fork of crates/reverb/src/reverb
  mod.rs                           Shared, serve, router (+ /_mesh, /ready), Log/Activity (+ mesh activities)
  api.rs app.rs channel.rs commands.rs connection.rs frame.rs message.rs shards.rs tls.rs tests.rs testdata/
  presence.rs        (new)         other nodes' presence members held by a channel
  cluster_tests.rs   (new, test)   multi-node harness and cluster tests
src/mesh/
  mod.rs                           NodeId, Mesh (node table, link lifecycle, receive dispatch), Peers handle
  config.rs                        REVERB_SCALING parsing, MeshSettings, Timing
  keys.rs                          mesh key derivation, fingerprints, proofs, apps fingerprint
  wire.rs                          Envelope types, protocol version negotiation, snapshot chunking, size limit
  socket.rs                        PeerSocket over axum's and tungstenite's WebSockets
  handshake.rs                     dial/accept handshake
  dialer.rs                        resolution, per-address dial loops, backoff, self, first-round readiness
  gather.rs                        merge rules for peers' answers
examples/app.rs                    minimal app registering reverb_mesh (local cluster + load check)
examples/load_check.rs             load check of one server
docs/local-cluster.md, docs/haproxy.cfg, scripts/local-cluster.sh
```

---

### Task 1: Crate scaffold and server fork, behavior unchanged

**Files:**
- Create: `Cargo.toml`, `LICENSE.md`, `LICENSE-UPSTREAM.md`, `src/lib.rs`, `src/server/*` (copied), `.github/workflows/ci.yml`, `.gitignore` (`/target`)
- Test: `src/server/tests.rs` (upstream's), `src/lib.rs` (`#[cfg(test)] mod tests`)

**Interfaces:**
- Produces: `pub fn reverb_mesh::register(commands: &mut laravel::console::Commands)`; module `crate::server` (private) with upstream's items; crate root re-exports `pub(crate) use laravel_core::*;` and `pub(crate) use laravel_console::console;` so forked `crate::config`, `crate::crypt::hmac`, `crate::tls`, `crate::Result`, `crate::ErrorContext`, `crate::console::{…, trap_stop, ConsoleInternals}` resolve unchanged.

- [ ] **Step 1: Copy the fork.** `cp -r ~/projects/rust-framework/crates/reverb/src/reverb src/server`; copy `crates/reverb/LICENSE.md` to `LICENSE-UPSTREAM.md`. In `src/server/mod.rs` change only: delete the `Front` struct, its impls and `front()`; add `pub(crate) use laravel_reverb::reverb::{Front, front};`; change the module doc's first line to say it is the forked server. In `tests.rs` replace `laravel_facade::` with `laravel::`. Leave everything else byte-identical.

- [ ] **Step 2: Write `Cargo.toml`.** `edition = "2024"`, `rust-version = "1.99"`, `license = "MIT"`, `exclude = ["/src/server/testdata"]`. Dependencies: the four laravel crates per Global Constraints; `axum = { version = "0.8", features = ["ws"] }`, `futures-util = { version = "0.3", default-features = false, features = ["std", "sink"] }`, `getrandom = "0.4"`, `hex = "0.4"`, `indexmap = "2"`, `md-5 = "0.11"`, `rustls = { version = "0.23", default-features = false, features = ["aws_lc_rs", "std"] }`, `serde = { version = "1", features = ["derive"] }`, `serde_json = "1"`, `tokio` (`macros`, `net`, `rt-multi-thread`, `signal`, `sync`, `time`), `tokio-rustls = { version = "0.26", default-features = false }`, `tokio-tungstenite = "0.29"`, `url = "2"`, `libc = "0.2"` (unix). Dev: `laravel = { package = "laravel-rust", version = "0.7", features = ["reverb"] }`, `tokio` with `test-util`, `tower = { version = "0.5", features = ["util"] }`, `reqwest = { version = "0.12", default-features = false, features = ["json"] }`.

- [ ] **Step 3: Write the failing replacement test** in `src/lib.rs`:

```rust
#[tokio::test]
async fn register_replaces_the_frameworks_reverb_start() {
    use laravel::testing::MakesConsoleRequests as _;
    let app = laravel::Application::configure()
        .replace_env(laravel::config::Env::default())
        .with_commands(|commands, _| crate::register(commands))
        .create();
    app.command("reverb:start --help").await
        .assert_successful()
        .assert_output_contains("REVERB_SCALING");
}
```

- [ ] **Step 4: Run** `cargo test --lib register_replaces` — Expected: FAIL to compile (`register` missing) or assertion failure (framework help text).

- [ ] **Step 5: Implement** `src/lib.rs` (`mod server; mod mesh;` — `mesh` empty for now; `pub use server::register;`) and change the doc comment of `Start` in `src/server/commands.rs` to: `/// Start the Reverb server, scaled across the servers listed in REVERB_SCALING.`

- [ ] **Step 6: Run** `cargo test` — Expected: all upstream tests (channel, app, api, frame, tls, connection, tests.rs) and the new test PASS. `cargo clippy --all-targets -- -D warnings` clean.

- [ ] **Step 7: CI.** `.github/workflows/ci.yml` (Gitea Actions also reads this path): on push/PR — `cargo update` (so the newest `laravel-rust` 0.7.x is tested), `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`. Weekly `schedule` job: same steps, plus a step that fails with `laravel-rust <version> is out; release a matching reverb-mesh` when `cargo search laravel-rust --limit 1` reports a version outside `0.7.*`.

- [ ] **Step 8: Commit** `git add -A && git commit -m "feat: fork the framework's Reverb server as reverb-mesh's reverb:start"`

---

### Task 2: Mesh keys, fingerprints and proofs

**Files:**
- Create: `src/mesh/keys.rs`
- Test: same file

**Interfaces:**
- Consumes: `crate::crypt::hmac::{sign, verify}` (hex HMAC-SHA256).
- Produces:
  - `pub(crate) struct MeshKey { secret: String, fingerprint: String }`, `Clone`; `Debug` prints only the fingerprint.
  - `MeshKey::derive(app_key: &str) -> MeshKey`: `secret = sign(app_key.as_bytes(), ["reverb-mesh v1"])`; `fingerprint = sign(secret.as_bytes(), ["reverb-mesh fingerprint v1"])[..16]`. The app key string is used exactly as configured (no trimming, no base64 decoding).
  - `MeshKey::fingerprint(&self) -> &str`
  - `pub(crate) fn keys_from(app_key: &str, previous: &[String]) -> Vec<MeshKey>` — current first, then previous in order, blanks skipped.
  - `pub(crate) fn choose_key<'a>(ours: &'a [MeshKey], theirs: &[String]) -> Option<&'a MeshKey>` — first of ours whose fingerprint is in theirs.
  - `pub(crate) enum Role { Dialer, Listener }`
  - `pub(crate) struct Transcript<'a> { pub dialer: &'a str, pub listener: &'a str, pub dialer_nonce: &'a str, pub listener_nonce: &'a str }`
  - `MeshKey::prove(&self, role: Role, transcript: &Transcript) -> String` = `sign(secret, ["reverb-mesh proof v1\n", role ("dialer"|"listener"), "\n", dialer, "\n", listener, "\n", dialer_nonce, "\n", listener_nonce])`; `MeshKey::verify(&self, role, transcript, proof: &str) -> bool` (constant time via `hmac::verify`).
  - `pub(crate) fn apps_fingerprint<'a>(ids: impl IntoIterator<Item = &'a str>) -> String` = first 16 hex of `sign(b"reverb-mesh apps v1", [sorted ids joined by "\n"])`.
  - `pub(crate) fn nonce() -> String` — 32 hex chars from `getrandom`.

- [ ] **Step 1: Write failing tests:**

```rust
#[test] fn derived_keys_never_equal_or_reveal_the_app_key() {
    let key = MeshKey::derive("base64:abc");
    assert_ne!(key.secret, "base64:abc"); assert_eq!(key.fingerprint().len(), 16);
    assert!(!format!("{key:?}").contains(&key.secret));
}
#[test] fn rotation_finds_a_shared_key_in_both_directions() {
    let upgraded = keys_from("new", &["old".into()]); let not_yet = keys_from("old", &[]);
    let fps = |keys: &[MeshKey]| keys.iter().map(|k| k.fingerprint().to_owned()).collect::<Vec<_>>();
    assert_eq!(choose_key(&upgraded, &fps(&not_yet)).unwrap().fingerprint(), not_yet[0].fingerprint());
    assert_eq!(choose_key(&not_yet, &fps(&upgraded)).unwrap().fingerprint(), not_yet[0].fingerprint());
    assert!(choose_key(&keys_from("other", &[]), &fps(&upgraded)).is_none());
}
#[test] fn proofs_bind_role_nodes_and_nonces() {
    let key = MeshKey::derive("k"); let t = Transcript { dialer: "a", listener: "b", dialer_nonce: "1", listener_nonce: "2" };
    let proof = key.prove(Role::Dialer, &t);
    assert!(key.verify(Role::Dialer, &t, &proof));
    assert!(!key.verify(Role::Listener, &t, &proof));
    assert!(!key.verify(Role::Dialer, &Transcript { listener_nonce: "3", ..t }, &proof));
    assert!(!MeshKey::derive("other").verify(Role::Dialer, &t, &proof));
}
#[test] fn apps_fingerprint_ignores_order() { assert_eq!(apps_fingerprint(["a", "b"]), apps_fingerprint(["b", "a"])); assert_ne!(apps_fingerprint(["a"]), apps_fingerprint(["a", "b"])); }
```

- [ ] **Step 2: Run** `cargo test --lib mesh::keys` — Expected: FAIL.
- [ ] **Step 3: Implement** as specified.
- [ ] **Step 4: Run** `cargo test --lib mesh::keys` — Expected: PASS.
- [ ] **Step 5: Commit** `git commit -am "feat(mesh): derive mesh keys from APP_KEY with fingerprints and proofs"`

---

### Task 3: `REVERB_SCALING` parsing and mesh settings

**Files:**
- Create: `src/mesh/config.rs`
- Test: same file

**Interfaces:**
- Consumes: `MeshKey`, `keys_from` (Task 2).
- Produces:
  - `pub(crate) struct PeerEntry { pub host: String, pub port: u16 }` (`Clone, Debug, PartialEq, Eq`)
  - `pub(crate) fn parse_scaling(list: &str, default_port: u16) -> Result<Vec<PeerEntry>, String>` — error text names the bad entry.
  - `pub(crate) struct Timing { resolve_every, ask_timeout, ping_every, liveness_timeout, crash_grace, bye_grace, ready_after, dial_timeout, handshake_timeout, backoff_min, backoff_max: Duration }` with `Default` (table above) and `#[cfg(test)] fn fast()`.
  - `pub(crate) struct MeshSettings { pub peers: Vec<PeerEntry>, pub keys: Vec<MeshKey>, pub timing: Timing, pub queue_capacity: usize, pub chunk_bytes: usize }` with `fn new(peers: Vec<PeerEntry>, keys: Vec<MeshKey>) -> Self` (defaults 8192, 32 * 1024).
  - `pub(crate) fn from_env(scaling: Option<&str>, default_port: u16, app_key: Option<&str>, previous_keys: &[String]) -> Result<Option<MeshSettings>, String>` — `Ok(None)` when scaling is unset/blank; `Err("scaling across servers needs APP_KEY, which every server shares")` when scaling is set and `app_key` is `None`/blank.

- [ ] **Step 1: Write failing tests:**

```rust
#[test] fn parses_hosts_ports_and_names() {
    assert_eq!(parse_scaling("10.0.0.10, 10.0.0.11:9000,reverb.internal", 8080).unwrap(), vec![
        entry("10.0.0.10", 8080), entry("10.0.0.11", 9000), entry("reverb.internal", 8080)]);
}
#[test] fn skips_empty_entries() { assert_eq!(parse_scaling(" ,a,,", 8080).unwrap(), vec![entry("a", 8080)]); }
#[test] fn parses_ipv6_with_and_without_ports() {          // Review Focus 3
    assert_eq!(parse_scaling("[fd00::1]:8081,fd00::2,[fd00::3]", 8080).unwrap(), vec![
        entry("fd00::1", 8081), entry("fd00::2", 8080), entry("fd00::3", 8080)]);
}
#[test] fn rejects_bad_ports_naming_the_entry() {
    let error = parse_scaling("a:99999", 8080).unwrap_err();
    assert!(error.contains("a:99999"), "{error}");
    assert!(parse_scaling("a:", 8080).is_err());
    assert!(parse_scaling("[fd00::1", 8080).is_err());
}
#[test] fn scaling_off_when_unset_or_blank_and_needs_app_key_when_on() {
    assert!(from_env(None, 8080, None, &[]).unwrap().is_none());
    assert!(from_env(Some("  "), 8080, None, &[]).unwrap().is_none());
    assert!(from_env(Some("a"), 8080, None, &[]).unwrap_err().contains("APP_KEY"));
    let settings = from_env(Some("a"), 8080, Some("base64:k1"), &["base64:k0".into(), "".into()]).unwrap().unwrap();
    assert_eq!(settings.keys.len(), 2);   // empty previous keys are dropped
}
```

- [ ] **Step 2: Run** `cargo test --lib mesh::config` — Expected: FAIL (items missing).
- [ ] **Step 3: Implement** the items above. A host with more than one `:` and no brackets is a bare IPv6 address with no port.
- [ ] **Step 4: Run** `cargo test --lib mesh::config` — Expected: PASS.
- [ ] **Step 5: Commit** `git commit -am "feat(mesh): parse REVERB_SCALING and hold mesh settings"`

---

### Task 4: Wire envelopes, version negotiation, snapshot chunks

**Files:**
- Create: `src/mesh/wire.rs`, `NodeId` in `src/mesh/mod.rs`
- Test: `src/mesh/wire.rs`

**Interfaces:**
- Produces:
  - `pub(crate) struct NodeId(Arc<str>)` — `Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, Display`; `NodeId::random()` (32 hex chars).
  - `pub(crate) const PROTOCOL: (u32, u32) = (1, 1);` (min, max) and `pub(crate) fn negotiate(ours: (u32, u32), theirs: (u32, u32)) -> Option<u32>` = `min(ours.1, theirs.1)` if it is ≥ both mins.
  - `pub(crate) struct Member { pub data: Map<String, Value>, pub at: u64 }` (data is the subscription's `channel_data` object; `at` = ms since UNIX epoch when the user first joined on that node).
  - `pub(crate) struct ChannelMembers { pub channel: String, pub members: Vec<Member> }`
  - `pub(crate) struct Cached { pub frame: String, pub at: u64 }`, `pub(crate) struct Facts { pub subscribers: usize, pub cache: Option<Cached> }` (`Default`)
  - `pub(crate) enum Question { Connections { app: String }, Facts { app: String, prefix: Option<String>, channels: Option<Vec<String>> } }`
  - `pub(crate) enum Reply { Connections { count: usize }, Facts { channels: BTreeMap<String, Facts> } }`
  - `#[serde(tag = "type", rename_all = "snake_case")] pub(crate) enum Envelope` with variants:
    - handshake: `Hello { min: u32, max: u32, node: NodeId, nonce: String, apps: String, keys: Vec<String> }`, `Challenge { version: u32, node: NodeId, nonce: String, apps: String, keys: Vec<String> }`, `Prove { key: String, proof: String }`, `Proven { proof: String }`, `Settled`, `Refuse { reason: String }`
    - mesh: `Deliver { app, channel, frame: String, except: Option<String>, cache: bool, at: u64 }`, `Joined { app, channel, member: Member }`, `Left { app, channel, user_id: Value }`, `Snapshot { app, channels: Vec<ChannelMembers>, last: bool }`, `Terminate { app, user: String }`, `Ask { id: u64, question: Question }`, `Answer { id: u64, reply: Reply }`, `Bye`
    - `#[serde(other)] Unknown`
  - `pub(crate) fn encode(envelope: &Envelope) -> Arc<str>`; `pub(crate) fn decode(text: &str) -> Result<Envelope, serde_json::Error>`
  - `pub(crate) fn snapshot_chunks(app: &str, channels: Vec<ChannelMembers>, max_bytes: usize) -> Vec<Envelope>` — every app yields ≥ 1 envelope, the last has `last: true`; a channel larger than `max_bytes` is split across envelopes (same `channel` repeated); a chunk always carries at least one member.
  - `pub(crate) fn max_message_size(settings: &crate::config::reverb::Reverb) -> usize` = `4 * max(settings.max_request_size, max app max_message_size) + 64 * 1024`.

- [ ] **Step 1: Write failing tests:** `negotiates_the_highest_shared_version` (`negotiate((1,1),(1,2)) == Some(1)`, `negotiate((2,2),(1,1)) == None`, `negotiate((1,2),(1,2)) == Some(2)`); `unknown_types_and_fields_decode` (`decode(r#"{"type":"from_the_future","x":1}"#)` is `Ok(Envelope::Unknown)`; `decode(r#"{"type":"bye","extra":true}"#)` is `Ok(Envelope::Bye)`); `envelopes_round_trip` (each variant `decode(&encode(&e)) == e`, derive `PartialEq`); `large_snapshots_split_and_end_with_last` (3 channels × 200 members with 100-byte info, `max_bytes = 1024`: every encoded chunk ≤ 1024 + one member's size, concatenating members per channel restores the input in order, only the final chunk has `last: true`; an empty input yields exactly one `Snapshot { channels: [], last: true }`).
- [ ] **Step 2: Run** `cargo test --lib mesh::wire` — Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test --lib mesh::wire` — Expected: PASS.
- [ ] **Step 5: Commit** `git commit -am "feat(mesh): define the peer wire format"`

---

### Task 5: Peer sockets and the handshake

**Files:**
- Create: `src/mesh/socket.rs`, `src/mesh/handshake.rs`
- Test: `src/mesh/handshake.rs`

**Interfaces:**
- Consumes: Task 2 keys, Task 4 `Envelope`, `NodeId`, `negotiate`, `PROTOCOL`.
- Produces:
  - `pub(crate) enum Incoming { Text(String), Ping, Pong, Close }`
  - `pub(crate) struct PeerSocket { sink: Pin<Box<dyn Sink<Outgoing, Error = io::Error> + Send>>, stream: Pin<Box<dyn Stream<Item = io::Result<Incoming>> + Send>> }` with `enum Outgoing { Text(Arc<str>), Ping, Close }`; constructors `PeerSocket::from_axum(axum::extract::ws::WebSocket)` and `PeerSocket::from_tungstenite<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(WebSocketStream<S>)`; methods `async fn send(&mut self, envelope: &Envelope) -> io::Result<()>`, `async fn recv_envelope(&mut self) -> io::Result<Option<Envelope>>` (skips pings/pongs, `None` on close), `fn split(self) -> (PeerSink, PeerStream)`.
  - `pub(crate) struct Identity { pub node: NodeId, pub apps: String, pub keys: Vec<MeshKey>, pub protocol: (u32, u32) }`
  - `pub(crate) struct Handshaken { pub node: NodeId, pub version: u32 }`
  - `pub(crate) enum Refusal { BadProof, NoSharedKey, AppsMismatch, Protocol { ours: (u32,u32), theirs: (u32,u32) }, Myself, Refused(String), Malformed, Timeout, Closed }` with `Display`: `"bad proof"`, `"no shared APP_KEY"`, `"app ID mismatch"`, `"protocol version {ours:?} vs {theirs:?}"`, `"reached itself"`, `"refused by peer: {0}"`, `"malformed handshake"`, `"handshake timed out"`, `"connection closed"`.
  - `pub(crate) async fn dial(socket: &mut PeerSocket, me: &Identity, timeout: Duration) -> Result<Handshaken, Refusal>`
  - `pub(crate) async fn accept(socket: &mut PeerSocket, me: &Identity, timeout: Duration) -> Result<Handshaken, Refusal>`

Sequence (dialer D, listener L): D→`Hello` · L checks protocol, apps, D's node ≠ L's node, then →`Challenge` (else →`Refuse{reason}` and `Err`) · D checks apps/version/self (L node == D node ⇒ `Err(Myself)` and close without `Refuse`), picks `choose_key(D.keys, L.keys)` (none ⇒ →`Refuse{"no shared APP_KEY"}`, `Err(NoSharedKey)`), →`Prove{key, proof(Dialer)}` · L finds its key with that fingerprint (none ⇒ `NoSharedKey`), verifies (fail ⇒ `BadProof`), →`Proven{proof(Listener)}` · D verifies (fail ⇒ `BadProof`). Both sides apply the timeout to the whole exchange. `Settled` is not part of this function (Task 7).

- [ ] **Step 1: Write failing tests** using a pair of in-memory sockets: `tokio::io::duplex(64 * 1024)`, wrapped with `WebSocketStream::from_raw_socket(_, Role::Client|Server, None)` and `PeerSocket::from_tungstenite`. Helper `async fn run(d: Identity, l: Identity) -> (Result<Handshaken, Refusal>, Result<Handshaken, Refusal>)`.
  - `peers_with_the_same_key_learn_each_others_node` — both `Ok`, each `node` is the other's, `version == 1`.
  - `rotation_works_in_both_directions` — D keys `keys_from("new", ["old"])`, L keys `keys_from("old", [])`: both Ok; swapped roles: both Ok.
  - `a_different_app_key_is_refused_with_no_shared_key` — both `Err`, dialer side `Refusal::NoSharedKey` or `Refused(_)` containing `"no shared APP_KEY"`.
  - `different_apps_are_refused` — L apps `apps_fingerprint(["other"])`: listener `Err(AppsMismatch)`, dialer `Err(Refused(r))` with `r == "app ID mismatch"`.
  - `incompatible_protocols_are_refused` — L `protocol: (2, 2)`: listener `Err(Protocol{..})`.
  - `a_forged_proof_is_refused` — a hand-driven dialer sends `Hello` with L's key fingerprints, then `Prove` with `proof: "00"`: listener `Err(BadProof)`.
  - `reaching_itself_is_detected` — same `node` both sides: dialer `Err(Myself)`.
  - `a_silent_peer_times_out` — listener with nobody speaking: `Err(Timeout)` within timeout + 100 ms.
- [ ] **Step 2: Run** `cargo test --lib mesh::handshake` — Expected: FAIL.
- [ ] **Step 3: Implement** `socket.rs` and `handshake.rs`.
- [ ] **Step 4: Run** `cargo test --lib mesh::handshake` — Expected: PASS.
- [ ] **Step 5: Commit** `git commit -am "feat(mesh): authenticate peers with a mutual challenge-response handshake"`

---

### Task 6: Channels hold other nodes' presence members

Local-only change to the fork: a channel learns to merge remote members. Nothing sends or receives them yet.

**Files:**
- Create: `src/server/presence.rs`
- Modify: `src/server/channel.rs` (Subscriber, Channel, Roster, `info`), `src/server/app.rs` (`leave`, `users`, `channel_info`, `Session::subscribe`/`unsubscribe` callers)
- Test: `src/server/channel.rs` tests module, `src/server/app.rs` tests module

**Interfaces:**
- Consumes: `NodeId`, `Member` (Task 4).
- Produces (all `pub(super)` on `Channel` unless noted):
  - `Subscriber` gains `joined: u64` (ms since epoch at `Subscriber::new`); `pub(crate) fn now_ms() -> u64` in `presence.rs`.
  - `subscribe(&mut self, socket, subscriber) -> Joined` where `pub(super) struct Joined { pub here: bool, pub cluster: bool }` — `here`: first local connection of this user (or an anonymous subscriber); `cluster`: no other node has the user (anonymous: `true`). Callers broadcast `member_added` only when `cluster`.
  - `unsubscribe(&mut self, socket) -> Option<Left>` where `pub(super) struct Left { pub user_id: Value, pub cluster: bool }` — `Some` when the user's last local connection left; `cluster`: no other node has the user. Callers broadcast `member_removed` only when `cluster`.
  - `remote_join(&mut self, node: &NodeId, member: Member) -> bool` — true when the user is new to the cluster (not local, on no other node).
  - `remote_leave(&mut self, node: &NodeId, user_id: &Value) -> Option<Value>` — the user ID when the user is gone from the cluster.
  - `remote_replace(&mut self, node: &NodeId, members: Vec<Member>) -> Changes` where `pub(super) struct Changes { pub added: Vec<Map<String, Value>>, pub removed: Vec<Value> }` (data maps of users new to the cluster; user IDs gone from it). `remote_replace(node, vec![])` forgets a node.
  - `local_members(&self) -> Vec<Member>` — one per local user, from their first connection, `at` = that connection's `joined`.
  - `is_vacant(&self) -> bool` — no local subscribers and no remote members. (`is_empty` keeps meaning "no local subscribers".)
  - Users are compared with the existing `user_key`. The roster (`subscription_data`, `user_ids`, `info` `user_count`) is the union of local and remote users, each once, ordered and described by their earliest `at`/`joined` (ties: local first, then node ID order); a local anonymous subscriber still empties the roster.
  - `App::leave` forgets a channel only when `is_vacant()`; `App::users` and the presence `user_count` read a channel that has only remote members (add `fn peek<R>(&self, name, f: impl FnOnce(&mut Channel) -> R) -> Option<R>` that doesn't require local subscribers; keep `with` for publish and occupancy).

- [ ] **Step 1: Write failing tests** in `channel.rs` (`n(i)` = `NodeId` helper, `member(json, at)` = `Member`):
  - `a_user_on_two_nodes_is_listed_and_counted_once` — local subscribe user 7 at `joined` t=20; `remote_join(n(1), member({"user_id":7,"user_info":{"tab":"remote"}}, 10))` returns `false` (already local); roster count 1 and hash for "7" is `{"tab":"remote"}` (earliest join wins); `info(user_count) == 1`.
  - `member_added_only_when_new_to_the_cluster` — `remote_join(n(1), user 9)` → true; `remote_join(n(2), user 9)` → false; local subscribe user 9 → `Joined { here: true, cluster: false }`.
  - `member_removed_only_when_gone_everywhere` — user 9 on n(1), n(2) and local: local unsubscribe → `Some(Left { cluster: false, .. })`; `remote_leave(n(1))` → None; `remote_leave(n(2))` → `Some(9)`.
  - `a_snapshot_replaces_everything_held_for_its_node` — n(1) has users 1, 2; `remote_replace(n(1), [2, 3])` → `added` holds user 3's data, `removed == [1]`; `remote_replace(n(1), [])` → `removed == [2, 3]`.
  - `a_channel_with_only_remote_members_is_vacant_only_when_they_leave` — after local unsubscribe with a remote member left: `is_empty()` true, `is_vacant()` false.
  - In `app.rs`: `remote_members_keep_a_channel_listed_for_users` — `app.peek("presence-x", |c| c.remote_join(…))` via a test helper that creates the channel (use `App::enter`), `app.users("presence-x")` returns the remote user while no local connection is subscribed.
- [ ] **Step 2: Run** `cargo test --lib server::channel server::app` — Expected: FAIL.
- [ ] **Step 3: Implement** `presence.rs` (`RemoteMembers`: `IndexMap<String /*user_key*/, BTreeMap<NodeId, Member>>` with `join/leave/replace/has/earliest`) and the Channel/App changes. Update upstream's existing tests to the new return types without changing what they assert.
- [ ] **Step 4: Run** `cargo test` — Expected: all PASS (upstream's presence tests included).
- [ ] **Step 5: Commit** `git commit -am "feat(server): channels merge other nodes' presence members"`

---

### Task 7: Peer links, the `/_mesh` route, dialing, and the cluster test harness

**Files:**
- Create: `src/mesh/mod.rs` (Mesh, Peers), `src/mesh/dialer.rs` (fixed addresses only; resolution comes in Task 8), `src/server/cluster_tests.rs`
- Modify: `src/server/mod.rs` (`Shared`, `serve`, `router`, `Activity`), `src/server/tests.rs` (make `Browser` and its helpers `pub(super)`)
- Test: `src/server/cluster_tests.rs`

**Interfaces:**
- Consumes: Tasks 2–5.
- Produces:
  - `pub(crate) struct Peers` (cheap `Clone`, `Arc` inside, created before apps): `fn send_all(&self, envelope: &Envelope)` (encode once; `try_send` to each settled link; a full queue closes that link and logs `PeerOverflow`), `fn connected(&self) -> usize`, plus `ask` (Task 9).
  - `pub(crate) struct Mesh`: `fn new(settings: MeshSettings, node: NodeId, peers: Peers, apps: Vec<Arc<App>>, reverb: &Reverb, log: Log) -> Arc<Self>`; `fn start(self: &Arc<Self>)` spawns dialers; `async fn accept(self: Arc<Self>, socket: PeerSocket, from: SocketAddr)`; `fn node(&self) -> &NodeId`.
  - `pub(crate) struct MeshOptions { pub settings: MeshSettings, pub node: NodeId }`
  - `serve(listener, settings: &Reverb, front: &Front, tls, log: Log, mesh: Option<MeshOptions>, stop)` — new `mesh` parameter; `None` keeps upstream behavior.
  - `Shared` gains `mesh: Option<Arc<Mesh>>`; `App` gains `peers: Option<Peers>` set through `App::with_peers(self, peers: Peers) -> Self` before wrapping in `Arc` (upstream's `App::new(settings, log)` unchanged).
  - Route `GET {prefix}/_mesh`: WebSocket upgrade with `max_message_size`/`max_frame_size` = `wire::max_message_size(settings)`, merged **outside** `front.wrap(…)` but under the same path prefix; 404 when scaling is off.
  - New `Activity` variants (printed as warnings when marked ✱): `PeerConnected { node, address }`, `PeerLost { node, reason }`, `HandshakeRefused { address, reason }` ✱, `PeerOverflow { node }` ✱, `PeerIgnored { node, what }` ✱ (unknown message type, unknown app ID).

Behavior to build:
- **Link:** after a successful handshake, a link has a bounded `mpsc` queue of `Arc<str>` (`queue_capacity`), a writer task (drains queue, sends WS ping every `ping_every`), and a reader task (any frame refreshes liveness; none for `liveness_timeout` ⇒ close with reason `"missed pings"`). Mesh messages are dispatched through `Mesh::receive(&self, from: &NodeId, envelope: Envelope)` (bodies filled by Tasks 9–11; `Unknown` ⇒ `PeerIgnored`).
- **Settling (one connection per pair):** the lower `NodeId` of the pair is the arbiter. Arbiter: if it has no settled link to that node, it settles this one and queues `Settled` first; otherwise it sends `Refuse { "duplicate" }` and closes. The higher node sends nothing on a link until it reads `Settled`, then settles it; a close before `Settled` is dropped quietly. Links are keyed by `NodeId` in a `Mutex<HashMap<NodeId, NodeState>>`. *This is how the plan reads the spec's "the one dialed by the lower node ID wins": the lower node decides, preferring whichever link it can settle first; nothing is ever sent on a link that then closes.*
- **Dialing:** one task per configured address (`host:port` resolved once in this task), URL `{ws|wss}://{address}{prefix}/_mesh`; on `Myself` mark the address self and stop dialing it; on failure sleep backoff (min doubling to max, reset on success); while the address's node has a settled link, wait for that link to end before redialing. TLS (when `settings.tls` is set): rustls `ClientConfig` with a verifier that accepts any certificate (`dangerous().with_custom_certificate_verifier`), via `tokio_rustls::TlsConnector` and `tokio_tungstenite::client_async_with_config`. Install the crypto provider with `crate::tls::install_crypto_provider()`.
- **Membership:** `accept` takes any peer that passes the handshake, listed or not.

Harness (`cluster_tests.rs`):
- `struct Cluster { nodes: Vec<Node> }`, `Cluster::start(n: usize, configure: impl Fn(usize, &mut Reverb, &mut MeshSettings)) -> Cluster`: binds `n` listeners on `127.0.0.1:0` first, sets every node's `peers` to all `n` addresses (itself included), `timing = Timing::fast()`, app `Settings::new("app", "key", SECRET)`, `keys_from("base64:test", &[])`, then runs each `serve` on **its own multi-thread runtime on its own thread** so `kill()` can drop everything it owns.
- `Node`: `address`, `node_id`, `async fn browser(&self) -> Browser`, `async fn api(&self, method, path, body: Option<Value>) -> (StatusCode, Value)` (signed with `tests::signed_query`, sent with `reqwest`), `async fn stop(&mut self)` (clean; resolves when `serve` returns), `fn kill(&mut self)` (`Runtime::shutdown_background`), `activities: mpsc::Receiver<Activity>` (each node's `Log` is on in tests).
- `Cluster::settled(&self)` — waits up to 5 s until every live node reports `n_live - 1` settled peers (read `Shared`/`Peers::connected` through a handle the harness keeps; Task 8's `/ready` body exposes it too).

- [ ] **Step 1: Write failing tests:**
  - `three_servers_link_each_pair_once` — `Cluster::start(3, |_, _, _| {})`, `settled()`; each node's `connected() == 2`; each node logged exactly 2 `PeerConnected` with distinct node IDs within 1 s after settling (no extra links survive).
  - `a_server_that_lists_itself_stops_dialing_itself` — after 1 s, no node logged `HandshakeRefused` and each logged no `PeerConnected` for its own node ID.
  - `a_server_with_another_app_key_is_refused` — node 2 uses `keys_from("base64:other", &[])`: nodes 0–1 settle with each other; node 2 has 0 peers; node 0 or node 2 logs `HandshakeRefused` whose reason contains `"no shared APP_KEY"`.
  - `a_server_serving_other_apps_is_refused` — node 2's app ID `"other"`: reason `"app ID mismatch"`.
  - `a_server_missing_from_the_others_lists_is_accepted` — nodes 0–1 list only each other; node 2 lists all three: all settle with 2 peers each.
  - `peers_link_under_a_path_prefix` (Review Focus 1) — every node `path = "/reverb"`: settles; a `GET /_mesh` (no prefix) is 404.
  - `peers_link_over_tls_without_checking_names` (Review Focus 2) — every node's `tls` = `testdata/localhost.pem` + `localhost-key.pem` (copy them to a temp dir as `tls.rs`' test does); nodes dialed by `127.0.0.1` settle.
  - `a_silent_peer_is_dropped_after_the_liveness_timeout` — a fake peer (test code driving `handshake::dial`, reading until `Settled`, then neither reading nor writing) links to node 0: node 0 logs `PeerLost` with reason `"missed pings"` between `liveness_timeout` and `liveness_timeout + 300 ms` after settling.
  - `the_mesh_route_skips_the_apps_middleware` — node built `behind` a `Front` that refuses every request (upstream's `Refuse` middleware in `tests.rs`): peers still settle while `/up` answers 403.
- [ ] **Step 2: Run** `cargo test --lib server::cluster_tests` — Expected: FAIL.
- [ ] **Step 3: Implement** links, settling, dialing, the route, `serve`'s mesh wiring and the harness.
- [ ] **Step 4: Run** `cargo test --lib server::cluster_tests` then `cargo test` — Expected: PASS; upstream tests still PASS.
- [ ] **Step 5: Commit** `git commit -am "feat(mesh): link peers over /_mesh, one authenticated connection per pair"`

---

### Task 8: DNS resolution, address bookkeeping, and `/ready`

**Files:**
- Modify: `src/mesh/dialer.rs`, `src/server/mod.rs` (route, `Readiness`), `src/server/api.rs` (`ready` handler)
- Test: `src/mesh/dialer.rs` (unit), `src/server/cluster_tests.rs`

**Interfaces:**
- Consumes: Task 7 dial loop.
- Produces:
  - `pub(crate) struct Directory` (pure, unit-tested): `fn resolved(&mut self, entry: &PeerEntry, addresses: Vec<SocketAddr>) -> Vec<SocketAddr>` (returns addresses newly added; addresses no longer returned stop being dialed, open links untouched), `fn answered(&mut self, address: SocketAddr, node: &NodeId, live: impl Fn(&NodeId) -> bool) -> Option<Warning>` — `Some(Warning::ChangingNodes { address, before, after })` only when the address previously answered with a node that is still live (settled) and now answers with a different one; also when an address marked self later answers with another node.
  - Resolution: `tokio::net::lookup_host((host, port))` for each entry at start and every `resolve_every`; each resolved address gets a dial loop (Task 7).
  - `pub(crate) enum Readiness { Starting, Ready, Draining }` in a `watch::Sender` on `Shared`; `Ready` when the first resolution plus the first dial attempt of every address has ended (succeeded, failed, refused, timed out) or `ready_after` has passed since start, whichever first; immediately `Ready` when scaling is off.
  - Route `GET {prefix}/ready` beside `/up` (inside `front`): 200 `{"ready":true,"peers":N}` when `Ready`, else 503 `{"ready":false,"peers":N}`.
  - New `Activity::AddressChangedNode { address, before, after }` ✱ with text `"{address} answered as node {after}, but node {before} answered there and is still up; is a load balancer listed in REVERB_SCALING?"`.

- [ ] **Step 1: Write failing tests:**
  - unit `a_restarted_server_at_the_same_address_is_not_a_warning` (Review Focus 4) — `answered(a, n1, live=|_| true)` → None; then `answered(a, n2, live=|n| n != n1)` → None.
  - unit `two_live_nodes_behind_one_address_warn` — `answered(a, n1, …)`, then `answered(a, n2, live=|_| true)` → `Some(ChangingNodes{ before: n1, after: n2 })`.
  - unit `addresses_dropped_from_dns_stop_being_dialed` — `resolved(entry, [a, b])` → `[a, b]`; `resolved(entry, [b, c])` → `[c]`; `dialing()` is `{b, c}`.
  - cluster `a_name_resolving_to_the_servers_links_them` — every node's peers = `[PeerEntry { host: "localhost", port }]` per port (localhost resolves to 127.0.0.1, and maybe ::1 which fails fast): settles.
  - cluster `ready_waits_for_the_first_dials` — node 0 lists, besides itself, a TCP listener that accepts and never answers: `GET /ready` → 503 immediately after start, 200 by `ready_after + 200 ms`.
  - cluster `ready_is_immediate_without_scaling` — `serve(…, mesh: None, …)`: first `GET /ready` → 200.
- [ ] **Step 2: Run** `cargo test --lib mesh::dialer server::cluster_tests::ready` — Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test` — Expected: PASS.
- [ ] **Step 5: Commit** `git commit -am "feat(mesh): re-resolve peers, warn on a listed load balancer, add /ready"`

---

### Task 9: Ask/Answer and cluster-wide HTTP API answers

**Files:**
- Create: `src/mesh/gather.rs`
- Modify: `src/mesh/mod.rs` (`Peers::ask`, answering `Ask`), `src/server/app.rs` (local facts, async gather methods), `src/server/api.rs` (handlers), `src/server/channel.rs` (`Cache::Event(Frame, u64)`)
- Test: `src/mesh/gather.rs`, `src/server/cluster_tests.rs`

**Interfaces:**
- Consumes: `Question`, `Reply`, `Facts`, `Cached` (Task 4); `Peers` (Task 7).
- Produces:
  - `Peers::ask(&self, question: Question, timeout: Duration) -> impl Future<Output = Vec<Reply>>` — sends `Ask { id, question }` to every settled peer; resolves with the replies that arrived within `timeout`, or as soon as every asked peer answered; with no peers it resolves at once with `vec![]`.
  - `gather::merge(local: Facts, replies: impl IntoIterator<Item = Facts>) -> Facts` — subscribers add up; cache is the one with the greatest `at` (local wins ties).
  - `App::local_facts(&self, selection: &Question) -> Reply` (sync; used to answer peers and as the local half).
  - Async: `App::cluster_info(&self, channels: &[String], info: &Info) -> Map<String, Value>`, `App::cluster_channels(&self, prefix: &str, info: &Info) -> Map<String, Value>`, `App::cluster_connections(&self) -> usize`. Rendering from merged facts: `occupied` = subscribers > 0; `subscription_count` = subscribers (non-presence only); `user_count` = local merged roster (presence only, no round trip); `cache` = the merged cached frame parsed as JSON. `cluster_channels` lists every channel some server reports with subscribers > 0, sorted.
  - Handlers: `events` and `batch_events` publish first, then (only if some `info` was asked) gather once for all named channels; `channels`, `channel`, `connections` gather; `channel_users` stays local (Task 6 `peek`).
  - A peer's `Ask` naming an app this node doesn't serve is answered with nothing (dropped) and logged as `PeerIgnored`.

- [ ] **Step 1: Write failing tests:**
  - unit `merge_adds_counts_and_keeps_the_newest_cache` — local `{2, cache at 5}`, replies `{3, None}`, `{0, cache at 9}` → `{5, cache at 9}`; local `{0, None}` + no replies → `{0, None}`.
  - cluster `the_api_answers_for_the_whole_cluster` — 3 nodes; browsers: 1 on `orders` at node 0, 2 on `orders` at node 1, 1 on `presence-room` (user 1) at node 2. Ask node 0: `GET /apps/app/connections` → 4; `GET /apps/app/channels?info=subscription_count` → `orders.subscription_count == 3` and lists `presence-room`; `GET /apps/app/channels/orders?info=subscription_count` → `{"occupied":true,"subscription_count":3}`; `GET /apps/app/channels/presence-room` → `occupied == true` (its `user_count` needs presence replication and is asserted in Task 11).
  - cluster `events_with_info_report_cluster_counts` — `POST /apps/app/events {"name":"E","data":"{}","channel":"orders","info":"subscription_count"}` at node 2 → `channels.orders.subscription_count == 3`.
  - cluster `a_dead_peer_makes_answers_undercount_not_fail` — kill node 1; within `ask_timeout + 200 ms` `GET /apps/app/connections` at node 0 returns 200 with the survivors' count.
- [ ] **Step 2: Run** `cargo test --lib mesh::gather server::cluster_tests::api` — Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test` — Expected: PASS (upstream API tests unchanged: with no mesh, answers are local).
- [ ] **Step 5: Commit** `git commit -am "feat(mesh): answer the HTTP API for the whole cluster"`

---

### Task 10: Fan-out, terminate, cache channels, and a stuck peer

**Files:**
- Modify: `src/server/app.rs` (`publish`, `Session::whisper`, `terminate_user`, `Session::subscribe` cache path, new `deliver_relayed`), `src/server/channel.rs` (`Cache::Asking`), `src/mesh/mod.rs` (receive `Deliver`, `Terminate`)
- Test: `src/server/cluster_tests.rs`

**Interfaces:**
- Consumes: `Peers::send_all`, `Peers::ask` (Tasks 7, 9).
- Produces:
  - `App::publish` delivers locally, then sends one `Deliver { app, channel, frame, except, cache: !event.starts_with("pusher_internal:"), at: now_ms() }` per channel to peers, whether or not it has local subscribers.
  - `Session::whisper` relays locally, then sends `Deliver { except: Some(sender), cache: true, … }`; with `ClientEvents::All` and no local subscribers it still sends to peers.
  - `App::deliver_relayed(&self, channel: &str, frame: Frame, except: Option<&str>, cache: bool, at: u64)` — local subscribers only, never re-sent to peers; remembers the frame (with `at`) when `cache`.
  - `App::terminate_user` closes locally and sends `Terminate`; receiving `Terminate` closes locally only.
  - Presence frames (`member_added`/`member_removed`) are **not** relayed as `Deliver`; each node derives them from presence deltas (Task 11). *(Spec's Fan-out lists "a presence frame" among relayed messages; relaying them as well as replicating presence would send every member event twice.)*
  - Cache channels: when a subscription to a cache channel finds `Cache::Empty` and `peers.connected() > 0`, the channel enters `Cache::Asking`; the subscriber gets `subscription_succeeded` at once; one task asks `Question::Facts { channels: Some([name]) }` with `ask_timeout`. While asking, later subscribers join the wait. If an event (local or relayed) arrives while asking, the channel caches it and the waiting subscribers get nothing more (they received it live). Otherwise, on completion, the newest reply's frame is cached and sent to the waiting subscribers, or `pusher:cache_miss` if none. With no peers, upstream's immediate behavior is unchanged.

- [ ] **Step 1: Write failing tests:**
  - `events_reach_subscribers_on_every_server_except_the_sender` — browsers A (node 0), B (node 1), C (node 2) on `orders`; publish at node 1 with `socket_id` = B's: A and C receive `{"event":"E","channel":"orders"}`, B receives nothing (`receives_nothing`).
  - `each_server_keeps_its_own_order_and_nothing_repeats` — publish 200 numbered events at node 0: a browser on node 2 receives them in order, then `receives_nothing` (no event loops back through a third server).
  - `whispers_cross_servers_with_the_senders_user_id` — presence members on nodes 0 and 1; whisper `client-typing` from node 0: node 1's member receives it with `user_id`.
  - `terminating_a_user_closes_their_connections_everywhere` — user 5 on nodes 0 and 2; `POST /apps/app/users/5/terminate_connections` at node 1: both sockets close.
  - `a_cache_channel_replays_the_newest_event_held_anywhere` — browser on `cache-prices` at node 0; publish `E1` at node 0; new browser subscribes `cache-prices` at node 1 (no local holder): receives `E1` after `subscription_succeeded`; a subscriber at node 2 to `cache-other` gets `pusher:cache_miss` within `ask_timeout + 200 ms`.
  - `a_stuck_peer_doesnt_slow_the_others` — node 0 with `queue_capacity = 64`; a fake peer (test code driving `handshake::dial` + waiting for `Settled`, then never reading) links to node 0; publish 2,000 events at node 0: node 1's browser receives all 2,000 within 2 s, node 0 logs `PeerOverflow` for the fake node, and each `POST /events` answered within 100 ms.
- [ ] **Step 2: Run** `cargo test --lib server::cluster_tests` — Expected: new tests FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test` — Expected: PASS.
- [ ] **Step 5: Commit** `git commit -am "feat(mesh): fan events, whispers, terminations and cache answers out to peers"`

---

### Task 11: Presence replication

**Files:**
- Modify: `src/server/app.rs` (presence gate, deltas, remote apply, snapshot), `src/mesh/mod.rs` (settling sends snapshots; receive `Joined`/`Left`/`Snapshot`/`Bye`; grace timers)
- Test: `src/server/cluster_tests.rs`

**Interfaces:**
- Consumes: Task 6 channel API, Task 7 settling, `snapshot_chunks` (Task 4).
- Produces:
  - `App` gains `presence: std::sync::RwLock<()>` (the "presence gate"). `Session::subscribe`/`unsubscribe` and `Drop` take it for **read** around presence-channel changes, before the channel lock; deltas are sent with `peers.send_all` while both are held: `Joined` when `Joined.here` and the subscriber has a user ID; `Left` when `unsubscribe` returns `Some`.
  - `App::presence_snapshot(&self) -> Vec<ChannelMembers>` (caller holds the gate for write).
  - Settling a link (both the arbiter and the higher node, Task 7) does, for each app in `Shared.apps` order: take the gate for write, build `snapshot_chunks(app, presence_snapshot(), chunk_bytes)`, queue them on the new link, then add the link to the settled table, then release. So a delta is either reflected in the snapshot or queued after it.
  - Receiving: `Joined` → `App::remote_joined(node, channel, member)` (creates the channel if needed via `enter`, broadcasts `member_added` when `remote_join` returns true); `Left` → `App::remote_left(node, channel, user_id)` (broadcasts `member_removed`, forgets the channel when vacant); `Snapshot` chunks accumulate per (node, app) until `last`, then `App::remote_snapshot(node, HashMap<String, Vec<Member>>)` replaces that node's members on every channel (channels not named lose that node's members) and broadcasts the resulting `member_added`/`member_removed`.
  - Node state: a settled link that ends without `Bye` starts a crash-grace timer (`crash_grace`); a `Bye` starts a bye-grace timer (`bye_grace`) at receipt and from then on that node's `Left` deltas are ignored; on expiry `App::forget_node(node)` (= `remote_snapshot(node, empty)`) runs for every app. A new settled link from the same node ID before expiry cancels the timer (its snapshot replaces the state).

- [ ] **Step 1: Write failing tests** (observer = presence member on node 0 collecting frames):
  - `a_user_on_two_servers_counts_once_and_leaves_when_gone_from_both` — user 7 joins at node 1: observer gets one `member_added`; user 7's second tab joins at node 2: no frame; tab on node 1 leaves: no frame; tab on node 2 leaves: one `member_removed`. `GET /apps/app/channels/presence-room/users` at node 0 lists user 7 exactly while either tab is open. Also finish Task 9's `user_count == 1` assertion.
  - `subscription_succeeded_lists_members_from_every_server` — members 1 (node 1), 2 (node 2), then a new subscriber at node 0 sees `count: 3` with all three IDs.
  - `numeric_and_string_ids_name_one_user_across_servers` (Review Focus 5) — user `1` at node 1, user `"1"` at node 2: observer sees one `member_added`, roster count 2 (observer + 1); both leave: exactly one `member_removed`.
  - `a_killed_servers_members_leave_after_the_grace` — user 9 at node 1; `kill()` node 1: observer receives `member_removed` for 9 no earlier than `crash_grace` after the kill and no later than `liveness_timeout + crash_grace + 500 ms`.
  - `members_who_left_while_a_link_was_down_are_removed_by_the_snapshot` — make node 1's link to node 0 drop without killing node 1 (close it from a test hook `Mesh::drop_link(node)`), have user 9 leave node 1 meanwhile, link re-settles: observer gets `member_removed` for 9 once, after re-settling, not via the grace.
  - `a_large_presence_channel_survives_a_reconnect` — 300 members on node 1 with `chunk_bytes = 1024`, re-settle via `drop_link`: observer receives no `member_added`/`member_removed` frames and the roster at node 0 still counts 301.
- [ ] **Step 2: Run** `cargo test --lib server::cluster_tests` — Expected: new tests FAIL.
- [ ] **Step 3: Implement.** `Mesh::drop_link` is `#[cfg(test)]`.
- [ ] **Step 4: Run** `cargo test` — Expected: PASS.
- [ ] **Step 5: Commit** `git commit -am "feat(mesh): replicate presence with deltas, snapshots and grace periods"`

---

### Task 12: Clean shutdown for rolling restarts

**Files:**
- Modify: `src/server/mod.rs` (`serve` stop sequence), `src/server/connection.rs` (`Closing::Shutdown`, refuse upgrades while draining), `src/server/frame.rs` (`PusherError::Restarting`), `src/mesh/mod.rs` (`bye`, `close`)
- Test: `src/server/frame.rs`, `src/server/cluster_tests.rs`, `src/server/tests.rs`

**Interfaces:**
- Produces:
  - `PusherError::Restarting` — code `4200`, message `"Server is restarting; reconnect"`.
  - `Mesh::bye(&self)` (queues `Bye` on every link), `Mesh::close(&self, within: Duration) -> impl Future` (waits for link queues to drain, then closes links; bounded by `within`).
  - Stop sequence in `serve`, in order: (1) readiness → `Draining` (`/ready` 503) and `/app/{key}` upgrades answer HTTP 503; (2) `mesh.bye()`; (3) `shutdown.send_replace(true)`: each connection breaks with `Closing::Shutdown`, writes its queued frames, then `PusherError::Restarting.frame()`, then the close; (4) after connections close (upstream's `CLOSE_TIMEOUT`), their `Left` deltas are already queued, so `mesh.close(CLOSE_TIMEOUT)`; then the HTTP server's graceful shutdown finishes. With scaling off, steps 2 and 4 are skipped but 1 and 3 apply.

- [ ] **Step 1: Write failing tests:**
  - `frame.rs`: `PusherError::Restarting.frame()` encodes `{"event":"pusher:error","data":"{\"code\":4200,\"message\":\"Server is restarting; reconnect\"}"}`.
  - `tests.rs` (no mesh): `stopping_tells_browsers_to_reconnect_at_once` — start via `serve` with a `stop` the test triggers; a browser receives `pusher:error` with code 4200, then a close frame.
  - cluster `a_cleanly_stopped_servers_users_dont_flicker` — observer on node 0; user 7 on node 1; `stop()` node 1; when user 7's browser receives the 4200 error it reconnects to node 2 and rejoins: observer receives **no** `member_removed` and no second `member_added` for 7 within `bye_grace + 500 ms`.
  - cluster `a_cleanly_stopped_servers_users_who_dont_return_leave_after_the_bye_grace` — user 8 on node 1, doesn't reconnect: observer gets `member_removed` for 8 between `bye_grace - 100 ms` and `bye_grace + 500 ms` after the stop.
  - cluster `ready_turns_503_when_stopping` — during node 1's `stop()` (poll from the moment stop is triggered), `/ready` at node 1 answers 503 at least once before it stops listening, and `/app/key` upgrades are refused.
- [ ] **Step 2: Run** `cargo test --lib` — Expected: new tests FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test` — Expected: PASS.
- [ ] **Step 5: Commit** `git commit -am "feat: drain cleanly on stop so rolling restarts don't flicker presence"`

---

### Task 13: `reverb:start` turns scaling on

**Files:**
- Modify: `src/server/commands.rs`
- Test: `src/lib.rs` tests module

**Interfaces:**
- Consumes: `mesh::config::from_env`, `keys_from`, `MeshOptions`, `NodeId::random`, `serve` (Tasks 2, 3, 7).
- Produces: in `Start::handle`, after upstream's checks: read `REVERB_SCALING` with `laravel::config::Env::from_process().get::<String>("REVERB_SCALING")`; `from_env(scaling, settings.port, config().app.key.as_deref(), &config().app.previous_keys)`; an `Err` prints it with `console.error` and returns `Ok(1)` before binding. When scaling is on: the activity log is always created; client activities (`Opened` … `Failed`) still print only with `--debug`, mesh activities always print (failures as warnings); the start line adds `` Scaling with REVERB_SCALING as node `{node}`. ``

- [ ] **Step 1: Write the failing test** — extract `fn scaling(env: &Env, port: u16, app_key: Option<&str>, previous_keys: &[String]) -> Result<Option<MeshSettings>, String>` in `commands.rs` (reads `REVERB_SCALING` from `env`, then calls `from_env`), and test `scaling_reads_reverb_scaling_and_needs_app_key`: `Env::from_iter([("REVERB_SCALING", "10.0.0.1")])` with `None` → error contains `APP_KEY`; with `Some("k")` → `peers == [10.0.0.1:port]`; `Env::default()` → `Ok(None)`. The existing `reverb:start --help` test still passes.
- [ ] **Step 2: Run** `cargo test --lib scaling_without_app_key` — Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test` — Expected: PASS.
- [ ] **Step 5: Commit** `git commit -am "feat: reverb:start scales across REVERB_SCALING"`

---

### Task 14: Example app, local cluster kit, load check, README

**Files:**
- Create: `examples/app.rs`, `examples/load_check.rs`, `docs/haproxy.cfg`, `scripts/local-cluster.sh`, `docs/local-cluster.md`, `docs/load-check.md`, `README.md`

**Interfaces:**
- Consumes: `reverb_mesh::register`.

- [ ] **Step 1: `examples/app.rs`:** `fn main() -> ExitCode { laravel::Application::configure().with_commands(|c, _| reverb_mesh::register(c)).run() }` (dev-dependency `laravel` with `reverb`). Verify: `cargo build --example app` succeeds and `target/debug/examples/app reverb:start --help` shows `REVERB_SCALING`.
- [ ] **Step 2: Local cluster kit.** `scripts/local-cluster.sh` starts three `app reverb:start --port 808{0,1,2}` with `REVERB_SCALING=127.0.0.1:8080,127.0.0.1:8081,127.0.0.1:8082`, `APP_KEY`, `REVERB_APP_ID/KEY/SECRET`, and HAProxy on 8000 using `docs/haproxy.cfg` (`balance leastconn`, `timeout tunnel 1h`, `option httpchk GET /ready`, `http-check expect status 200`, no stickiness). `docs/local-cluster.md` gives the manual test, including a rolling restart (stop 8081 with Ctrl+C, watch clients move and presence stay steady, start it again). Run it once by hand and record the outcome in the doc.
- [ ] **Step 3: `examples/load_check.rs`:** starts one server in-process (scaling off, optionally TLS with the testdata certs via `--tls`), raises the open-file limit, opens connections up to `--connections` (default: open-file limit − 256), subscribes them to 10 channels, makes 5% of them stop reading, publishes 1,000 events/s for 60 s, and prints delivered-per-second, p50/p99 delivery latency for reading clients, and how many slow clients the server closed. Pass condition printed at the end: reading clients' p99 < 250 ms and no reading client closed. Run it with and without `--tls` and record the numbers and machine in `docs/load-check.md`.
- [ ] **Step 4: README.md:** adoption snippet (spec's "Adoption in an app"), `REVERB_SCALING` format and examples, `APP_KEY` requirement and rotation via `APP_PREVIOUS_KEYS`, load balancer setup (leastconn, tunnel timeout, health check on `/ready`, no sticky sessions), `/up` vs `/ready`, per-server `max_connections` ("the cluster admits up to N × the setting"), cache-channel semantics (last event lives while some server has a subscriber), ordering (per-server only), trust model (internal network; peer certificates not verified), MIT + upstream notice.
- [ ] **Step 5: Run** `cargo test && cargo clippy --all-targets -- -D warnings && cargo build --examples` — Expected: PASS.
- [ ] **Step 6: Commit** `git add -A && git commit -m "docs: example app, local cluster kit, load check and README"`

---

## Deferred (cannot be done until a release exists)

- **Mixed-version CI** (spec: "CI runs the cluster tests with the previous release's server against the current one"): after 0.1.0 is published, add a dev-dependency `reverb_mesh_prev = { package = "reverb-mesh", version = "=<previous>" }` exposing a `#[doc(hidden)]` test entry point, and a CI job running a two-node cluster test with one node from each version. Until then, Task 4's negotiation and unknown-message tests cover the rules.
