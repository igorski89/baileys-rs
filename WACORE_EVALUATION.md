# Can baileys-rs use oxidezap/whatsapp-rust `wacore-*` for its low layers?

Date: 2026-12-07. This was a read-only evaluation: nothing was built or run in either repo. "Pin" means rev `f326af669b36263a23ecbf682ab64580098b1faa`, which is the `v0.8.0` tag (`git rev-list -n1 v0.8.0`). On 2026-12-06 the default branch was at `77251c1de` ("perf(signal): reuse the encoded session length (#2206)"), 33 commits past the pin. Those commits change 17 files (+729/−185) in the five crates. Upstream Baileys is cited as `<tag>:<path>:<line>`; the up702 working tree does not contain `packages/core`.

**Authorship.** A helper agent wrote this from reading both repositories. The main session re-checked only these points:
- 31 AGPL-3.0-headed files at wacore `v0.7.0`, none at `v0.8.0`, and the same 31 at Baileys' pins `0ec2942c` and `9649af09`.
- Baileys repinned to `v0.8.0` in `870c77d9a4` (2026-11-30).
- 7.1.0's `libsignal.ts` imports `importLegacySessionRecordV1`.
- The `skippedMessageKeyLimit` side finding. Our importer now accepts the field (`68539f6`). It still rejects rows with more than 2000 keys in one chain, which can also come from 7.0.2.

Everything else is the helper's reading.

## Verdict

**Viable with conversion, judged from reading only.** A swap would be a deliberate move to 7.1.0 behaviour, and the user has put that on hold (the user held the 7.1.0 port on 2026-12-06).

The licences fit, the crates are on crates.io, and the low crates don't depend on tokio. Existing production Signal sessions don't need re-pairing, and creds are untouched. They do need a JSON↔typed adapter on every Signal operation, and the import is slightly lossy. That is the same adapter upstream 7.1.0 runs. baileys-rs would have to port it, because it lives in Baileys' `packages/core` and not in wacore.

Per crate:

| Crate | Verdict | Why |
|---|---|---|
| wacore-appstate (primitives only) | Viable now | Same use as 7.0.2: key expansion and LTHash. No stored-state change |
| wacore-appstate (processor) | Viable, 7.1.0 behaviour | 7.1.0 uses `processAppStatePatch/Snapshot` but keeps Baileys' `LTHashState` JSON, reconciled in TS. Needs a waproto bytes bridge |
| wacore-binary | Not recommended | Upstream 7.1.0 still uses the TS `WABinary` (no baileys-core import), so this would deviate from upstream. Its own Node/Jid types vs `BinaryNode`; touches every stanza path |
| wacore-noise | Viable, low value | 7.1.0 uses `NoiseSession` from core. Its API takes waproto types. baileys-rs noise is 481 lines and has no persisted state |
| wacore-libsignal | Viable with conversion | Legacy v1 import/projection exists behind a feature flag. Container codec, sender-key JSON and limits glue must be ported |
| waproto | Avoid as a public type | Its own protobuf runtime, not prost. Use only internally and bridge by bytes |

**Recommended first experiment** (out of tree, scratch crate, no baileys-rs changes): depend on crates.io `wacore-libsignal = { version = "=0.8.0", features = ["legacy-session-interop"] }`. Then:
- Feed every `alice`/`bob` snapshot in `baileys-rs/tests/fixtures/direct.json` (JS libsignal-node v1 JSON after each message) through a serde → `LegacySessionRecordV1::from_indexed_sessions` → `into_session_record` path.
- Decrypt the fixture's next ciphertext and compare the plaintext.
- Project the record back with `into_legacy_session_v1_operational`, re-read it with baileys-rs `direct::Record::from_json`, and continue the conversation in baileys-rs.
- Do the same for `group.json` sender keys via `SenderKeyRecord` components.

This proves both directions without touching production stores.

## Experiment (2026-12-07)

Run with `experiments/wacore-interop` (a standalone crate, not in the workspace). It parses stored v1 session JSON into `LegacySessionRecordV1`, imports it with `into_session_record`, drives `message_decrypt_signal` and `message_encrypt` with minimal in-memory stores, projects back with `into_legacy_session_v1_operational`, and reloads the projection with baileys-rs `Record::from_json`. The JSON↔typed adapter is about 150 lines (`to_legacy`, `from_legacy`); the whole harness with the stores and the cases is about 480.

| Case | Result |
|---|---|
| **Control:** upstream's auth folders from 19 releases (6.7.24 to 7.0.2), bob's row for alice | All 19: both pending messages decrypt in wacore; the projection loads in baileys-rs and both sides carry on there for three rounds. |
| B1 baileys-rs row of an initiator with a pending pre-key | Imports, decrypts the peer's reply, rolls back. |
| B2 skipped keys, a late message | Decrypts, wacore's reply reads in baileys-rs, rolls back. |
| B3 a skipped key on a receiving chain 10 chains back | **Lost.** wacore fails ("authentication failed for Whisper"); baileys-rs decrypts the same message. |
| B4 an archived session, a late message on it | Decrypts on the archived session; the projection loads. |
| B5 a chain at the 2000-key cap | Imports, decrypts a skipped key, the projection loads. |
| B6 the same with `skippedMessageKeyLimit` 4000 | Same as B5. |

Findings:
- **Confirmed:** our stored sessions import without re-pairing; the projection round-trips into baileys-rs (the rollback property); the initiator, archived-session, 2000-key and `skippedMessageKeyLimit` shapes pass the import checks.
- **Confirmed loss:** wacore keeps only the newest 5 receiving chains. A message that arrives after more than 5 ratchet turns, on an older chain, no longer decrypts and would fall back to a retry receipt. Upstream 7.1 has the same loss; 7.0.2 and baileys-rs don't.
- **New finding, fixed for new rows:** wacore picks "the newest 5" by position in `_chains`. baileys-rs kept chains in a sorted map, so on our rows it dropped arbitrary chains. On the first run, before the fix, B3 passed by chance of key order. `Record` now keeps chains in creation order (`IndexMap`), as libsignal writes them. In rows written before that fix the existing chains keep their sorted order (new chains are appended after them), so an import of such a row keeps the current chain, the newest appended ones, and otherwise arbitrary older ones.
- **Timestamps become ranks:** harmless for baileys-rs, which only compares `closed` and `used` between sessions (archive pruning, decrypt order). Fresh timestamps are always larger than ranks.
- **Cost:** 27 crates are duplicated in the experiment's tree, mostly a second RustCrypto generation (aes, cbc, ctr, cipher, digest, aead and others); build time was not measured. The pre-key paths (`message_decrypt_prekey`) and sender keys were not exercised.
- **Not tested:** noise, app-state, sender keys, pre-key messages, and the async store adapter over `AuthTransaction` that adoption would need.

## 1. Licences

| Item | Evidence | Licence |
|---|---|---|
| whatsapp-rust repo | `LICENSE:1-3` (MIT, © 2025 João Lucas de Oliveira Lopes); `Cargo.toml:8`, workspace `Cargo.toml:69` | MIT |
| wacore-binary | `wacore/binary/Cargo.toml:7` | MIT |
| wacore-noise | `wacore/noise/Cargo.toml:7` | MIT |
| wacore-appstate | `wacore/appstate/Cargo.toml:7` | MIT |
| wacore-libsignal | `wacore/libsignal/Cargo.toml:6`. BSD-3 covers the vendored curve25519 arithmetic (`src/curve/LICENSE`, © isis lovecruft / Henry de Valence; `src/curve/mod.rs:3-6` "derive from curve25519-dalek 5.0.0") | MIT AND BSD-3-Clause |
| waproto | `waproto/Cargo.toml:7`; `waproto/NOTICE`: `owned_view.rs` adapted from buffa 0.9.2 (Apache-2.0, `waproto/licenses/BUFFA-APACHE-2.0`) | MIT AND Apache-2.0 |
| baileys-rs | `LICENSE:1-3` MIT (© Rajeh Taher/WhiskeySockets); `Cargo.toml:5` | MIT |

- **Compatible.** baileys-rs would only need to carry the BSD-3 and Apache-2.0 notices. It already has a `licenses/` directory.
- **Provenance caveat. Do not depend on ≤ 0.7.0.** At `v0.7.0`, 31 files under `wacore/libsignal/src` carry `SPDX-License-Identifier: AGPL-3.0-only` / "Copyright … Signal Messenger, LLC". Examples: `v0.7.0:wacore/libsignal/src/core/curve.rs:2-3`. Yet the crate declared `license = "MIT"` (`v0.7.0:wacore/libsignal/Cargo.toml:7`). Commit `1017f263` (2026-11-05, #1842, "replace inherited Signal code with a storage-compatible sans-I/O engine") removed that code. `git grep AGPL|Signal Messenger` at the pin returns nothing under `wacore`/`waproto`. New files carry `SPDX-License-Identifier: MIT`, and `engine/mod.rs:1-7` cites the Signal specs.
  - [inferred] The rewrite is independent, judging by the commit title and the absence of headers. That is not verified authorship history.
  - Still, `protocol/legacy.rs:2-4` says "an attributed port, not an independent rewrite" of the project's own MIT interop.
  - This matters for baileys-rs's own claim "No libsignal implementation source is translated or linked" (`src/signal/direct.rs:1-3`, `PORT_STATUS.md:35`). Linking 0.8.0 keeps that claim true only if the 0.8.0 rewrite really is clean.
  - Upstream Baileys tracked `branch = "main"` from May to Oct 2026, then pinned `0ec2942c` and `9649af09` on 2026-10-27. Both pins still carry the 31 AGPL-headed files (`git grep -l AGPL-3.0 <rev> -- wacore/libsignal`). So Baileys shipped that code until the 2026-11-30 repin to `f326af66` (`870c77d9a4`).

## 2. Publication and cadence

- **On crates.io** (API, unauthenticated): wacore-binary, wacore-noise, wacore-libsignal, wacore-appstate, waproto, wacore and whatsapp-rust are all at `max_version 0.8.0`, published 2026-11-30.
  - That is the same day as the pin, so crates.io 0.8.0 = the rev upstream Baileys pins [inferred from the tag and date match].
  - This is despite `publish = false` in `[workspace.package]` (`Cargo.toml:70`); the crate manifests don't inherit it.
  - Versions: 0.1.0 (2025-10-07), 0.2.0 (2025-12-26), 0.3.0 (2026-03-07), 0.4.0–0.4.3 and 0.5.0 (2026-03-20 to 03-22), 0.6.0 (2026-05-11), 0.7.0 (2026-08-07, MSRV 1.94), 0.8.0 (2026-11-30, MSRV 1.95). None yanked.
  - That is a 0.x minor (= breaking) release roughly every 3 months, with no stability promise.
- **How the upstream Baileys pin moves.** `git log v7.1.0 -p -- packages/whatsapp-rust-bridge/Cargo.toml` (renamed to `packages/core` in `575bf44959`, 2026-12-04, which is the only commit touching `packages/core/Cargo.toml`):
  - 2026-07-23 `80a20c0fa8` to 2026-10-27: unpinned, `branch = "main"` (jlucaso1 repo; `f52c3389a8` added the legacy feature)
  - 2026-10-27 `77c3b72d0f`: rev `0ec2942c`
  - 2026-10-27 `8fceeee42d`: rev `9649af09`
  - 2026-11-30 `870c77d9a4` ("update WhatsApp Rust to v0.8.0"): rev `f326af66`
  - (Off the 7.1.0 line, `419b483b7c` repinned to `jlucaso1@88a0fe07`.)
  - So: three pins in about 5 weeks around the 7.1.0 release. `v7.1.0` and `origin/master` are byte-identical in `packages/core/Cargo.toml`.
- **What 7.0.2 used** (`whatsapp-rust-bridge` 0.5.4, `v7.0.2:package.json:53`): only `expandAppStateKeys` (`v7.0.2:src/Utils/chat-utils.ts:2`), `md5`/`hkdf` (`v7.0.2:src/Utils/crypto.ts:5`) and `LTHashAntiTampering` (`v7.0.2:src/Utils/lt-hash.ts:1`). Swapping those is parity-neutral against the 7.0.2 baseline.
- **What 7.1.0 uses.** TS imports from `@whiskeysockets/baileys-core` (excluding tests) are:
  - Signal: `Signal/libsignal.ts:2,10`, plus `packages/libsignal`
  - app-state processor: `Utils/app-state.ts:2`
  - primitives: `Utils/chat-utils.ts:8`, `Utils/lt-hash.ts:1`
  - curve: `Utils/crypto.ts:1,5`
  - noise: `Utils/noise-handler.ts:2`
  - `Utils/message-secret-crypto.ts:1`

  **The binary codec is still TS** (`packages/baileys/src/WABinary/encode.ts` has no core import).

## 3. Stored state compatibility (most important)

**What baileys-rs stores.** SQLite via `SqliteAuthStore`, with JSON blobs per key (`src/auth/store.rs:466-471`), in the Baileys/BufferJSON shapes:
- **Session**: the opaque libsignal-node v1 JSON object (`src/auth/store.rs:108-110`). Its typed form is `direct::Record { _sessions: {b64(baseKey): Session}, version: "v1" }` (`src/signal/direct.rs:149-172`), with `currentRatchet`, `indexInfo{baseKey, baseKeyType, closed, used, created, remoteIdentityKey}`, `_chains{b64(ratchetKey): {chainKey{counter, key}, chainType, messageKeys{n: b64 seed}}}` and `pendingPreKey`.
  - Validation is in `direct.rs:252-288`: ≤40 sessions, ≤512 chains, ≤2000 keys per chain. (Since 2026-12-08 rows over 512 chains or 2000 keys are pruned on load instead of rejected; see SHORTCOMINGS.)
  - `Session` and `Record` are `#[serde(deny_unknown_fields)]` (`direct.rs:151,163`).
  - Retention: archived sessions > 40 are dropped (`:311`); keys > 2000 per chain are evicted oldest-first (`:568-572`).
- **Sender key**: a JSON array of `{senderKeyId, senderChainKey{iteration, seed}, senderSigningKey{public, private}, senderMessageKeys[]}` (`src/signal/group.rs:15-43`, `from_bytes` at `:52-57`, at most 5 states).
- **Pre-key**: `KeyPair {public, private}`, 32 bytes each (`store.rs:107`, `src/crypto.rs:35-40`). **Identity**: 33-byte 0x05-prefixed key (`direct.rs:771,786`).
- **App state**: `LtHashState {version, hash, indexValueMap{b64: {valueMac}}}` (`store.rs:79-90`). **Creds**: Baileys `creds.json` shape.

**What 7.1.0 stores.** Still the libsignal-node 6.x JSON by default:
- `v7.1.0:packages/libsignal/README.md:9` says "the session storage format is not [new]". `sessionFormat`/`senderKeyFormat` default to `'legacy'` (`v7.1.0:packages/libsignal/src/store.ts:95-100`; `session.ts:58,103-110`; `group.ts:66`). Baileys' `makeLibSignalRepository` passes no options.
- Per operation the flow is:
  1. JSON row → typed model (`v7.1.0:packages/libsignal/src/legacy-session-codec.ts`, 178 lines)
  2. → `importLegacySessionRecordV1` (Rust, `v7.1.0:packages/core/src/legacy_session.rs`, 680 lines, wrapping `wacore_libsignal::protocol::Legacy*`)
  3. → wacore engine
  4. → `projectLegacySession` → JSON row.
- Native record bytes appear only as a fallback when projection fails (`v7.1.0:packages/baileys/src/Signal/libsignal.ts:98-111`). Read paths accept both (`libsignal.ts:457-480`).
- Sender keys: protobuf is tried first, then the legacy JSON array (`v7.1.0:packages/core/src/storage_adapter.rs:61-80,272-285`). They are written back as legacy JSON in BufferJSON form (`:296-302`, serializer at `:325-433`, state order reversed at about `:405-409`).
- Identity rows stay 33-byte prefixed (`v7.1.0:packages/baileys/src/__tests__/Signal/identity-format.test.ts:38-45`).
- **There is no migration.** 7.1.0 keeps 6.x rows readable by 6.x for rollback.

**What wacore-libsignal offers** (feature `legacy-session-interop`, `wacore/libsignal/Cargo.toml:11-12`; `protocol.rs:9-12`):
- A transport-neutral typed v1 model (`protocol/legacy.rs:171-243`). Container (JSON) decoding is explicitly the caller's job (`legacy.rs:7-9`).
- Import: `into_session_record[_with_limits]` (`:561-631`). Export: `SessionRecord::into_legacy_session_v1_operational` (`:633-685`), which is "operational, not byte-exact". Timestamps become ranks (`:636-638`).
- The native record format is wacore's own protobuf-like codec (`protocol/records.rs:517-541` → `engine::codec`; the schema is `waproto/signal-storage.snapshot`, per `engine/mod.rs:5-7`).

**Can existing baileys-rs sessions be loaded without re-pairing? Yes, by reading.** Pairing/creds are untouched. The worst case is per-contact session or sender-key re-establishment, not re-pairing. Field-by-field, baileys-rs's serde `Record` already decodes exactly what wacore's typed v1 needs.

Hard-fail conditions on import (`legacy.rs:432-500,830-930`):
- missing or multiple sending chains; sending-chain key ≠ current ratchet public
- `lastRemoteEphemeralKey` with receiving chains present but no matching chain (an initiator with only a sending chain passes: the sender is removed first, `:762-776`)
- pending pre-key on a remote-base session, or a pending base ≠ index base
- duplicate base keys or chains; more than one current session; bad key lengths; negative `closed`
- more than 2000 keys per chain (default limit)
- sending chain without a key; skipped-key index ≥ the chain's next index (v1 counter + 1, `legacy.rs:100-125,959-966`); duplicate skipped index

baileys-rs records should pass:
- It archives every open session before inserting a new one (`direct.rs:301-307`, called at `:379,491`), so there is never more than one current session.
- Skipped keys are inserted at indices ≤ the chain counter (`direct.rs:559-568`).
- `direct.rs:252-288` already enforces key lengths and counts.

That is [inferred] until the experiment below runs. Upstream treats an unreadable row as absent (`v7.1.0:packages/libsignal/src/session.ts:62-70`), which means a session reset for that contact.

Lossy but non-fatal on import:
- Receiver chains are trimmed to the newest **5** (`legacy.rs:19,783-786`). baileys-rs allows 512, and libsignal-node never trims closed receiver chains, so skipped keys in older chains are lost. Very late messages on old ratchets fail and fall to retry receipts.
- Archived sessions are capped at 40 (`:20,604`, same as baileys-rs).
- `used`/`created`/`closed` come back as ranks, not timestamps.

**Conversion needed** (baileys-rs code to write; none of it is in wacore):
1. Map baileys-rs `direct::Record` ↔ `LegacySessionRecordV1`. This is a field-for-field map:
   - b64 decode
   - `chainType` → role
   - `baseKeyType` → base role
   - `closed` → disposition
   - `messageKeys` {index: seed} → vec (values are seeds)

   Upstream does exactly this in `v7.1.0:packages/libsignal/src/legacy-session-codec.ts` (178 lines; `toTypedChain`, `toTypedSession`, `toTypedRecord`/`fromTypedRecord`), plus the typed boundary in `v7.1.0:packages/core/src/legacy_session.rs`. Note that upstream also accepts a record-level `registrationId` fallback, which baileys-rs's `deny_unknown_fields` would reject.
2. Handle `skippedMessageKeyLimit` (the 2000/4000+51 slack logic, `v7.1.0:packages/core/src/legacy_session.rs:25,160-176,535-560`).
3. Sender-key JSON array ↔ `SenderKeyRecord::from_components/into_components` (`wacore/libsignal/src/protocol/components.rs:119-145,937,951`):
   - Reverse the state order, because legacy keeps the current state last.
   - Turn an empty `private` into `None`.
   - Treat a missing seed as an error.

   This mirrors upstream `migrate_legacy_sender_key` (`v7.1.0:packages/core/src/storage_adapter.rs:61-140`) and the writer (`:325-433`).
4. Implement wacore's async `SessionStore`/`IdentityKeyStore`/`PreKeyStore`/… traits over `AuthTransaction` (see Q4).

Alternatively, store native bytes going forward. That breaks `export_baileys_folder` and interop with 7.0.2 JS stores.

**Side finding for triage row 3.11** (`UPSTREAM_7.1.0_TRIAGE.md:135`): 7.1.0 auth state is *not* raw bridge bytes by default; it is 6.x JSON. However, 7.1.0 may add a top-level `skippedMessageKeyLimit` to a session row (`v7.1.0:packages/libsignal/src/session-format.ts:24-28`, `legacy-session.ts:15`). It does so only when a chain exceeded the 2000 import limit [inferred from `legacy_session.rs:160-176`]. baileys-rs's `#[serde(deny_unknown_fields)]` on `Record` (`direct.rs:163`) would reject such a row on `import_baileys_folder`. A projection-failure fallback row would also be native bytes, which baileys-rs cannot read.

App state: upstream 7.1.0 uses the primitives (`v7.1.0:packages/baileys/src/Utils/chat-utils.ts:2-8`, `lt-hash.ts:1`) and also the processor (`processAppStatePatch/Snapshot`, `Utils/app-state.ts:2`). It still persists Baileys' `LTHashState` {version, hash, indexValueMap{b64: {valueMac}}}, rebuilt in TS from the batch (`app-state.ts:15-25`). So stored `app-state-sync-version` rows need no conversion either way. wacore's own `HashState` (`wacore/appstate/src/hash.rs:13-52`: `hash: [u8;128]`, `index_value_map: HashMap<String, Vec<u8>>`, plus `mac_mismatch_fatal` and `bootstrapped`) differs from Baileys' `LTHashState`. Its key encoding is caller-defined, since nothing in `wacore/appstate/src` fills the map [inferred]. Only adopt `process_patch`/`process_snapshot` if you are willing to map state.

## 4. API fit

- **wacore-libsignal**: a synchronous, storage-independent sans-I/O engine (`engine/mod.rs:1-9`, `#![forbid(unsafe_code)]`). It is wrapped by async host adapters (`protocol.rs:1-3`) built on `async_trait` store traits:
  - `SessionStore`, `IdentityKeyStore`, `PreKeyStore`… (`protocol/stores.rs:32-140`), `Send + Sync` off wasm (`store.rs:8-10`).
  - It is runtime-agnostic: deps are `async-trait`, `async-lock`, no tokio (`wacore/libsignal/Cargo.toml:15-38`). Fits baileys-rs's tokio.
  - The engine API alone is the cleanest fit, because baileys-rs's store is synchronous (`SqliteAuthStore::transaction`, `KeyStore` is sync, `store.rs:177-184`). Driving the async traits from inside a sync rusqlite transaction would need the snapshot/commit pattern upstream uses (`v7.1.0:packages/core/src/snapshot_api.rs`, 514 lines; `snapshot_store.rs`, 386 lines).
- **wacore-binary**: sync, zero-copy (`yoke`, `bytes`, `zlib-rs`). Optional `serde` feature (`wacore/binary/Cargo.toml` `[features]`). It has its own `Node`/`Jid` types; baileys-rs has `BinaryNode` (`src/binary/mod.rs:8-20`).
- **wacore-noise**: sync, and depends on wacore-libsignal + waproto (`wacore/noise/Cargo.toml`).
- **wacore-appstate**: sync, and depends on libsignal + waproto + binary.
- **waproto**: generated at build time by `build.rs` from a committed descriptor (`waproto/build.rs:1`). It uses its **own protobuf runtime** (`waproto/src/protobuf/*`), not prost. baileys-rs uses prost 0.14 + its own `proto/WAProto.proto` (`Cargo.toml:44,61-62`), so anything crossing the boundary must go through bytes.
- **Dependency generations**: wacore uses aes 0.9 / aes-gcm 0.11 / sha2, hkdf, hmac 0.11–0.13 / rand 0.10 (whatsapp-rust `Cargo.toml:98-136`). baileys-rs uses aes 0.8, aes-gcm 0.10, hkdf/hmac 0.12, sha2 0.10, curve25519-dalek 4 (`Cargo.toml:26-39`). Expect two RustCrypto generations in the tree.
- **Edition and toolchain**: edition 2024 on both sides. wacore MSRV 1.95 (`Cargo.toml:71`); its own toolchain pins 1.100.0 (`rust-toolchain.toml`). The local `rustc` is 1.100.1. baileys-rs sets no `rust-version`.

## 5. Coverage overlap and validating fixtures

| wacore crate | Replaces in baileys-rs | Lines | Fixtures / tests that would validate |
|---|---|---|---|
| wacore-binary | `src/binary/{mod,codec}.rs` (+ JID parts of `src/jid.rs`) | 530 | `tests/fixtures/binary.json` (`scripts/generate-binary-fixtures.mjs`), `tests/binary.rs`, `tests/jid.rs` |
| wacore-noise | `src/noise.rs` | 481 | `noise.json` (`generate-noise-fixtures.mjs`), `tests/noise.rs`, `connection.json` |
| wacore-libsignal (direct) | `src/signal/direct.rs`, `wire.rs` | 944 | `direct.json` (JS v1 session snapshots after each message, plus `afterDelayed` and `noPreKey`), `tests/direct.rs`, `encrypted_messages.json`, `migration.json` |
| wacore-libsignal (group) | `src/signal/group.rs` | 382 | `group.json` (`initial`, `distribution`, `messages`, `order`, `gaps`), `tests/group.rs` |
| wacore-appstate (primitives) | LTHash/MAC/key-expansion functions inside `src/app_state.rs`, `app_state/codec.rs` (`generate_patch_mac` takes a waproto `SyncdPatch`, `hash.rs:393`) | part of 770 | `app_state_codec.json`, `app_state_sync.json`, `app_state_foundation.json`, `crypto.json` |
| wacore-appstate (processor) | would also absorb `app_state/sync.rs` | +376 | `app_state_sync.json`, `app_state_network.json`, `initial_sync.json` |

Not replaced: `src/auth/store.rs` (the SQLite store), `signal/mapping.rs`, `signal/migration.rs` (PN↔LID, Baileys-specific).

## 6. Risks

- **Bus factor**:
  - All history: João Lucas 1959 of 2274 commits (1857 + 102 under two names), then dependabot and copilot bots.
  - Last 6 months on the default branch: 1267 commits, 1087 by João Lucas (about 86%). Next human: Carmine Paolino with 24.
  - Rajeh Taher (Baileys maintainer) has 6 commits.
  - Very active (270 commits from 2026-11-07 to the pin on 11-29, about 22 days; 115 to `wacore/libsignal` in 6 months), so the APIs move fast. `legacy.rs` itself has 2 commits.
  - Upstream Baileys is now coupled to the same single maintainer, which cuts both ways.
- **Churn / API stability**: 0.x with breaking minors; the Signal engine was rewritten 3 weeks before 0.8.0. Pin `=0.8.0` and track upstream Baileys' pin.
- **Crypto provenance and implementation**:
  - Hand-forked curve25519 arithmetic (from dalek 5.0.0 plus a jlucaso1 fork, `curve/mod.rs:3-11`) with x86_64 BMI2/AVX2 `unsafe` (`#[allow(unsafe_code)]` at `curve/mod.rs:42`, `edwards64.rs:101,273`, `montgomery.rs:63`) despite `#![deny(unsafe_code)]` at the crate root (`lib.rs:3`).
  - Your current code uses upstream curve25519-dalek 4.
  - [inferred] There is no external audit of the new engine.
- **Unsafe counts** (keyword grep, non-comment): wacore-binary 4 (e.g. `stream.rs:370` lifetime-extending deref, `zlib_pool.rs:123` `set_len`, `jid.rs:1221` `from_utf8_unchecked`), wacore-libsignal 38 (all in `curve/`, confirmed by grep), waproto 5, noise 0, appstate 0.
- **Panics in decode paths** (heuristic: `unwrap`/`expect`/`panic!` before `#[cfg(test)]`; it misses slice indexing and arithmetic): `binary/src/decoder.rs:399` (1, invariant after packed decode); `appstate/src/decode.rs:104,105,209` (3, HMAC key/split invariants); `libsignal/engine/{codec,wire}.rs` 0; `protocol/legacy.rs` 4; noise 0. binary has a fuzz crate (`wacore/binary/fuzz`, targets `parse_jid`, `unmarshal_ref`) and proptest.
  - baileys-rs now turns worker panics into a 500 disconnect (`SHORTCOMINGS.md:39-41`). A panic in a swapped decoder would surface the same way.
- **Parity policy**: swapping Signal adopts 7.1.0 semantics: receiver-chain trim to 5, error texts (triage 1.9), retention. That conflicts with the "1:1 port of 7.0.2 / 7.1.0 on hold" rule. Each deviation would need a SHORTCOMINGS.md entry.
