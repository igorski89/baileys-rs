# Upstream 7.1.0 triage

Started 2026-12-06, when the user held the 7.1.0 port; on 2026-12-07 the port-early list below was approved (see Status). This file sorts 7.1.0's changes so that only settled changes visible to the server or callers get ported early.

## Status (2026-12-07)

The user approved porting the "port early" list in our own structure (contract: behaviour on the wire, for callers and in the stored state). Done:
- 3.2 `abc58ab`, 3.7 `94bfa24`, 2.5 `0beb677`, 4.1+4.2 `74c26d5`, 4.4+3.9 `7fac1ca`: pushed to master.
- 4.9 `33a6286`: on branch `media-conn-host`, not on master. It changes live history and app-state downloads and is not verified live.
- 4.9 checked live on a test account (2026-12-07): `media_conn` arrives before the connection opens, and the socket's host becomes the first one listed (a regional CDN host; `mmg.whatsapp.net` is listed last). A photo received on 2026-12-07 was served by both that host and `mmg.whatsapp.net` (range request); a history or app-state download through it is not yet observed. Upstream 7.1.0 has no fallback to `mmg` either. The branch is rebased onto master.
- 3.11 (`68539f6`): the top-level `skippedMessageKeyLimit` that 7.1.0 writes is accepted and kept. A row with more than 2000 keys in one chain (possible from 7.0.2 too, since libsignal 6 has no per-chain cap) is trimmed to 2000 on load (`f642936`); 7.1.0 keeps up to 4000 instead.
- SHORTCOMINGS lines for 3.4, 3.11, 3.3 and 3.8: in `68539f6`.
- 4.5 reported upstream with a reproducing test: WhiskeySockets/Baileys#3009. Still present on master `4d982a96cb` and in v7.1.1.
- 1.6 checked live (2026-12-07): a poll created on the test phone reached the companion with no `messageContextInfo` on the inner message, so its secret was dropped. Ported from master's `cf1b1ed`; master has not changed the unwrap since. Verified live after the port (image `78393ee`): a phone poll arrived with its `messageSecret`, and the connector's vote on it showed on both phones.
- v7.1.1 is triaged in `UPSTREAM_7.1.1_TRIAGE.md` (2026-12-08).

- 4.5 ported on 2026-12-14 with upstream's 7.2.0 fix for undecryptable messages (branch `port-7.2-rest`).

Not started: 1.3+3.12 and the "bigger" tier.

## Summary (2026-12-06, before porting)

At the time of writing nothing was ported; see Status above.

**Port early.** These are small, visible to the server or callers, untouched on master since 7.1.0, and checked against our code:
1. **4.9, media host (#2588):** fetch `media_conn` on connect, and download from the host WhatsApp assigned (one extra IQ per connect).
2. **3.2, `delete_sessions` resolves PN→LID**, as 7.1.0 does. Without it, the delete-and-rebuild step of retries misses sessions stored under the LID.
3. **3.7, tc-token history write in one transaction.**
4. **2.5, placeholder resend single-flight.**
5. **4.1, retry-counter key change and atomic increment; 4.2, retry-manager cap.**
6. **4.4 and 3.9, error shapes:** 409 for a duplicate id, `{msgId, timeoutMs}` on a timeout, a duplicate-answer warning, and an aggregated partial-encrypt warning.

**Port early, but carefully.** It changes which stored session rows are used, and one server-behaviour question is open. **Done 2026-12-28** as roadmap track 1 (branch `hosted-devices`), as in upstream 7.3.1, on by default; see SHORTCOMINGS, "Track 1":
- **1.3 + 3.12, device 99 and hosted addressing, with the final 7.1.0 `migrateSession`:**
  - Address device 99 on the hosted domain.
  - Keep `hosted.lid` on the LID side.
  - Make device-99 sessions migrate.
  - Don't overwrite a live LID session.
- Open question: does the server ever list device 99 without `is_hosted`? Still unknown; upstream (7.1.0 to 7.3.1) addresses it on the hosted server either way, and so does this port now.

**Likely a present-day bug, not settled upstream:**
- **1.6, `deviceSentMessage` context.** Port it from master's `cf1b1ed` after a live check: a poll created on a test phone, then a vote on it through the connector.

**Bigger; port after the releases settle:**
- **4.8, app-state rewrite:** one collection per IQ, a save per page, snapshot retries. This is the biggest wire-visible change.
- **1.8 + 1.7, message-secret add-ons and Meta AI replies.** This changes events and connector output.
- **4.10, opt-in connection lifecycle.** Ported 2026-12-28 (track 7B), opt-in.

**Don't port as is:**
- **4.5, upstream's idempotency cache.** `upsertMessage` runs `processMessage` for every message, CIPHERTEXT stubs included, and the guard marks (id, sender) first. So the real message recovered after a retry within 10 minutes loses its effects. Could be reported upstream, with the user's OK.

**Nothing to port** (rows marked js-only or "does not exist"): the WebAssembly bridge, compatibility with JS-libsignal records, and most of the H/M locking findings. Rust's single-transaction store and actor already cover them.

**Not yet in SHORTCOMINGS** (all added in `68539f6`):
- 3.4: the identity write is atomic with the decrypt.
- 3.11: skipped keys are capped per chain.
- 3.3 and 3.8: races that also exist in 7.1.0.

**Open checks:**
- 0.1: `toJSON` and Long at both tags.
- 3.11: can 7.1.0 auth state (raw bridge bytes) be imported?
- 3.14: do we want a migration path from upstream's auth stores?
- 3.15: M1 and M4 have no description.

## Scope

- Range: `v7.0.2` (`161a8bf`) → `v7.1.0`. v7.0.2 is an ancestor of v7.1.0. The range has 207 commits.
- baileys-rs is ported up to v7.0.2 plus `4ac0017` (README).
  - `0af2386..v7.0.2` (28 commits) is all listed as ported.
  - Spot check: `f593da9` (Curve.verify returns its result). `crypto::verify_signature` returns a bool (`src/crypto.rs:117`).
  - Already handled from inside the range:
    - `4ac0017`: ported.
    - `d17dfc5` (pollResultSnapshotMessageV3 is field 115): already in `proto/WAProto.proto`.
- "Settled" evidence: `origin/master` is 77 commits past v7.1.0 (as of 2026-12-06). Each row notes whether master changed its files again.

## Classes

- **server**: changes what goes over the wire, or how server input is handled.
- **caller**: API, events, errors, or the stored auth format.
- **js-only**: JavaScript runtime or packaging. Nothing to port.
- **race**: a race upstream fixed that may exist in Rust independently. Each needs a baileys-rs file:line before it can be closed.

Verified-by markers (at the end of each row): **[code]** = I read the baileys-rs code; **[agent]** = a subagent read it and cited file:line, not re-checked by me unless the row says so; **[upstream]** = upstream's commit message or diff, not checked against our code or live; **[open]** = not checked yet.

## Step 2: protocol data, compared by value

| Table | 7.0.2 → 7.1.0 | baileys-rs |
|---|---|---|
| Binary token dictionary (single 236, double 4×256) | Identical. 7.1.0 takes it from `protococktail/binary` (dictVersion 3); 7.0.2 had it in `src/WABinary/constants.ts` | No change needed |
| WAProto.proto | Only change: `pollResultSnapshotMessageV3` 114 → 115 | Ours already has 115 and is a strict superset (57 added lines, 0 missing; see SHORTCOMINGS "Schema additions") |
| Media HKDF info, MEX query ids, AB props, WAM | Newly shipped in `packages/proto/data`. Baileys 7.1.0 imports only `binary` from protococktail. Its own WAM constants are unchanged | No change needed |

Master after 7.1.0: no changes to `binary.json`, `WAProto.proto`, `media.json` or `mex.json`.

Our `proto/tokens.json` also matches 7.1.0's dictionary exactly (single 236, double 4×256, 0 differences). **[code]**

| # | Upstream | Class | What changed | baileys-rs today | Master after 7.1.0 | Effort | Recommendation |
|---|---|---|---|---|---|---|---|
| 0.1 | `0a3929f`, `158ce74`, `02e0888` (protobuf bindings from protococktail; Long set up for ESM) | caller | Same generator and flags as 7.0.2 (`pbjs -t static-module --no-beautify -w es6 --no-bundle --no-delimited --no-verify`). Whether `toJSON` of int64, bytes and enums is unchanged depends on Long being set up at runtime | `Event::upstream()` reproduces 7.0.2's protobufjs JSON (SHORTCOMINGS "Upstream JSON conversions") | master added BigInt conversion tests (`a37cfbb`) | small check | Before porting anything that changes events, run one message with an int64, bytes and an enum through `toJSON` at both tags **[open]** |

## Rows

(filled in per behaviour cluster below)

### Cluster 1: signature checks, device addressing, message unwrapping, Meta AI, add-ons

| # | Upstream | Class | What changed | baileys-rs today | Master after 7.1.0 | Effort | Recommendation |
|---|---|---|---|---|---|---|---|
| 1.1 | `3b310f9`, `893e534` (signature part) | js-only | Fix a bug the WebAssembly bridge introduced inside this range: its verify returns false instead of throwing, and the result was ignored. 7.0.2 had already fixed the JS side (`f593da9`) | All 6 call sites use the result: `src/noise.rs:277`, `:292`, `src/connection.rs:374`, `src/auth/mod.rs:234`, `src/signal/group.rs:232`, `src/signal/direct.rs:342`. `crypto::verify_signature` returns bool (`src/crypto.rs:117`) | untouched | none | Nothing to port. Not a security gap for us **[code]** |
| 1.2 | `3b310f9`, `3be3a11` (domain per device) | server | A hosted device no longer moves later devices to the hosted server | Already backported (`src/usync.rs:561-567`, SHORTCOMINGS "USync and device cache") | `signal.ts` untouched | none | Done **[code]** |
| 1.3 | `0f964dd`, `893e534` (device 99) | server | Device 99 is always addressed on the hosted domain. A user already on `hosted.lid` stays on the LID side (`HOSTED_LID`), not plain `HOSTED` | **Gap.** `src/usync.rs:565-567` rewrites only when the device has `is_hosted="true"` (parsed at `src/usync.rs:168`), and maps any domain other than 1 to 128. A device-99 entry without `is_hosted` becomes `user:99@s.whatsapp.net` or `@lid`, which `signal::Address::from_jid` rejects (`src/signal/mod.rs:70`), so that device fails to address instead of being reached. A `hosted.lid` (129) user becomes `hosted` (128). The Signal address includes the domain (`user_128` vs `user_129`, `src/signal/mod.rs:73-77`), so fixing this moves those devices to a different session key; the old sessions would be rebuilt through a pre-key fetch. Not known: whether the server ever lists device 99 without `is_hosted` | `signal.ts` untouched. Hosted fixes elsewhere on master are for calls (`9582ee7`, `85edd5d`) | candidate; small code, but the session-address change needs care (upstream needed `ff1fc57`, `5389bd6`, `c660c70` around hosted sessions) | **Done 2026-12-28** (track 1, branch `hosted-devices`): `usync::extract_device_jids` as 7.3.1, checked against its `extractDeviceJids` (`tests/hosted.rs`) **[code]** for our side, **[upstream]** for server behaviour |
| 1.4 | `893e534` (DuplicatedMessage) | js-only | The bridge's duplicate error is renamed so messages-recv acks a replayed stanza with 487 | Our decrypt errors don't go through the bridge. Ack-487 on duplicates is unchanged from 7.0.2 | — | none | Nothing to port |
| 1.5 | `893e534`, `f52c3389`, `ba0b195`, `7412eab` (legacy sessions) | js-only | Read and write sessions and sender keys in the pre-WASM JS libsignal shape, so users can roll back | We store our own records in SQLite; no JS libsignal shapes | — | none | Nothing to port |
| 1.6 | `793d884`, then `cf1b1ed` on master | caller | When unwrapping `deviceSentMessage`, merge the outer `messageContextInfo` (messageSecret, messageAssociation, botMetadata, threadId, limitSharingV2, …) into the inner message. Upstream: the phone puts the context, and with it `messageSecret`, on the wrapper | **Gap.** `src/messages.rs:592-598` takes the inner message and drops the outer context. baileys-sqs learns polls for `vote_poll` from upserted messages and reads the secret from the unwrapped message (`baileys-sqs/src/polls.rs:39-56`, `:87`). If upstream is right, polls created on the phone are never learned, and voting on them through the connector fails. **Likely affects deployments today; not verified live** | **Amended on master** (`cf1b1ed`: now a full merge where inner fields win) → not settled | small | Port soon, from master's `cf1b1ed` version, not 7.1.0's. Verify live first with a poll created on the test phone **[code]** for our side, **[upstream]** for phone behaviour |
| 1.7 | `88d32b9` (+ `793d884`: `@bot` senders are 1:1) | server | Meta AI `msmsg` replies are decrypted with the secret of the message we sent the bot, then acked and upserted, instead of NACK 495. Still 495 when the parent or its secret is missing | Still NACK 495: `src/messages/incoming.rs:24-26`, `src/socket/incoming_messages.rs:45-48` | messages-recv touched only by call and newsletter fixes | medium (bot key derivation, getMessage lookup) | **Done 2026-12-27** (branch `addons-2a2b`, behind `Config::decrypt_addons` / `DECRYPT_ADDONS`): replies to prompts sent from the phone decrypt live; sending to Meta AI from the library is not supported (server ack 488, master-only feature). See SHORTCOMINGS, Track 2a/2b |
| 1.8 | `eec783f`, `5f97e9a` (message-secret add-ons) | caller | `decryptMessageAddon` covers every add-on kind: it looks up the parent secret through `getMessage`, tries JID candidates in WA's order, and validates the result. processMessage now emits poll votes and secret-encrypted edits on `messages.update`, encrypted reactions on `messages.reaction`, and encrypted comments on `messages.upsert` | Differences from 7.0.2, which we match: event responses were already decrypted in 7.0.2 and in ours (`src/socket/event_responses.rs:22`, `:83`). Poll-vote processing was commented out in 7.0.2 (`process-message.ts:737`), so we emit votes undecrypted (`decrypt_poll_vote` exists, `src/messages/encrypted.rs:97`). New for us: poll votes, secret-encrypted edits, encrypted reactions and comments, and the candidate-JID order and validation (event responses included) | `message-addon.ts` and `message-secret-crypto.ts` untouched | medium to large (new crypto for edits, reactions and comments; changes events and connector output) | **Done 2026-12-27** (branch `addons-2a2b`, ported from 7.3.1's `message-addon.ts` and `message-secret-store.ts`, behind `Config::decrypt_addons` / `DECRYPT_ADDONS`, opt-in as the user decided on 2026-12-26). Votes checked live; see SHORTCOMINGS, Track 2a/2b |
| 1.9 | `b66cd67`, and the WASM Signal path generally | caller | The CIPHERTEXT stub's `messageStubParameters` now carries the WASM core's error text, which can differ from libsignal 6's (e.g. Bad MAC wording); the retry patterns in `DECRYPTION_RETRY_CONFIG` are unchanged | We keep 7.0.2/libsignal 6 texts | — | none | Don't chase. Error text tracks the Signal implementation, not the protocol **[upstream]** |


### Cluster 2: small files, Stage 9, already-ported follow-ups

| # | Upstream | Class | What changed | baileys-rs today | Master after 7.1.0 | Effort | Recommendation |
|---|---|---|---|---|---|---|---|
| 2.1 | `4ac0017` (media 304, trusted host, Range header; link-preview body limit, 304, global dispatcher) | server | Review follow-ups to 7.0.2 | Ported (README, SHORTCOMINGS) | — | none | Done **[code]** |
| 2.2 | `Defaults/index.ts` | js-only | `DICT_VERSION` now comes from protococktail; still 3 | unchanged | — | none | Nothing to port **[upstream]** |
| 2.3 | #2579 `runDetached` | js-only | Detached promises log their rejections | Rust logs detached task errors at each spawn site; panics are now supervised (`src/socket/supervisor.rs`, `d66c171`) | — | none | Nothing to port **[code]** |
| 2.4 | #2579 single-flight `refreshMediaConn` | race | Two refreshes of an expired `media_conn` raced | Single-flight already: the cache lock is held across the query (`src/socket/media.rs:21-45`) | — | none | Does not exist in Rust **[code]** |
| 2.5 | #2579 single-flight `requestPlaceholderResend` | race (server) | Two callers for the same id could both see no entry and both send a placeholder resend | **Exists.** `get` and `set` are separate awaits (`src/socket/retries.rs:168-172`); callers are the per-message spawn (`src/socket/incoming_messages.rs:196`) and the retry manager's phone request (`src/socket/retries.rs:308-313`). Result: a duplicate resend request to our phone | messages-recv touched only by call and newsletter fixes | small | Port early (a per-id lock or a check-and-set) **[code]** |
| 2.6 | `Socket/Client/websocket.ts` | js-only | Stop forwarding events from an already-closed socket on reconnect (part of the lifecycle work) | The actor owns its WebSocket; a new connection is a new actor | — | none | Nothing to port **[code]** |
| 2.7 | `Utils/history.ts` (+ #2588) | server | History downloads take the socket's media host | See the #2588 row | — | — | — |

### Cluster 3: storage and Signal (Stages 1–5, 10; Signal commits in `packages/whatsapp-rust-bridge` and `libsignal.ts`)

Master after 7.1.0: `Signal/`, `tc-token-utils.ts`, `signal.ts`, `packages/core`, `packages/libsignal` and the bridge are untouched except for packaging (`279c739`). Master's call-session migration fixes (`85edd5d`, `0c46c45`) are in `messages-recv.ts` and listed in the appendix.

Only `deleteSession` changed its address resolution. In 7.0.2 every other operation already resolved PN→LID through the storage layer (`resolveLIDSignalAddress` in `loadSession`, `storeSession`, `loadIdentityKey` and `saveIdentity`).

Context: every Signal operation in baileys-rs is one IMMEDIATE SQLite transaction on one connection behind a mutex (`src/auth/store.rs:189`, `:286-307`). A nested transaction reuses the outer one (`store.rs:533-538`). So most of upstream's per-record JS locking has nothing to port.

| # | Upstream | Class | baileys-rs today | Verdict | Effort | Recommendation |
|---|---|---|---|---|---|---|
| 3.1 | H0/H4/H10 (#2572) locking | js-only | Decrypt, encrypt, group, delete and migrate are each one transaction (`src/signal/direct.rs:763-814`, `:732-751`, `src/relay/transaction.rs:44`, `src/signal/group.rs:307-313`, `direct.rs:825-836`, `src/signal/migration.rs:119`) | Does not exist | none | Nothing to port **[agent]** |
| 3.2 | 7.1.0 `deleteSession` resolves PN→LID first (`7c556f0`) | caller/server | `delete_sessions` deletes the literal address (`src/signal/direct.rs:825-836`). Callers pass PN jids (`src/socket/retries.rs:290`, `src/socket/incoming_receipts.rs:160`, `:175`, `:189`), so a session stored under the LID survives the "delete and rebuild" step of retries | Behaviour change; Rust matches 7.0.2 | small | Port early. It affects retry recovery for migrated contacts **[agent], re-checked myself** |
| 3.3 | Address resolved before the transaction (send vs receive-side migration) | race | PN→LID resolution happens before the lock (`direct.rs:708-713`, `:733`, `:762`; `relay/transaction.rs:39-43`). The send path does not hold `message_lock`, so a send can pick a PN row that a concurrent migration then deletes → NoSession for that device | Exists, **also in 7.1.0** (`wireAddress` runs before `transactWith`) | small–medium | Beyond 7.1.0. Note it in SHORTCOMINGS; fix only if seen in the wild **[agent]** |
| 3.4 | H1 + H3 (#2573) | race in JS | The identity write, session reset, session save and pre-key delete are one transaction; a failed decrypt rolls back the identity write too (`direct.rs:772-809`, `store.rs:302`). 7.0.2 committed the identity before decrypting | Does not exist. Rust already behaves like 7.1.0, which differs from 7.0.2 and is **undocumented** | none | Add a SHORTCOMINGS line **[agent]** |
| 3.5 | H2/M3 (#2571), H6 (#2574) | js-only | Pre-key validation and write happen in the same transaction (`store.rs:584-594`, `:517-530`). Caches write the store first (`store.rs:672-686`, `mapping.rs:226-229`, `migration.rs:197-200`) | Does not exist | none | Nothing to port **[agent]** |
| 3.6 | H8 (#2573), M11 (#2573) | race in JS | `handle_message` holds the global `message_lock` for online and offline messages (`src/socket/incoming_messages.rs:24`, `:288`; `src/socket/dispatch.rs:112`), and migration repeats safely (`migration.rs:174-181`). Identity refreshes run under `notification_lock` and are debounced atomically (`src/socket/notifications.rs:325-358`) | Does not exist | none | Nothing to port. **If per-chat locking (5.8) is ever ported, H8 becomes real** **[agent]** |
| 3.7 | tc-token index (`691cb7b`, #2587) | race | `store_from_iq`, `mark_issued` and `prune` each use one transaction (`src/privacy.rs:328-357`, `:426-443`). **`store_from_history` reads tokens and the index (`privacy.rs:376`, `:402-406`) and writes later with a separate `set` (`:413`)**, on the message worker, while other writers run on the notification worker, the send task and the actor. A concurrent index entry is lost, and a fresher IQ token can be overwritten by an older history token | Exists | small (one `transaction_with_error`) | Port early **[agent], re-checked myself** |
| 3.8 | M2 (`76a99d0`, #2587) | caller | Already split: `allocate_prekeys` advances only `next_pre_key_id` (`store.rs:550-567`), and `mark_prekeys_uploaded` runs after a valid server answer (`src/socket/actor.rs:1113-1121`). New overlap: a retry receipt during an in-flight upload takes id `first_unuploaded`, the first key of that batch (`actor.rs:438-450`), so one pre-key goes to both the peer and the server | M2 does not exist. The overlap exists in Rust **and in 7.1.0**; 7.0.2 didn't have it | small, optional | Beyond 7.1.0; SHORTCOMINGS if fixed **[agent]** |
| 3.9 | Partial-encrypt aggregation (`6f85c74`, #2587) | caller | All-fail → `AllEncryptionsFailed { failures }`, status 500 (`src/relay.rs:36`, `:384-394`). Each failure is logged (`src/socket/relay.rs:397-429`). There is no aggregated "partial encryption failure" warning, and the failures aren't returned from a send | Mostly present | small | Port with the next batch (log text plus optional return) **[agent]** |
| 3.10 | `2c6742b`, `7f0e976`, `67c001a` (closed sessions) | js-only | Restores 7.0.2 behaviour inside the WASM path; Rust already matches (`direct.rs:788-809`, `:772`, `:393-397`) | — | none | Nothing to port **[agent]** |
| 3.11 | `8fceeee` skipped-key retention | caller (stored session) | Rust evicts skipped keys above 2000 per chain (`direct.rs:568-572`); libsignal 6 has no per-chain cap. That is an **undocumented** deviation from 7.0.2, roughly matching 7.1.0 | — | none | Add a SHORTCOMINGS line. Separate question: can 7.1.0 auth state (raw bridge bytes) still be imported? **[agent]**, core limits **[upstream]** |
| 3.12 | `5389bd6`, `c660c70`, `67c001a` (final 7.1.0 `migrateSession`) | caller/server | Device 99: Rust looks up `user.99` but stores it as `user_128.99` (`migration.rs:128-160`, `src/signal/mod.rs:66-82`), so a device-99 session effectively never migrates. A live LID session is overwritten by the PN copy (`migration.rs:93`, `:174-181`); 7.1.0 skips a target with an open session (`libsignal.ts:347`) and falls back to device ids from stored sessions when there is no device list (Rust: nothing, `migration.rs:121-123`) | Behaviour change; Rust matches 7.0.2 | medium | **Done 2026-12-28** (track 1, branch `hosted-devices`): 7.3.1's `migrateSession` (with `158ea16`'s cache removal, `d61eec8`'s session-id index and the status rows), checked against it (`tests/migration.rs`, `tests/hosted.rs`) **[agent]** |
| 3.13 | H5 (with H3) cross-type atomicity; M5 writes after a transaction seals | js-only | One SQLite transaction per operation; a transaction is a closure, so nothing can write to it after it commits (`store.rs:286-307`, `:533-538`) | Does not exist | none | Nothing to port **[code]** |
| 3.14 | H7 (#2575) atomic multi-file writes; new `useSqliteAuthState` (`creds(key,value)`, `signal_keys(type,id,value)`) and `migrateAuthState` | caller (stored format) | Rust has its own SQLite store; it doesn't use upstream's multi-file store | Atomic writes: n/a. Importing upstream stores (multi-file or the new SQLite one) into Rust is a separate question | unknown | Check when porting whether a migration path from upstream's stores is wanted **[open]** |
| 3.15 | M1, M4 | — | No description found in the stage PRs, commit messages or v7.1.0 sources | — | — | Unknown **[open]** |

### Cluster 4: socket and receive path (Stages 6–8, 10; #2588; app state; lifecycle)

| # | Upstream | Class | baileys-rs today | Verdict | Effort | Recommendation |
|---|---|---|---|---|---|---|
| 4.1 | H9 (#2576) + retry key change | race (very low) + server | The counter's get and set aren't atomic (`src/socket/retries.rs:45-51`), but the two paths use different keys. 7.1.0 also changed the key for a message without a participant from `"undefined"` to participant → remoteJid → `from`; Rust still uses `"undefined"` (`retries.rs:252-256`) | Exists structurally; the key change is a real difference | small | Port the key change with an atomic increment **[agent]**; the key change re-checked myself (`messages-recv.ts:679` at v7.1.0) |
| 4.2 | M12 (#2576) | memory | Retry-manager caches have only a TTL, no size cap (`src/retry.rs:234-235`) | Exists | trivial | Port (cap 10,000) **[agent]** |
| 4.3 | M6, M10 (#2577) | js-only | No listener runs inside a flush (`src/socket/events.rs:165-211`, `:306-313`). Noise is owned by the actor, with a fresh nonce per call (`src/noise.rs:405-410`) | Does not exist | none | Nothing to port **[agent]** |
| 4.4 | M9 (#2578) + 7.1.0 `socket.ts:211-224` | caller | Timeout → `Error::Timeout` (408) without `{msgId, timeoutMs}` (`actor.rs:1491-1497`). A caller-supplied id already pending → `Error::PendingLimit`, no status code (`actor.rs:503-507`); 7.1.0 throws 409 `{msgId}`. A duplicate server answer is silently ignored; 7.1.0 warns | Mostly matches; gaps: 409, data, warning | small | Port with the next batch **[agent]** |
| 4.5 | M8 (#2578) idempotency cache | caller | No guard: redelivered plaintext stanzas and placeholder/PDO recoveries can be processed twice (`src/socket/group_effects.rs:58-229`). **But upstream's guard marks a CIPHERTEXT stub as processed, so the real message that arrives after the retry within 10 minutes has its effects skipped** (`process-message.ts:454-470`, `chats.ts:1123`, `messages-recv.ts:1899/1976` at v7.1.0) | Exists; upstream's fix looks like a regression | medium | **Do not port as is.** Wait and see whether upstream exempts stubs; consider reporting it upstream (needs the user's OK) **[agent]**; the upstream guard and the unconditional `processMessage` call re-checked myself |
| 4.6 | M7 (#2578), superseded by `65c39a6` | caller | A patch MAC mismatch logs and `break`s, keeping a partly advanced state (`src/app_state/codec.rs:536-545`). This only matters with `app_state_mac_verification.patch` on (off by default, as upstream) | Exists only when verification is on | small | Fold into 4.8 **[agent]** |
| 4.7 | Per-chat `messageMutex`/`receiptMutex`, per-collection app-state lock (#2587) | perf | Global locks and single workers (`incoming_messages.rs:24`, `:283-291`; `src/socket/mod.rs:999-1009`; `src/socket/app_state.rs:93`, `:346-357`) | Rust serializes globally | medium–large | Parity before performance: don't port now. If ported, H8 (3.6) must come with it **[agent]** |
| 4.8 | `65c39a6` app-state pages in the core; `a1ace04` stop sync from a closed connection | **server** | 7.1.0 sends **one collection per IQ** under a per-name lock, saves after each page, sets `return_snapshot` on every retry, gives up after `MAX_SYNC_ATTEMPTS`, and throws 409 from `appPatch` for an unsynchronized collection (`chats.ts:599-690`, `:879` at v7.1.0). Rust follows 7.0.2: one batched IQ for all collections and one commit at the end (`src/app_state/sync.rs:192`, `:336`). Closed connection: Rust aborts on a failed query, but nothing re-checks between the last query and the commit (`sync.rs:336`, `app_state.rs:348`) | Behaviour change; Rust matches 7.0.2 | large | **Biggest wire-visible item.** Port after the releases settle; needs fixtures from 7.1.0+ (the logic now runs in WASM) **[agent]**, IQ shape re-checked myself |
| 4.9 | #2588 media host | **server** | Downloads use the caller's host, then the message URL's host, then `mmg.whatsapp.net` (`src/media.rs:197`, `:252-267`). Socket downloads, history (`src/socket/protocol_messages.rs:111`) and app-state blobs (`app_state.rs:47`, `:500`) pass no media-conn host. `media_conn` is fetched only on upload (`src/socket/media.rs:79`). 7.1.0 fetches `media_conn` right after login (`socket.ts:1467-1482`) and downloads through that host | Exists | small–medium | **Port early**: one extra IQ per connect plus the CDN shard WhatsApp assigned **[agent]**, re-checked myself |
| 4.10 | `a2121c7` opt-in lifecycle (`autoConnect:false`, `connect`/`disconnect`/`destroy`, reconnect policy, `sock.status`, `initiatedBy`) | caller, opt-in | One `Socket::connect` per connection; callers reconnect themselves. The default upstream path is unchanged. `SHORTCOMINGS.md:11` and `README.md:84` say reconnecting is left to callers "as upstream", which is now true only of the default mode | No equivalent; not required | medium | Defer; update the two doc lines when 7.1.0 is ported **[agent]**. **Ported 2026-12-28** (track 7B, branch `connection-lifecycle`) as 7.3.1 has it, opt-in through `Socket::new`; see SHORTCOMINGS.md, "Track 7B" |
| 4.11 | `01c1c50` `sock.user` stays current | js-only | No `user` getter | — | none | Nothing to port **[agent]** |

## Appendix: master after v7.1.0 (77 commits, subjects only, not analysed)

Commits that may be visible to the server or callers, for the "settled" judgement and the next triage round:
- Newsletters: `e2e0400` send channel edits and deletes like WhatsApp Web; `996ca97` require the server ID for channel revokes; `4be07c3`, `0063d85`, `1b16dd9`, `8aa2640` acknowledgement correlation; `086e13e`, `98be6f2`, `f953638`, `5efe706`, `d699566` media upload handles and metadata; `bd60209`, `4f94e11` poll and subscriber metadata; `2beb082` media association metadata.
- Calls: `85edd5d` migrate caller sessions and order events per call; `0c46c45` retry caller session migration with the device PN; `9582ee7` map hosted call creators; `0a0fcd4` retain call metadata through timeout.
- Decoding: `cf1b1ed` preserve context on linked-device echoes (amends row 1.6).
- Media: `1e01a89` opt-in HD dual uploads; `14a9b18` video thumbnail paths to ffmpeg.
- Version: `03d0685` serve the WhatsApp Web version to older releases again; `6f17de2` merge all supported version request header formats; `7f00319` share the version lookup.
