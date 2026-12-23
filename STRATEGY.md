# baileys-rs strategy after the 1:1 port (2026-12-07)

Status: approved by the user on 2026-12-07 (answers in §7). Claims are marked:
- **[measured]**: run or counted today;
- **[read]**: read from code, not run;
- **[judgement]**: opinion.

## Status (2026-12-11)

Image `1f24f4e` (digest `sha256:fa05f2af…`) passed its canary (test container from 2026-12-08 21:47 UTC; about 20.7 h clean before a host Docker outage recreated it, then clean again; chalet-chat clean for 24 h). The only failed publishes were 5 connection-status events during host DNS outages. It went to prod on 2026-12-10 09:42 UTC with the user's OK. The deploy ran with a locked vault, so `AUTH_TOKEN` was empty until a redeploy at 22:08 UTC; healthy since. Rollback digest: `sha256:ea98be28d06a4349a53ba0917075e3ad29681ed621d0aefbb42c5f8c063c6bc2`. The image contains:
- `1506160` + `97101e6`: sessions with more than 512 chains (about 511 turns of one conversation) failed to load for good; now pruned losslessly, keeping the newest 5 closed chains.
- `84ab988`: a redelivered direct message is nacked and dropped as upstream does, instead of triggering a retry and a duplicate.
- `dbf875c`: pre-v1 session rows are migrated as libsignal does, instead of rejected.
- `950357a`: 6.17-era sender keys import (found by upstream's migration matrix).
- `200aaab`: an empty `chatstate` is handled as 7.0.2 does.
- `3209fdd`: session chains keep creation order.
- `9b0574c`: the connector publishes queued events on SIGTERM.

Step by step (§6):
1. **Tests:** done. Oracle check script (`scripts/oracle-check.sh`), upstream's migration matrix over 19 releases (`tests/upstream_migration.rs`), mutation smoke test (`tests/fuzz_smoke.rs`), connector smoke tool (`smoke`, not yet run live), release steps with a 24-hour canary (`RELEASING.md`). Updating the 19 generators for 7.1 is left for when a 7.1 row is ported.
2. **wacore experiment:** done; see `WACORE_EVALUATION.md` ("Experiment").
3. **Message loss:** SIGTERM drain done. Durable inbox in progress on branch `durable-inbox`: step 1 (a stanza's parts decrypt in one store transaction, `07d98ff`) is done. Replay stays off for mimi until its consumer has a duplicate guard.
4. **v7.1.1 triage:** done (`UPSTREAM_7.1.1_TRIAGE.md`). Rows 1, 5 and 6 were ported early, with the user's OK, and merged to master as `4823e57`; in image `d1285e3`. Both 24-hour canaries passed on 2026-12-12 (mimi's test container on `d1285e3`, chalet-chat on `4823e57`).
   **v7.2.1 triage:** done (`UPSTREAM_7.2.1_TRIAGE.md`). Rows 1–6 and 3a ported early, with the user's OK, with the connector's empty-`AUTH_TOKEN` rule. Merged to master as `cc8abb8` on 2026-12-14, with the user's OK. Rows 2 and 3 change what goes to the server and need a live check on the test container.
   **The rest of 7.1.0 to 7.2.2:** approved on 2026-12-14 without waiting for the settle dates. The small rows go on branch `port-7.2-rest` (all done on 2026-12-14, not merged); app-state sync, hosted devices and each new feature get their own branch.
   **v7.2.2 triage:** done (`UPSTREAM_7.2.2_TRIAGE.md`), rows 1-8 ported early, with the user's OK, and merged to master on 2026-12-14. The image goes to the test container after `cc8abb8` (7.2.1) has passed its backlog test and 24-hour canary. The critical advisory (GHSA-gr39-hf76-ppfv) does not affect us; never port 7.1.1 row 7. Needs one supervised link by phone code before `:latest`.
5. **Restructuring:** first round done on branch `restructure` (2026-12-22, not merged). Scope and what's left are in `SOCKET_INVENTORY.md` ("Round 1"):
   - an inventory of `src/socket/` by layer;
   - upstream's close-code names (`connection::disconnect_reason`);
   - `socket::Error` is `#[non_exhaustive]`;
   - side tasks log and count panics;
   - queue depth is exported, with a backlog warning, instead of bounding the queues;
   - group and community IQs are built by pure functions.

## 1. Where we are

- **Size.** **[measured]**
  - Library: 36k lines. 11.8k are in `src/socket/` (connection actor, workers, glue) and 24.2k elsewhere (protocol, crypto, Signal, storage). 17 of the 75 files outside `socket/` use tokio, files, HTTP or SQLite directly.
  - Tests: 28.8k lines, 414 tests, and 58 fixture generators that run upstream's TypeScript to produce expected outputs.
  - No fuzzing and no property tests. 175 `unwrap`/`expect` calls in `src/`, not yet sorted into safe invariants and real risks.
- **Baseline.** 7.0.2 plus 10 changes taken from 7.1.0 and later master. "Parity with 7.0.2" no longer describes master exactly. **[measured]**
- **Callers.** **[measured: chalet-chat-1b's answer]**
  - The baileys-sqs connector, used by mimi.
  - chalet-chat, which links the library directly. It uses about 25 socket methods and 19 typed events, and matches some errors by their text.
  - chalet-chat stores every event's upstream-shaped JSON (`Event::upstream`, `proto_json`) in customer archives and replays them later. A change to that shape is costly; breaking Rust API changes are fine with a migration note.
- **Upstream pace.** **[measured]**
  - v7.0.2→v7.1.0: 207 commits. Behaviour code is about 11k lines: Signal 5.0k, Utils 4.6k, Socket 1.8k, WABinary 1.3k. Much more is generated protobuf, packaging and the new Rust bridge (about 20k).
  - v7.1.0→v7.1.1: 107 commits, two days later. Behaviour is mostly in Socket (1.4k) and Utils (0.4k). The in-tree `WAProto.proto` was removed; the schema now comes from upstream's `protococktail` workspace package, still at the same WhatsApp Web build our schema came from (2.3000.1029496320).
  - Upstream's jest test files went from 36 (v7.0.2) to 88 (v7.1.1).
  - Of the 43 rows in the 7.1.0 triage: 12 js-only (nothing to port), about 14 caller-visible, about 9 server-visible, about 8 races, and the rest perf or memory. 10 are ported.
- **Upstream as our test oracle.** **[measured]**
  - Against v7.0.2 (control), 57 of 58 generators run. The one failure is a scratch-setup artefact.
  - Three generators aren't deterministic (`direct`, `media_processors`, `migration`: random keys), so for them a fixture diff is noise.
  - Against v7.1.1, 39 of 58 run once `protococktail` (the schema package upstream split out) resolves. The 19 failures are real upstream code moves: renamed functions, moved files, new types. Each needs its generator updated.
  - That 39 overstates the oracle: 42 generators load libsignal and the old bridge from our own pinned tool folder (`.cache/fixture-tools`), not from the tag. So `direct`, `group` and other Signal-related ones still describe the old engine even when they "run" at 7.1.1.
  - Unexplained: at v7.0.2 itself, `message_generation`, `presence` and `utilities` came out different from our committed fixtures in both runs. That has to be understood first.
  - The crypto generator needs upstream's native `baileys-core` built locally. In 7.1 that core computes Signal, noise and app-state values, so without a local build the oracle covers only the TypeScript layers. Building it has not been tried.
  - At least 8 stable fixtures change between v7.0.2 and v7.1.1 (a floor, since 19 generators didn't run): `encrypted_messages`, `group_effects`, `media_preparation`, `messages`, `newsletters`, `notifications`, `phone_protocol` and `relay`. Those diffs are a concrete to-do list for checking the triage.
- **Upstream's JSON for 64-bit numbers** is still decimal strings in 7.1.1 (its new `proto-tojson-long` test), matching ours. **[measured, one test read]**

## 2. Backporting upstream: a standing routine

Make the 7.1.0 triage the routine for every release; v7.1.1 is the pilot. **[judgement]**

1. **Unit:** one behaviour change on one surface (wire, callers, stored state), not a commit or a file.
2. **Classify:**
   - server;
   - caller;
   - stored;
   - race (needs a file:line here before it can be closed);
   - js-only (skipped).
3. **Three lanes**, because changes arrive three ways:
   - **TypeScript behaviour**: socket, utils, message handling. The fixture oracle and upstream's jest tests cover it.
   - **Engine pin bumps**: Signal, noise and app-state now change when upstream bumps its wacore pin, not through TypeScript diffs. Every bump needs reading on its own. This ties the wacore decision (§3) to backporting.
   - **Schema and version data**: the protobuf schema, the WA Web version, tokens. Upstream now ships the schema as its `protococktail` package, with CI that can update it from new WhatsApp Web builds; in 7.1.1 it was held at the build we already have. We keep our own schema file (upstream's extractor output can't replace it), so merging schema updates is a separate, periodic job.
4. **Settle rule:** port a change once it has stood unchanged on upstream master for **two weeks**, or sooner if it fixes a problem we see live.
   - `793d884` was revised on master within a day (`cf1b1ed`).
   - 4.5 turned out to be an upstream bug (#3009).
5. **Evidence per change:**
   - a test with a negative check;
   - a regenerated fixture where a generator runs;
   - otherwise upstream's own jest test, ported;
   - a live check on the wa-lab rig where upstream's claim is about the server or phone.
6. **Baseline:** it moves to a tag once that tag's triage has no open "port" rows. PORT_STATUS then says "7.1.x".
7. **Upstream bugs** we find are reported, with your OK each time.

The one-time cost is fixing the 19 generators for the 7.1 layout and deciding about the native core. That size is not yet known. **[judgement]**

## 3. Architecture: three layers

Idiomatic Rust and easy backporting pull against each other, so split by layer. **[judgement]**

| Layer | What | Rule |
|---|---|---|
| **Protocol core** | binary codec, noise, Signal, app-state codec, message building and parsing, stanza builders | Stays mapped to upstream's behaviour and fixtures, module by module, so each upstream change has an obvious home. Becomes pure over time: no tokio or I/O, inputs in, outputs and effects out. |
| **Runtime shell** | connection actor, workers, queues, storage, retries (`src/socket/`) | Designed freely: upstream's counterpart is the Node event loop. Goals: typed errors, bounded queues, supervised tasks, no lost work. |
| **Compatibility edge** | `Event::upstream`, `proto_json`, connector JSON, the stored auth format | Pinned to a named upstream tag. Additive changes are allowed; today's poll fix added fields, for example. Anything else (renames, removals, type changes) is versioned and flagged to both callers. |

- **Inventory first:** how much protocol logic sits inside `src/socket/` hasn't been measured file by file. **[not measured]**
- **Typed errors** for callers, additive, with a migration note. chalet-chat asked for these.
- **wacore** (the `whatsapp-rust` crates) is the one structural fork. Since 7.1, upstream's Signal, noise and app-state run on them.
  - **For:** we'd share upstream's engine, the core would shrink, and engine pin bumps would become version bumps for us too.
  - **Against:**
    - it's a 0.x crate, with breaking releases about every 3 months;
    - it has one main author;
    - session import is slightly lossy (only the newest 5 receiving chains are kept);
    - it brings a second generation of crypto crates.
  - **Decide by experiment, not by reading:** run the out-of-tree test in `WACORE_EVALUATION.md` (our stored sessions → wacore → back). Because of lane 2 above, it belongs early, not "whenever convenient".
- **No rewrite.** Moves are incremental, behind the existing tests, and never share a commit with a behaviour change.

## 4. Resilience

Ranked.

1. **Messages that can vanish.** Today there's no observed loss from this, but the path exists.
   - The library sends the delivery receipt for an incoming message in its worker. The connector publishes to SQS later, from an in-memory queue. A kill between the two would lose the message: the server won't resend it, and the ratchet has moved on.
   - The recent disk-full incident, which killed Docker and mimi's prod container, was exactly that kind of kill. Whether it lost a message isn't known.
   - chalet-chat writes its own inbox later still, so the same gap exists at its boundary.
   - Whether upstream Baileys and the TS connector have the same gap has not been checked.
   - Fix direction: a delivery contract in the library. Events go into a durable outbox in the session database, in the same transaction as the decrypt, and the caller deletes them once they're stored safely. Both callers benefit. **[judgement]**
   - The one past loss on record ("lost inbound messages on OLD") had a different cause: WhatsApp-side, a contact's stale device list.
   - **Traced 2026-12-08.** For each incoming stanza: each `enc` child is decrypted in its own store transaction (ratchet committed), then the delivery receipt is sent, then `messages.upsert` is emitted, then the connector queues it in memory and publishes to SQS. A failed SQS send is logged and dropped. If the process dies after the commit but before the receipt, WhatsApp redelivers the stanza, and the used key makes the decrypt fail. Upstream 7.0.2 then nacks it (487) and drops it, and since 2026-12-08 so does baileys-rs (before, it sent a retry receipt). So the loss window starts at the ratchet commit, not at the receipt; only the durable inbox, written in the same transaction, closes it.
   - **Done:** on SIGTERM, which every deploy sends, the connector now closes the connection and publishes the events emitted before the close (`9b0574c`); a message mid-processing at that moment can still be missed. A crash, OOM kill or SIGKILL, and failed SQS sends, still lose events.
   - **Durable inbox: built (2026-12-22), always on since 2026-12-23; see DURABLE_INBOX.md. The original design below is history:**
     - Opt-in library setting. The decrypted message is written to a new table in the same transaction as its ratchet commit, so nothing changes on the wire.
     - Callers get `pending_messages()` and `confirm_messages(keys)`. On reconnect, unconfirmed messages are emitted again (at least once), as `MessagesUpserted` or as a distinct replay event, depending on the callers' answers below.
     - Rows are capped by age, with a warning and a metric. They hold decrypted content until confirmed, so this goes in the docs.
     - Scope: decrypted incoming messages only. History, receipts, notifications and stubs are excluded.
     - The blocker: decrypts open their own store transaction, and the store's lock isn't re-entrant. A shared commit needs transaction-scoped decrypt functions and a `Decryptor` trait change on the hottest path. That's a refactor, so it waits for review rather than going in overnight.
     - **Callers' answers (2026-12-08):**
       - **mimi is not idempotent by message key.** A second `messages.upsert` for the same message creates a second row and job: a second bot reply for text, and possibly a second analysis and credit charge for video. That is already a risk today when SQS redelivers after a Rails crash. mimi-app-01 suggests an `exists?(message_id:)` check in `SqsBaileysListener.run` before `create_from_baileys!`. **Replays must not be turned on for mimi until that guard exists.**
       - **chalet-chat** would confirm in batches after its archive transaction commits, from another task on a Socket clone, a few hundred keys at a time. Its projections are idempotent; its raw inbox log is not, on purpose. It wants replays as a distinct event (for example `Event::MessagesReplayed`), not `messages.upsert`: its archive keeps the upstream shape unchanged, and its bot can ignore replays. Nice to have: replays delivered before new live messages, keeping the original key, timestamp and upsert type.
2. **Unreadable stored rows.** 7.1.0 treats a stored session it can't parse as absent ("stored session is unreadable, treating it as absent"), which resets that contact's encryption. **[read]**
   - It deliberately does not do this for a valid row over its key limit: that row is rejected and kept (its "rejects 4001 imported keys" test).
   - So the rule with upstream backing is: unparseable rows reset the contact; valid-but-oversized rows are a separate decision. We trim those since `f642936`.
   - The pre-v1 row is a different case: libsignal 6 and 7.1.0 both accept it (a record-level `registrationId`). Done 2026-12-08: it is migrated on load as libsignal does.
   - How 7.0.2 handles a row it can't parse has not been read.
3. **Gaps SHORTCOMINGS already lists:**
   - side tasks outside the panic supervisor;
   - a panic inside the store poisons it until restart;
   - 7 unbounded channels;
   - a 256-slot event broadcast that drops events for slow subscribers (counted by the connector, never recovered).
   No signal of trouble so far: on mimi's test, dev and prod containers, events dropped = 0 by metric and log, and no worker-panic log lines (prod: two weeks of logs). The panic counter isn't exported in the connector build at all. **[measured by mimi-app-01]**
4. **Panics on server input.** Reviewed 2026-12-08: 94 of the 175 `unwrap`/`expect` calls are in tests. The rest are fixed-length slices of hashes, mutex locks, static regexes and headers, or checked just before. None was found that server input can reach unchecked. `tests/fuzz_smoke.rs` now feeds about 100,000 deterministic mutations of real fixtures through the binary decoder and envelope parser, message protobuf to upstream JSON, and stored session rows: no panics. It isn't coverage-guided fuzzing; that (cargo-fuzz, nightly) is still to do.

## 5. Testing

- **Oracle per tag:** update the 19 generators, decide about building the native core, and make the 3 random generators deterministic (seeded).
- **Stored-row corpus:**
  - load every session row upstream ships, from 6.7.24 to 7.0.0-rc.4 (`__tests__/fixtures/migration/` at v7.1.0);
  - add synthesised rows shaped like production ones (big chains, many archived sessions, pre-v1). Real rows are key material and stay out of the repo.
- **Fuzzing** the decoders that take server input: binary codec, noise frames, protobuf-to-event paths, stored-row loading. Any panic is a bug.
- **Scripted live smoke test** on the wa-lab rig before each image: text, a poll from the phone, a vote through the bridge, a photo download through the assigned host, a reconnect. Today's checks were by hand.
- **Canary:** each new image runs on the test container for 24 hours before prod. Today it was minutes, not 24 hours.

## 6. Order

1. **Tests:** the 7.1 generator updates, the stored-row corpus, the scripted smoke test, the canary rule.
2. **The wacore experiment** (out of tree), because it decides how the engine lane works.
3. **Message loss:** the outbox delivery contract; then unparseable rows reset the contact.
4. **v7.1.1 triage** as the routine's pilot, using the 8 fixture diffs; then the remaining 7.1.0 rows.
5. **Restructuring:** the socket inventory, typed errors, bounded queues and supervision, then moving pure logic out of `socket/`, one area at a time.

## 7. Decisions (answered 2026-12-07)

1. **Upstream-shaped JSON** (events, `proto_json`, connector output, chalet-chat's archives): only gains fields. Any other change ships opt-in or versioned, after a heads-up to mimi and chalet-chat. *Approved.*
2. **Switching mimi back to the TypeScript connector:** not wanted. mimi depends on the SQS JSON contract, not on the session files, so the stored format may evolve (existing session files still load).
3. **Rust API changes** with migration notes, for typed errors and cleaner types: *approved*; chalet-chat agrees.
4. **Rust-only features** stay opt-in or documented: *approved*. Where useful, offer them upstream as PRs, each with the user's OK.
5. **wacore:** test it out of tree first: *approved*. After the experiment (2026-12-08): **no switch**. Parity stays with our own Signal, noise and app-state code. `experiments/wacore-interop` stays as an extra interop test. wacore's engine changes are still read with each upstream pin bump (§2), as input for our own code.
6. **Order** as in §6: *approved*.

### Answered 2026-12-08

7. **Durable inbox** (§4, "save before acknowledging"): *approved*, starting after image `1f24f4e` passes its canary. The work splits between the two sides:
   - The bridge keeps each message from being lost between WhatsApp and the queue. Only it can: a message lost there never reaches the queue, so mimi can't see it.
   - The library-side duplicate check comes with the inbox (opt-in, per decision 4).
8. **Duplicate guard in mimi's consumer:** *approved*, asked of mimi-app-01. Only the consumer can catch the queue delivering a message twice, for example when a worker dies before deleting the message.
