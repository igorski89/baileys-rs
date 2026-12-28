# Upstream 7.2.2 triage

Written 2026-12-14 from the diff `v7.2.1..v7.2.2`, upstream's release notes (`docs/release-notes/v7-2-2.mdx`), the security advisories and this repo at `cc8abb8`. Same classes and markers as `UPSTREAM_7.2.1_TRIAGE.md`: **[code]** = read in baileys-rs, **[upstream]** = from upstream's diff or notes, **[open]** = not checked.

## Status

- 2026-12-14: the user approved porting rows 1-4 and the rest of the table, unless there were reservations. Ported on branch `port-7.2.2`: rows 1-8, with fixtures regenerated from 7.2.2's code (see `scripts/oracle-check.sh`). Merged to master on 2026-12-14, with the user's OK. Not checked live.
- **Before `:latest`:** one supervised link by phone code (rows 4 and 8), because a mistake there breaks a flow that works today. Upstream did not try it on a live phone either. whatsapp-rust dispatches on the same `stage="primary_hello"`, and whatsmeow sends the same zero-byte nonce (read in their sources, 2026-12-14).
- **Link by phone code: passed** on 2026-12-14, one attempt on number 2 with master at `f1786d6`. Code requested at 21:07:56Z, typed by 21:08:10Z, paired at 21:08:15Z; after the 515 restart the session logged in and opened. The phone showed no error. Before the `primary_hello` notification came a stanza with `stage="companion_hello"`. The test tool did not record its tag; upstream's tests give the reply to the code request that shape, so it was probably that reply. The link ran master's code, which does not wait for the reply; `cde8f99` on `port-7.2-rest` does, and **needs a supervised link of its own before `:latest`**. Device removed at 21:09:22Z.
- **Both links with `port-7.2-rest`'s code: passed** on 2026-12-15, after the 24-hour run of the 7.2.1 image (`cc8abb8`) on the test container ended clean (no restarts or warnings; 8 drops, all reconnected, matching production's). wa-lab-01 drove number 2's phone.
  - **QR:** first QR written at 20:48:10Z, scanned, paired at 20:48:23Z, open again after the 515 restart at 20:48:27Z. Device removed at 20:50:31Z.
  - **Phone code (`cde8f99`):** requested at about 20:51:57Z; the reply came after 1.4 s and is an `<iq type="result">` with `stage="companion_hello"`, so the earlier guess was right. Then the `primary_hello` notification; paired at 20:52:16Z, open at 20:52:20Z. Device removed at 20:53:28Z.
  - No error or limit warning on the phone either time. Auth folders and logs deleted.
- **In the canary:** watch retry receipts and `<ack>` stream errors. No nack after a retry receipt (row 3) has never run live.
- **Not ported, with reasons:** row 9 sends an account token to Facebook, upstream has not tried it live, and no caller writes catalogs. Row 12 depends on #2904. Row 13 is two new features nobody asked for, untested live upstream. Row 14 is parked by the user.
- 2026-12-14, the user's decisions: no catalog writes (row 9), because nothing may be sent to Facebook; after a refused or unanswered pairing code, link by QR; supervised phone-code links on the lab numbers are always OK.
- **Connector addition:** one pairing code per process (see `baileys-sqs/SHORTCOMINGS.md`), because row 4 removes the 401 that used to stop an unlinked connector.

- 2026-12-14, later: row 10 (albums) ported with 7.2.1 row 8 on branch `port-7.2-rest`, as `b2b00a4`.
- `from` in call events falls back to the offer's `call-creator`, so like `callerPn` it can be forged by the caller.

## Security advisory GHSA-gr39-hf76-ppfv (critical): not affected

A forged `<call><offer>` could overwrite the LID to phone number mapping, because `handleCall` stored `call-creator` / `caller_pn` without checking them. Affected upstream: 7.1.1 to 7.2.1. 7.2.2 removes the mapping write.

- baileys-rs never had that write. It is row 7 of `UPSTREAM_7.1.1_TRIAGE.md`, which was held back. `src/calls.rs` only copies `caller_pn` into the event, and `src/socket/calls.rs` stores no mapping **[code]**. The same is true of `1f24f4e` (prod), `4823e57` and `d1285e3`.
- **Never port 7.1.1 row 7.**
- The other places that store LID mappings were checked on 2026-12-14. History sync and `LID_MIGRATION_MAPPING_SYNC` are behind the own-account guard at the top of `process_phone_protocol` (`src/socket/protocol_messages.rs`). The message envelope attributes are stored as in upstream 7.2.2 **[code]**.
- `callerPn` in `call` events still comes from the stanza. Callers should not treat it as proof of who is calling.

## Rows

| # | Upstream | Class | What changed | baileys-rs at `cc8abb8` | Size | Recommendation |
|---|---|---|---|---|---|---|
| 1 | #3101 | server | When none of the account's own other devices can be encrypted for, the contact still gets the message. The send fails only if the own devices are the destination | **Affected.** The own and contact fan-outs both propagate `AllEncryptionsFailed` (`src/socket/relay.rs:415-435`, `src/relay.rs:390`), so a broken own device fails the send **[code]**. Completes 7.2.1 row 3 | small | **Port early** |
| 2 | #3107 | server | The retry limit holds: reaching `maxMsgRetryCount` no longer clears the counter, and the count is restored from `msgRetryCounterCache` after a reconnect | **Affected.** `mark_retry_failed` removes the count (`src/retry.rs:370-379`) and the fallback path deletes it (`src/socket/retries.rs:293-297`), so the next delivery starts over **[code]** | small | **Port early** |
| 3 | #3113 | server | A retry receipt carries the real reason, or no `error` when unknown, instead of `0`; no nack after a retry receipt went out; the placeholder request to the phone names users, not devices, and leaves out the participant on own messages | **Affected.** `error="0"` is fixed (`src/retry/request.rs:26`), ack 500 always follows the retry (`src/socket/incoming_messages.rs:176-191`), the key is sent as is (`src/socket/retries.rs:214`) **[code]** | medium | **Port early**, together with row 2 |
| 4 | #3104 | server | Phone-code pairing interrupted by a reconnect registers again instead of logging in with an account that was never linked; link-code notifications other than `primary_hello` are acked and skipped; the nonce is a zero byte, not the text `0` | **Affected.** Requesting a code sets `credentials.me` (`src/connection.rs:532`), and `me` alone selects the login payload (`src/socket/mod.rs:891`) **[code]**. An early notification is logged as an error and acked, so that part is only noise **[code]** | small | **Port early** |
| 5 | #3127 | caller + server | `<unavailable type="sender_drop">` (Restricted chat): no resend request to the phone; the placeholder is emitted with `sender_drop` in its stub parameters | **Affected.** `sender_drop` is not in the excluded types (`src/messages/incoming.rs:42-50`) **[code]** | small | After it settles |
| 6 | #3108 | caller | Ranged downloads with only a start return the rest of the file; a short first chunk no longer breaks the IV | The start-only part is **affected**, on purpose until now (`src/media/stream.rs`, "start-only ranges emit no bytes") **[code]**. Short chunk **[open]** | small | After it settles |
| 7 | #3128 | server | macOS Desktop with full history uses the `WEB_BROWSER` sub-platform; `DARWIN` got a 428 | **Affected** (`src/connection.rs:136-140`) **[code]**. Already documented, with Windows Desktop as the way around it | trivial | After it settles |
| 8 | #3129 | server | Phone-code pairing with a custom browser name sends an accepted display name | **Affected** for custom names only (`src/connection.rs:525`) **[code]**. The connector uses Chrome on macOS | small | After it settles |
| 9 | #3130 | server | Product create, update and delete go to Facebook GraphQL; the old IQs time out | **Affected** (`src/business.rs:252-270`) **[code]** | medium | Only if a caller needs catalogs. Upstream has not tested it live |
| 10 | #3119 | server | Album parent sent as media (`mediatype="collection"`) | `relay::media_type` has no album case **[code]**. Whether groups reject our 7.0.2-shaped stanza: **[open]** | small | Together with 7.2.1 row 8 |
| 11 | #3106 | server | The default version becomes 2.3000.1058448691; 7.2.1 still connected as 1057620564 | Done in `d4cf91e` **[code]** | none | Done |
| 12 | #3080 | server | Status handshakes built on the chat session decrypt | Not affected: baileys-rs has no status-scoped sessions (#2904 is not ported) | none | **Ported with #2904 in track 4** (branch `statuses-receive`, opt-in `Config::status_session_mode`) |
| 13 | #3110, #3105 | feature | Business chat assignment; stickers with sound | Not present | medium | Later. **#3110 ported 2026-12-28** (track 10, branch `chat-assignment`) as 7.3.1 has it, tested only (no business account); see SHORTCOMINGS.md, "Track 10". **#3105 ported 2026-12-28** (track 11, branch `sticker-sending`) as 7.3.1 has it; forwards and quotes behind `Config::sound_sticker_forwards`; see SHORTCOMINGS.md, "Track 11" |
| 14 | #3102 | feature | Legacy buttons and lists sent as a hosted business | Parked by the user | none | Parked |
| - | #3058, #3060, #3061, #3098-#3100, #3112, #3120, #3122 and others | js-only | Mutex API, CI, tests, docs | - | none | Nothing to port |

After the tag, `master` has only docs and a `baileys-voip` 0.1.2 release (checked 2026-12-14).

## Calls (`baileys-voip`)

Read from `packages/voip` at v7.2.2 and https://baileys.wiki/calls/overview. Nothing was built or run.

- **What it does:** real calls with media, not only signalling. 1:1 and group calls, call links, voice (16 kHz mono PCM) and video (H.264). It is a separate npm package on top of a Baileys socket (7.2.0 or later).
- **How:** the engine is Rust already: `whatsapp-rust` / `wacore` (MIT) compiled to WebAssembly. Its host-driven API, `whatsapp_rust::voip::direct`, asks the host for Signal encryption, device lists, the LID mapping, sending nodes and dialing the relay. baileys-rs has an equivalent for each of those except dialing the relay. whatsapp-rust has a native relay transport (`rtc-*` crates), so no Node or WebAssembly would be needed.
- **Our gaps:** `handle_call` acks and emits `call` events only. A port needs a call stanza hook that decides who sends the ack (#3039), a host adapter and the relay transport.
- **Risks:** upstream calls it new, with rough edges. `DESIGN.md` says there were no live calls, while the wiki says it was tested on iPhone, Mac, Android and Web. MLow, the voice codec, is a clean-room implementation, and upstream's `DESIGN.md` lists its provenance as an open question. The dependency is a pinned git revision.
- **Evaluated 2026-12-14, for the user:** whatsapp-rust at the revision upstream uses (`ec30606`). Its call code is about 86,000 lines (23.5k for call control, 62.5k for the media engine, of which 24k are the MLow codec), more than twice our library's 36k. A build with calls, its Opus adapter and the native relay adds about 90 crates, among them its own protocol, Signal and schema crates beside ours, and a C build of Opus. The engine only needs a host for Signal, sending, acks and the LID mapping (`DirectCallHost`), so it can live outside this repository. No product needs calls today: not added. If one does, start a separate project on top of baileys-rs.
- **Recommendation:** do not port it into the core. If a product needs calls, try it first as an optional crate, `baileys-voip-rs`, on the native API, against lab numbers only. This does not reopen the decision against moving the core to wacore.
- **Decision (2026-12-15):** the user agreed: leave calls out for now.
