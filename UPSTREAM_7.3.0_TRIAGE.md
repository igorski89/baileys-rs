# Upstream 7.3.0 triage

Written 2026-12-24 from the diff `v7.2.4..v7.3.0` (release 2026-12-22) and this repo at `dd99f81`. There was no 7.2.5. The diff has 155 commits without merges (the list was rechecked with `--full-history`) and touches 114 files under `src` (+8.6k/−0.9k lines); about half of that is tests.

Four read-only reviewers each took one area and checked every commit against our code; I then checked the urgent row myself. Upstream says 7.2.4 auth state keeps working without a relink and nothing was removed from the public API.

Status: the user approved the proposed order on 2026-12-24. Round A's first part (row 1 and the version) was merged on 2026-12-24 (`e3e1cf4`); rows 0, 2, 5, 6 and 7 (the rest of round A) were merged on 2026-12-24 (`d95b14e`) and are live on prod. Round B (rows 3 and 4) was merged on 2026-12-25 (`cc6fea2`) and is live on prod. Round C (rows 8, 9, 10, 11 and 15) was merged on 2026-12-25 (`241a950`). Round D (rows 12-22) was merged on 2026-12-26 (`3f8f81a`) and is live on prod.

Left out on policy: Bun support, buttons, lists, offer cards and interactive sending (parked); voip and calls; catalogs and business uploads; Node fetch and agent plumbing; docs.

## Urgent

| # | Change | baileys-rs today | Proposal |
|---|---|---|---|
| 0 | Found while porting row 5: a resend was encrypted twice for the requesting device, once in `<participants>` and once as the direct `<enc>`. Upstream fixed it in 7.2.1 (#3082, 9e02804b), saying the server rejects that stanza with 479 and the session advances twice, so the device fails again. 7.0.2 had the same code, and the 7.2.1 triage wrongly marked it not affected. | `src/socket/relay.rs` put the requester into `devices` and then encrypted again for the retry `<enc>`, for 1:1 chats and groups. Requesters with device 0 went through a normal send instead (row 2), so only companion devices were affected. A rejected resend reaches callers only as a failed-message update and isn't logged, so the logs can't show whether it happened. | **Ported** (`d95b14e`) |
| 1 | A retry receipt for a message we no longer have still forced a prekey fetch (42522182). In final 7.3.0 (with 9cb5a16c) the fetch runs only when something will be resent, is not forced (no `reason="identity"`, only when no session is left; upstream says the server answers the forced one with 406), and the session-recreation check also needs a message (messages-recv.ts:2650-2675) | `src/socket/incoming_receipts.rs:219` runs `assert_sessions(&[participant], true)` whenever no bundle was injected, before knowing whether anything is resent; the recreation check at `:193` doesn't look for a message. The connector sets no `get_message`, and the recent-message cache is in memory, so after a restart every retry receipt for an older message takes this path. Either the server accepts the forced fetch, and then each receipt uses up one of the contact's prekeys and adds a session that never encrypts (the record keeps 40, so the working one is eventually pushed out and the contact's messages fail with a bad MAC), or it answers 406, and then the `?` drops resends we do have. Our logs show neither yet: no "error in sending message again" in the dev or test container in 30 days, and no live record of a retry resend. | **Port now**: gate on "has a message", drop `force`, gate the recreation check; plus tests |

## Port

| # | Change | baileys-rs today | Size |
|---|---|---|---|
| 2 | Resend only to the device that asked (a primary phone too); a status resend goes to `status@broadcast` with that device as participant; (key-fetch part moved to row 1); ignored chats and exhausted retries get plain acks (9cb5a16c) | Old behaviour on every point (`incoming_receipts.rs:230-237`, `relay/stanza.rs:343-353`, `wire.rs:104-106`, error 500 acks in `actor.rs:789` and `incoming_messages.rs:240`) | M, same function as 1 |
| 3 | `category=peer` sends to our own phone are not wrapped in `deviceSentMessage` (6d0b4a92) | Still wrapped (`socket/relay.rs:396`, `:430`). This is the PDO request, which may explain why no phone has ever answered our placeholder resends or on-demand history (SHORTCOMINGS). | S, then a live check; **ported** (`fd813bf`) |
| 4 | On-demand history requests carry `privacy_sensitive="1"` (aa87fba6, 390083c6) | Missing (`socket/retries.rs:147-161`); possibly the other half of 3 | S; **ported** (`fd813bf`) |
| 5 | Resends go through `patchMessageBeforeSending`; the patch hook gets every pairwise own-device copy; a pairwise resend reuses the first send's own-device copy (646df47e, 23a65ec4, 535baf0d); possible double encryption to the requester on a retry | Resend payload is unpatched (`socket/relay.rs:480-488`); the double-encrypt suspicion still has to be checked | S-M |
| 6 | Group retry forgets the sender key only for the requesting device, matched by LID or PN (d06534ee, 39e1ebd7) | The whole group's `SenderKeyMemory` is deleted (`incoming_receipts.rs:220-228`) | M |
| 7 | The sending device is left out of group key distribution; our LID is compared only with LID users (3e43614f) | `usync.rs:557` compares the full `123:4@lid` with a bare user, so it never matches | S |
| 8 | App-state sync keys sharing a reused id: keep up to 3 older versions and pick the one whose MAC matches (0d46ab01, a9b686a8) | Overwritten by id (`actor.rs:401-418`). The records under the replaced key are skipped silently, and their actions are lost. | M; **ported** (`241a950`) |
| 9 | App-state REMOVE mutations are no longer handled as SET; only a contact REMOVE gets through (as cleared names); label REMOVE tombstones are ignored (6d854213, 90ce0bc0) | Every REMOVE goes to `process_action` as a SET (`app_state/page.rs:316-327`), so retracted pins, mutes or deletes are applied again | M; **ported** (`241a950`) |
| 10 | Event buffer merges later `groups.update` records for the same group and merges `contacts.update` into a later upsert (c15e85c8, 22c28784, 10372404) | Only the first group update is kept (`event_buffer.rs:820-826`); the earlier contact update is dropped (`:644-661`, `:502-516`). During offline catch-up, the second group setting change is lost. | M; **ported** (`241a950`) |
| 11 | Connect-time presence is sent with no push name (4e6b2ba4) | We return early (`actor.rs:1512-1516`), which also skips `Event::Online`, active receipts and the token prune | S; **ported** (`241a950`) |
| 12 | LID mappings: hosted LIDs resolved, reversed pairs swapped, stale entries deleted on remap (9faa4ec9, 7a91fcb0, a3be0e77) | Old behaviour (`signal/mapping.rs:176-226`, `:447-452`); after a number change the old PN keeps resolving | M; **ported** (`3f8f81a`) |
| 13 | Device cache keyed by account JID, PN and LID kept apart; only PN rosters are persisted (c6f6e84f) | Keyed by user digits; LID rosters are persisted (`devices.rs:32`, `socket/mod.rs:1620-1634`). This changes keys in external `devices` stores. | M; **ported** (`3f8f81a`) |
| 14 | Group suspension: `suspended` in metadata, plus the `suspended`/`unsuspended` notifications (9cfb8c5b) | Missing (`groups.rs:222`, `notifications.rs:374`) | S; **ported** (`3f8f81a`) |
| 15 | Member-tag update recovered through a placeholder resend; `messageTimestamp` left out when the phone sent none (812ddb08, f2e00e47, 8edfd06c) | No tag event (`protocol_messages.rs:201-260`); 0 is written instead of leaving the field out | S; **ported** (`241a950`) |
| 16 | Registration ID drawn from 1..16380 (777ae8cc, 33bb0047) | 0..255, and 0 once in 256 new links (`auth/mod.rs:199-207`); new links only | S; **ported** (`3f8f81a`) |
| 17 | Reporting token: `m` fields recurse with the message table; 10-byte varints (cefe5fb4) | Recurse into an empty table (`reporting.rs:84-89`), so the token differs for view-once, edited and captioned document messages | S; **ported** (`3f8f81a`) |
| 18 | A string is encoded as a JID only when it round-trips losslessly (506380dd) | Anything `Jid::parse` accepts (`binary/codec.rs:131-143`); real JIDs are unaffected | S; **ported** (`3f8f81a`) |
| 19 | Numeric `backgroundColor` → ARGB, 0 counts; a cached voice note gets the current send's colour (0e60b3cf, 72132ce1, 766fc6ff) | Numeric colours are dropped (`messages/generation/content.rs:286-289`); a cache hit keeps the old colour (`media/prepare.rs:496-504`) | S; **ported** (`3f8f81a`) |
| 20 | Strip credentials on cross-origin upload redirects (09548486) | `post_file` re-sends the headers (`media/http.rs:462-488`); nothing is in them by default | S; **ported** (`3f8f81a`) |
| 21 | Audio mimetype read from the file; durations for fragmented and hybrid MP4, Speex, Skeleton, RF64 and MP3 frames (0aa63621 + 4 follow-ups) | An MP3 or M4A sent without a mimetype is labelled Opus; fragmented MP4s get no duration or only the first part's | M; **ported** (`3f8f81a`) |
| 22 | Poll tally keys hashes as base64 (3bc6af0e) | Lossy UTF-8 keys; votes still match, but two unknown options could merge into one "Unknown" | S; **ported** (`3f8f81a`) |

## Optional (new features)

- `requestLocation` (8f3acd03): **ported** (track 5, branch `small-batch`).
- Poll add-option (28914faf): **ported** (track 8, branch `send-addons-status`; `Content::AddPollOption`, JSON `addPollOption`).
- Event answers, keep/unkeep, `reminderOffsetSec`, and a secret lookup for poll votes (34ec72ed): **ported** (track 8, branch `send-addons-status`; `Content::AnswerEvent`, `Content::Keep`, `Event::reminder_offset_sec`, `Content::AnswerPoll`). The older Rust-only `Content::PollVote` stays.
- Group admin reports (9a48f2a4, 2b2a63ca, fe954779): **ported** (track 5, branch `small-batch`; the notification behind `Config::group_admin_reports`).
- `labels.edit` with type, active, immutable and order (2c996f41): **ported** (track 5, branch `small-batch`).
- Streaming sidecar for video and audio (1317da6d): **ported** (track 5, branch `small-batch`; behind `Config::streaming_sidecar`).

## Already the fixed way, or not applicable

- **Already fixed:** readInt (3c8f6c1f), TOKEN_MAP prototype (0e265f63), BufferJSON reviver (561b9edb), migrateAuthState (1d2421dc), GCM tag length (fc040727), QR timer (2a15cfad), LID device query refresh (b5fd1cd4), poll options lookup (3f89ea74), maxContentLength (ddfe98a9), HeadersInit (c88fbdc8), temp files (aed5b5fc, b9ad6345, 04b2738d).
- **Not applicable:** large-group send batching for Node's event loop (c34496db, 416127d9); delayed statuses with archived sessions (1ba69208, d2379816, 677539f9: we had no status sessions; **ported with track 4**, branch `statuses-receive`, opt-in); proto-wire (6b4ad3e9: group history was not ported; since track 3 its `readFields` is `group_history::read_fields`, private, receive side only; since track 12 also used by the send side's reporting tokens, and `bytesField`/`varintField` are `group_history::send`'s private writers); mapYielding (98c7a923); the addon chat check (619d1b9c: **ported with track 8**, where add-ons are sent); audio-decode buffer (a5c99440).

## WA Web version

16f14287 moves the version to `[2, 3000, 1060042243]`. We send `[2, 3000, 1058448691]` (`src/defaults.rs:10`). **Port** with round A (one constant).

## Proposed order

1. **Round A, the retry path (now):** row 1 and the version bump first, on their own, so they can ship quickly. Then 2, 5 and 6, which touch the same function, and 7.
2. **Round B, recovery from the phone:** 3 and 4, then a live check of placeholder resend and on-demand history on the lab numbers.
3. **Round C, state:** 8, 9, 10, 11 and 15. The reviewers ranked 8 (actions lost for good under a reused sync key id) top of the port list and 10 closest to urgent, so C could go before B.
4. **Round D, the rest:** 12-22.
