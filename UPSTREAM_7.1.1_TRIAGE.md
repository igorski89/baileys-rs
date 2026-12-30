# Upstream 7.1.1 triage

Written 2026-12-08 by a helper agent from reading upstream and this repo; the main session spot-checked rows 1 (the version constant at both tags) and 6 (`src/socket/calls.rs` spawns one task per call node). It sorts the changes in `v7.1.0..v7.1.1` the same way as `UPSTREAM_7.1.0_TRIAGE.md`.

## Status

- 2026-12-08: rows 1, 5 and 6 ported early, with the user's OK (see SHORTCOMINGS.md, "Upstream 7.1.1").
  - `scripts/generate-call-fixtures.mjs` now runs against 7.1.1. It has the new `handleMessageAck` anchor, stubs for the call and LID-migration locks and an empty LID mapping, and a case with no `t`. Run against 7.0.2 it reproduces the earlier 216 cases unchanged. `tests/fixtures/calls.json` is regenerated from 7.1.1.
  - The utilities generator does not run on 7.1.1 yet: its WABinary files import `protococktail`. So only the version value in `tests/fixtures/utilities.json` was changed, to 7.1.1's `baileysVersion` in `generics.ts`.
  - Found while porting: protococktail 2's `fromObject` converts uint64 fields with `Long.fromValue(v, true)`, which turns negative numbers into 0 rather than wrapping them as 7.0.2's bindings did. It is applied only to the missed-call message so far; the rest belongs with row 17.
- Everything else waits for the settle date, 2026-12-21.
- 2026-12-28 (track 6, branch `channels`): **rows 8-11 ported** from 7.3.1's shape, behind the Rust-only `Config::channel_posts` (off by default), with 7.2.1's server thumbnails (#3069) and 7.2.3 rows 15-16. Row 9's `message_association_type` is set only for a relayed message that already carries an association (row 12 is not ported); row 11's tracking covers channels only. Fixtures: `scripts/generate-channel-fixtures.mjs` runs 7.3.1's socket. Correction to row 8: in 7.3.1 a channel ptv goes out as a `ptvMessage` (uploaded as ptv), not a `videoMessage`. Not checked live. See SHORTCOMINGS.md, "Channels (posting, track 6)".
- 2026-12-29: rows 8-11 are now on by default (`Config::channel_posts` and the connector's `CHANNEL_POSTS` default to on; `false` turns them off). Checked live on 2026-12-28: without them, channel images fail with 479 and text posts don't show on followers' phones. On 2026-12-30 the switch was removed (always on, as upstream).
- 2026-12-28 (track 9, branch `hd-albums-polls`): **rows 12 and 13 ported** from 7.3.1's shape, no switch (callers ask for it), checked live on 2026-12-28 (SHORTCOMINGS.md, track 9). Row 13 was already in both normalize lists (ported with 7.2.1, `8c11a3f`); `generation::content_type` lost its unwrap of `pollCreationOptionImageMessage`, which 7e5cce6 had already taken out before 7.1.1. Row 11's tracking now covers chat sends too, so an associated child waits for its parent. Fixtures: `scripts/generate-hd-album-poll-fixtures.mjs` runs 7.3.1's socket. Upstream master after 7.3.1 (image poll votes counted by `optionHash`, poll limits, `allowAddOption`) is left for the 7.4.0 triage. See SHORTCOMINGS.md, "Track 9".

## Summary

**Port early (proposed; needs the user's OK, since none has had the two weeks on master the strategy asks for).** Small, and visible to the server or to callers (see "Settled" below):
1. **Row 1, WA Web version** `[2, 3000, 1057620564]`. One constant. Upstream ties stale versions to `405 Connection Failure` loops. `src/defaults.rs:10` still has 7.1.0's value.
2. **Row 5, call metadata through `timeout` and `terminate`**, plus the date fallback. A missed group call loses `groupJid`, `isGroup` and `isVideo` today. baileys-sqs forwards `call` events, so consumers see the gap.
3. **Row 6, per-call event order.** The race exists in Rust: each call node is its own task.

**Port after it settles** (two weeks unchanged on master, so not before 2026-12-21):
- Row 7: store the caller's LID↔PN mapping and migrate the session on a call offer. Port it with 7.1.0 rows 1.3 + 3.12 (hosted addressing). **Do not port (2026-12-14):** this is the hole in GHSA-gr39-hf76-ppfv, and 7.2.2 removed it.
- Rows 8–11: channels (newsletters). Media publishing with upload handles, post metadata, edits and deletes in WA Web's format, and ACK tracking with `server_id`. Upstream's notes say channel media and channel edits and deletes did not work before. If so, they are broken in baileys-rs today too (we match 7.0.2). Not verified live.
- Row 12: `association` on sends (HD copies, image polls, albums). Large.
- Row 13: `normalizeMessageContent` unwraps `pollCreationOptionImageMessage`. Small, and it affects received messages.

**Don't port:** none.

**Nothing to port:** rows 2, 3, 14, 15, 16, 17 (JS runtime, packaging, repository files) and row 4 (already ported as 7.1.0 row 1.6).

**Caller JSON changes:** see "Upstream-shaped JSON". There is one new `messages.update` (channel ACK with `server_id`). The other changes are new values in existing `call` fields, and one ERROR update that channel edits and deletes no longer produce.

**Stored auth format:** no change. Row 7 adds new writes (mapping rows and session migration) in the existing format.

## Scope

- Range: `v7.1.0` → `v7.1.1` (`cbc240d`, tagged 2026-12-07). There are 107 commits: 73 non-merge and 34 merges. All 73 non-merge commits appear in exactly one row or in the js-only line (checked with a script). Merge commits are not listed.
- Baseline: v7.0.2, plus the 7.1.0 rows marked done in `UPSTREAM_7.1.0_TRIAGE.md` (Status).
- **Core pin:** none. `packages/core` has no diff between the tags. The signal, noise and app-state Rust crates are unchanged.
- **Proto:** the schema did not change. `WAProto.proto` has the same md5 at v7.1.0 (`packages/baileys/WAProto/`), at v7.1.1 (`packages/proto/`) and in 7.1.0's `packages/proto`. `packages/proto/data` has no diff, so the binary dictionary is unchanged. protococktail went from `1.1029496320.1` to `2.1029496320.0`. That is a packaging change; see row 17.
- **Settled:** `origin/master` (`4d6de0d`, 2026-12-07) is 5 commits past v7.1.1, all docs or README. `git log v7.1.1..origin/master -- packages/baileys/src packages/core packages/proto src/Defaults` is empty. But every code commit in the range is dated 2026-12-06 or 2026-12-07, except the websocket fix (2026-11-20). So nothing has had two weeks unchanged yet. Several changes were amended inside the release (row 7 twice, row 12 replaced `1e01a89` with `0a95efe`).

## Classes and markers

Classes as in the 7.1.0 triage: **server** (wire, or how server input is handled), **caller** (API, events, errors), **stored** (auth state contents or format), **race**, **js-only**.

Markers: **[code]** = I read the baileys-rs code at the cited lines. **[upstream]** = read from upstream's diff or release notes (`docs/release-notes/v7-1-1.mdx`); not checked live. **[inferred]** = a conclusion from diffs that I did not run. **[open]** = not checked.

## Fixtures

The comparison found 8 fixtures that differ between v7.0.2 and v7.1.1. For each generator I diffed, between v7.1.0 and v7.1.1, the upstream source regions it slices with its `indexOf` anchors. I did not run the generators. **[inferred]**

| Fixture | Generator reads | 7.1.1 explains it? |
|---|---|---|
| `media_preparation` | `prepareWAMessageMedia`, `getWAUploadToServer` and others (`generate-media-fixtures.mjs`; it has newsletter cases) | **Yes, row 8.** In 7.1.1 newsletter media skips the media cache, uploads with `newsletter: true` and a ptt/ptv/gif upload type, and records the `handle`. `086e13e`, `98be6f2`, `f953638`, `d699566`. 7.1.0's #2588 media-host change may also contribute |
| `relay` | `createParticipantNodes`, `getMessageType`, `getMediaType`, `normalizeMessageContent`, `encodeNewsletterMessage` | **Probably not.** None of those functions changed in 7.1.1. The `normalizeMessageContent` addition (row 13) is not in the generator's wrapper list. One anchor shifted: `const relayMessage =` now matches the one-line wrapper after `relayMessageInternal`, so the `createParticipantNodes` slice now also contains `relayMessageInternal`. The generator needs an update before it is re-run on 7.1.1 |
| `messages` | `decode-wa-message.ts`, generics | **Probably not.** The only 7.1.1 change in decode is `cf1b1ed` (row 4). The fixture's `deviceSentMessage` case has no outer `messageContextInfo`, so its output is the same. Likely 7.1.0 |
| `newsletters` | `handleMexNotification` … `sendMessageAck` in messages-recv, newsletter.ts | **No.** 7.1.1 changes messages-recv only in the socket preamble, `handleCall`, `handleMessageAck`, the ack listener and the end handler. `newsletter.ts` has only an import change. Likely 7.1.0 |
| `notifications` | `handleNotification`, `processNotification`, `handleMessage`, group and device handlers | **No**, for the same reason. Likely 7.1.0 |
| `encrypted_messages`, `group_effects`, `phone_protocol` | `processMessage` (plus `messages.ts` and generics) | **No.** `process-message.ts` and `message-addon.ts` have only import or comment changes in 7.1.1. Likely 7.1.0 rows 1.7/1.8 |

Not in the list, but not evidence of no change: `calls`. `generate-call-fixtures.mjs` slices `handleCall` up to `\n\tconst handleBadAck =`, which 7.1.1 renamed to `handleMessageAck`. Row 5 changes `handleCall`. The generator needs a new anchor (and stubs for `callLocks`, `lidMigrationLocks` and `signalRepository.lidMapping`) before the call fixtures can be compared.

## Rows

| # | Upstream | Class | What changed | baileys-rs today | Master after 7.1.1 | Size | Recommendation |
|---|---|---|---|---|---|---|---|
| 1 | `03d0685` | server | Built-in WA Web version `[2, 3000, 1056491763]` → `[2, 3000, 1057620564]` (`Defaults/index.ts`, `baileys-version.json`) | Old value: `src/defaults.rs:10`, used at `src/connection.rs:124` and `src/version.rs:21`. baileys-sqs uses it when the version is unset (`baileys-sqs/src/app.rs:98`, `:106`); the doc example at `app.rs:61` shows the old value. **[code]** | untouched | small | **Port early.** One constant. Upstream ties outdated versions to 405 loops **[upstream]** |
| 2 | `03d0685` | js-only | Restores `src/Defaults/index.ts` and `baileys-version.json` at the repository root on `master`, the files older releases fetch. A weekly job keeps them current | `fetch_latest_baileys_version` reads that URL (`src/version.rs:6-7`) and parses line 7 (`:34-45`). On `origin/master`, line 7 is `const version = [2, 3000, 1057620564]`, which the regex matches. Since the monorepo move, baileys-sqs `VERSION=latest` (`app.rs:59-60`) fell back to the built-in version; it works again now. **[code]** | untouched | none | Nothing to port. Our `latest` depends on upstream keeping line 7 in that file |
| 3 | `6f17de2`, `7f00319` | js-only | `fetchLatestWaWebVersion` merges caller headers given as a `Headers` object, an array or a record | `fetch_wa_web_version_from` takes no caller headers (`src/version.rs:80-85`) **[code]** | untouched | none | Nothing to port |
| 4 | `cf1b1ed` | caller | `unwrapDeviceSentMessage` merges the whole outer `messageContextInfo`. Inner fields win; an empty inner `threadId` keeps the outer one | Ported as 7.1.0 row 1.6: `src/messages.rs:489-530` (`d2c666d`) **[code]** | untouched | none | Done. Upstream's notes add a use: the echo of your own HD copy keeps its `messageAssociation` |
| 5 | `0a0fcd4`, `85edd5d` (metadata part) | caller | `call` events: (a) non-offer events copy `groupJid` from the cached offer as well as `isVideo`, `isGroup` and `callerPn`; (b) `timeout` no longer clears the cache, so a later `terminate` keeps the metadata (reject, accept and terminate still clear it); (c) a missing `t` gives `date` = now instead of an invalid date | (a) `group_jid` is set only on an offer (`src/calls.rs:175`) and not copied from the cache (`:179-185`). (b) `Status::Timeout` deletes the entry (`:186-191`). (c) A missing `t` gives `date_ms: None` (`:138-145`), so `date` is `null` (`src/socket/events/upstream.rs:96`). baileys-sqs forwards `call` events (`baileys-sqs/src/app.rs:361-372`). **[code]** | untouched | small | **Port early.** Event values only, no wire change. Upstream issues #1433 and #2154 **[upstream]** |
| 6 | `85edd5d` (ordering part) | race | A per-call-id lock, so the events for one call are cached and emitted in arrival order. An offer never follows its own `terminate` | **Exists.** The call worker reads nodes in order but spawns one task per node (`src/socket/calls.rs:60-67`, `src/socket/supervisor.rs:47-55` = `tokio::spawn`). Two nodes for one call can run in parallel; a custom `call_offer_cache` (`src/socket/mod.rs:233`) widens the window. **[code]** Not seen in the wild | untouched | small | **Port early** with row 5. Process call nodes in order, or lock per call id |
| 7 | `85edd5d`, `0c46c45`, `9582ee7` | stored (+caller) | On an offer whose `caller_pn` is a PN (or hosted PN) and whose `call-creator` is a LID (or hosted LID): under the LID-migration lock, store the LID↔PN mapping if it differs, then `migrateSession(<device PN>, lid)`. This runs on every offer, so a failed migration is retried. Non-offer events without `callerPn` look it up from the mapping (`jidNormalizedUser`). A hosted device maps through its account LID | No mapping write or migration on calls (`src/calls.rs:133-192`). The building blocks exist: `src/signal/mapping.rs:176` (`store_mappings`), `:239` (`get_pn_for_lid`), `src/signal/direct.rs:760` (`migrate_session`). **[code]** | untouched, but amended twice inside the release | medium | **After it settles.** Port with 7.1.0 rows 1.3 + 3.12, since it migrates hosted and device-qualified sessions. `calls::process` would need store access |
| 8 | `086e13e`, `98be6f2`, `f953638`, `5efe706`, `d699566` | server | Channel media as WA Web sends it. Upload to `/newsletter/newsletter-{image,video,audio,ptt,ptv,gif,sticker}`; documents stay on `/mms/document`. Keep the upload response's `handle` and send it as `media_id`, only while the payload's `url` and `directPath` still match the upload. The stanza gets `type="media"` and `<plaintext mediatype=…>`, with the type taken from the patched message. A channel `ptv` is sent as a `videoMessage` uploaded as ptv. Newsletter media skips the media cache. The temp file is removed even when the upload fails | Matches 7.0.2: `type` from the original message and a bare `<plaintext>` (`src/relay/stanza.rs:322-346`); `/mms/*` paths only (`src/media.rs:116-124`); the cache is read before the newsletter check (`src/media/prepare.rs:437-450`); the upload has no newsletter flag and no `handle` (`:493-498`). **[code]** Upstream says that before this, images and videos showed up gray or were rejected, and voice notes failed with 479 **[upstream]**. Probably true of baileys-rs today; not verified live | untouched | medium | **After it settles.** Upstream lists channel voice notes, video notes, stickers and previews as needing a real-world check. Explains the `media_preparation` fixture |
| 9 | `bd60209`, `2beb082` | server (+caller) | Channel posts get one `<meta>` child: `polltype="creation"` with `contenttype="text"\|"image"` for polls; `polltype="result_snapshot"` for result snapshots; `message_association_type` (media_poll, hd_image/hd_video/hevc_video_dual_upload) on associated media; `is_wamo_sub="true"` with the new `newsletterSubscriberOnly` option. Polls get `type="poll"` | The newsletter stanza drops all additional nodes, as 7.0.2 did, so even the poll `<meta>` from `src/socket/send.rs:132-135` is not sent to channels (`src/relay/stanza.rs:342-346`). No subscriber-only option. **[code]** | untouched | small–medium | **After it settles**, with row 8 |
| 10 | `e2e0400`, `996ca97`, `4be07c3` | server (+caller) | Channel edits and deletes as WA Web sends them. The stanza reuses the original post's id with `edit="3"` (edit) or `edit="8"` (delete). An edit carries the edited message directly in `<plaintext>`; a delete has an empty `<plaintext>`. `sendMessage` waits for the ACK and throws on an error ACK. A failed edit or delete does not mark the post as failed. 400 errors: the key's `remoteJid` is not the channel; no id; a delete without `server_id` (from the key or a recorded ACK). 409: another channel operation is pending for that id | Chat format, as 7.0.2: delete `edit="7"` (`src/socket/send.rs:109-122`), edit `edit="1"` (`:124-127`), each with a new id and a `protocolMessage`. **[code]** Upstream says channels do not accept that format **[upstream]**. Probably broken today; not verified live | untouched | medium (needs row 11) | **After it settles.** Upstream lists channel edits and deletes as needing a real-world check |
| 11 | `1b16dd9`, `0063d85`, `8aa2640`, `e8fddc8` | caller | ACK tracking per (jid, id). A channel publish ACK with `server_id` emits `messages.update` and records the id (LRU of 1024) for later deletes. Pending ACKs end with 428 Connection Closed on close and with 408 on timeout. Plain chat sends are tracked but not awaited. Only an associated child (row 12) and channel edits and deletes wait for an ACK | `handle_bad_ack` handles only error ACKs (`src/socket/acks.rs:10-31`, `:47-54`), run from `src/socket/actor.rs:705-710`. A successful ACK emits nothing. Message keys can already carry `server_id` (`src/messages.rs:163-164`, `:201-202`). **[code]** | untouched | medium | **After it settles**, as the base for rows 10 and 12 |
| 12 | `0a95efe` (replaces `1e01a89`), `258df66`, `ec897a3`, `da03989`, `7e5cce6`, `1c6b6ba`, `e8fddc8` | caller (+server) | New `association: { type, parent }` option on `sendMessage`, with all 26 association types, and `HD` as a shortcut. HD images in chats and groups are wrapped in `associatedChildMessage` and get `<meta message_association_type="hd_image_dual_upload"/>`. A `MEDIA_POLL` child is wrapped in `pollCreationOptionImageMessage`. Outside channels, `mediatype` is read through those wrappers. The send waits for a `fromMe` parent's ACK (not for albums). Image polls: `contentType: 'IMAGE'` plus one 32-byte `optionImageHashes` entry per option gives `pollContentType=IMAGE`, `optionHash = sha256hex(sha256hex(name) + base64(digest))`, and always `pollCreationMessageV3`; a missing or mismatched digest throws 400. `albumParentKey` is deprecated; its output is unchanged | Only `albumParentKey` (`src/messages/generation/json.rs:354`). No association option, HD wrapping or image polls. `mediatype` comes from the raw message (`src/relay/stanza.rs:154-158`, `src/relay.rs:191`). **[code]** | untouched | large | **After it settles.** Upstream lists HD pairs, image polls and albums as needing a real-world check |
| 13 | `da03989` | caller | `normalizeMessageContent` also unwraps `pollCreationOptionImageMessage`. This applies on receive too: the content type and media download of an image-poll option image | Both normalize lists lack it: `src/relay.rs:169-189`, `src/messages/generation.rs:187-213`. **[code]** Which receive paths use `relay::normalize` was not traced **[open]** | untouched | small | **After it settles.** Independent of row 12 |
| 14 | `3ece739` | js-only | Stop re-emitting `ws`'s `unexpected-response`, so a non-101 upgrade aborts instead of hanging in CONNECTING | `connect_async` / `client_async_tls` errors return through `?`, inside `config.connect_timeout` (`src/socket/mod.rs:845-853`). **[code]** That tokio-tungstenite returns an error on a non-101 answer, and the close code we then report, are **[open]** | untouched | none | Nothing to port |
| 15 | `14a9b18` | js-only | `ffmpeg` called with an argument array, not a shell string | Already an argument vector (`src/media/process.rs:337-341`) **[code]** | untouched | none | Nothing to port |
| 16 | `31c7d9f` | js-only | `sharp` becomes an optional peer; the `jimp` fallback check is fixed (`typeof Jimp === 'function'`), so it now runs | Our own image code; thumbnails are always made (SHORTCOMINGS: not byte-identical to sharp) **[code]** | untouched | none | Nothing to port |
| 17 | `f0e8a70`, `e38b625`, `66acdd4` | js-only | protococktail 2.x, and the daily job publishes new WA Web revisions again. Baileys 7.1.1 depends on `protococktail ^2`, so npm installs pick up new proto revisions **without a Baileys release**. Within a major, a revision only adds types | Our proto is a strict superset of 7.1.0's (7.1.0 triage, step 2) **[code via that triage]** | untouched | none | Nothing to port. But the proto that 7.1.1 runs with can now change between tags. Add a step to future triages: diff `packages/proto/WAProto.proto` at the newest 2.x against `proto/WAProto.proto` |

**js-only / nothing to port:**
- Tests: `50ec2fc`, `2ff5eda`, `26342e7`, `4f94e11`, `a37cfbb`, `2dc8b99`.
- Docs: `17f8e02`, `0ed1273`, `2a69377`, `7ef3b8d`, `3364748`, `a13e881`, `816d5b8`, `1a48c66`, `7837370`, `bc77582`, `8db363e`, `67fdf97`, `560b9f9`, `8977ef1`, `4a9edaf`, `c6dc0c9`.
- README: `295b5c9`, `559997e`, `1dcd33a`, `cb8bf90`, `cfa5fd0`, `d1677b3`, `2f3dc19`, `6cb27a2`.
- CI, packaging, style, release: `35e7fcf`, `7381c1d`, `279c739`, `213ee5c`, `80fbe76`, `fc1a574`, `1eedb11`, `cbc240d`.
- Doc-comment-only changes in `auth-utils.ts`, `chat-utils.ts` and `migrate-auth-state.ts` (inside those commits): no behaviour change.

## Upstream-shaped JSON

Changes to existing events:
- `call` `date`: an ISO string for "now" when the stanza has no `t`. Rust emits `null` (row 5).
- `call` on `timeout`, `terminate` and the other non-offer statuses: `groupJid` now set from the offer. `isGroup`, `isVideo` and `callerPn` also survive a `timeout` → `terminate` sequence (row 5).
- `call` `callerPn` on non-offer events: filled from the stored LID→PN mapping when the stanza has none (row 7). Field names are unchanged; only values change.
- `messages.update` with `status: ERROR` is no longer emitted for a failed channel edit or delete. The error is thrown from `sendMessage` instead (rows 10, 11).

Additive:
- New `messages.update` entry on a channel publish ACK: `{ key: { remoteJid, fromMe: true, id }, update: { key: { remoteJid, fromMe: true, id, server_id }, status: 2 } }` (SERVER_ACK) (row 11).
- The `WAMessage` returned by a channel `sendMessage`, and its `emitOwnEvents` upsert, carry `key.server_id` and `status: 2` only if the ACK arrived before the send resolved. A publish does not wait for its ACK, so usually they do not. Don't build on it.
- Sent messages (not received ones) can now contain `associatedChildMessage`, `pollCreationOptionImageMessage`, `messageContextInfo.messageAssociation`, `pollContentType` and `options[].optionHash`. These are existing proto fields, which our proto JSON already covers (row 12).

## Stored auth

No format change. `migrate-auth-state.ts` and `auth-utils.ts` changed only in doc comments. Upstream states that 7.1.0 auth state works with 7.1.1 unchanged **[upstream]**. Row 7 adds writes in the existing format: LID↔PN mapping rows and a session migration on each call offer.

## Not yet in SHORTCOMINGS

Add these when the rows are ported or decided:
- Row 5: `call` events lose the offer's metadata after `timeout`, and `date` is `null` without `t`.
- Row 6: events for one call can be emitted out of order.
- Rows 8 and 10: channel media publishing and channel edits and deletes follow 7.0.2, which upstream now says WhatsApp does not accept.
- Row 9: channel posts carry no `<meta>`, so channel polls are not marked as polls.

## Open checks

- Live: once ported, send channel media (image, video, voice note) and a channel edit and delete from the test account. Until then rows 8 and 10 are "probably broken" only.
- Row 13 (answered 2026-12-28, track 9): every receive path that reads content (`generation::extract`, media download, the connector's media and telemetry) goes through `relay::normalize`.
- Row 14: tokio-tungstenite's behaviour on a non-101 answer, and the close code we report.
- Fixture generators: update the `relayMessage` and `handleBadAck` anchors for 7.1.1 before re-running the `relay` and `calls` generators.
