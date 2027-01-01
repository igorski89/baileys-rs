# baileys-sqs (Rust)

A Rust port of [baileys-sqs](https://github.com/igorski89/baileys-sqs) (commit `6ef7d8b`), the WhatsApp connector that uses AWS SQS for bidirectional message queuing. It lives in the [baileys-rs](https://github.com/igorski89/baileys-rs) repository, as the `baileys-sqs` workspace member, and WhatsApp runs on that library instead of Baileys; the environment variables, commands and output messages are the same, so existing producers and consumers keep working. Known differences are listed in [SHORTCOMINGS.md](SHORTCOMINGS.md).

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Your System    │────▶│  Input Queue    │────▶│   WhatsApp      │
│                 │     │  (SQS)          │     │   (baileys-rs)  │
└─────────────────┘     └─────────────────┘     └─────────────────┘
                                                        │
┌─────────────────┐     ┌─────────────────┐             │
│  Your System    │◀────│  Output Queue   │◀────────────┘
│                 │     │  (SQS)          │
└─────────────────┘     └─────────────────┘
```

## Build

From the repository root (the crate depends on the library by path, and on [RusticMQ](https://github.com/igorski89/rusticmq) at a pinned commit for its tests):

```bash
cargo build --release -p baileys-sqs   # target/release/{baileys-sqs,listener,sender}
cargo test -p baileys-sqs              # runs against an in-process RusticMQ
```

A plain `cargo test` at the root tests the library and the connector together.

## Binaries

| TypeScript | Rust | Purpose |
|---|---|---|
| `index.ts` | `baileys-sqs` | The connector |
| `listener.ts` | `listener` | Renders QR codes and pretty-prints OUTPUT_QUEUE |
| `sender.ts` | `sender` | Queues `send_text` commands from the command line |
| — | `smoke` | Rust-only. Smoke test through the queues: a text, a poll and a vote to `SMOKE_TO`, checking acks and delivery. **Deletes what it reads from OUTPUT_QUEUE**; use a test broker only |

## Configuration

Copy `.env.example` to `.env` and adjust. The variables are those of the TypeScript connector:

- `INPUT_QUEUE`, `OUTPUT_QUEUE` (required). A queue whose URL contains `fifo` is treated as FIFO.
- `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_ENDPOINT_URL`, with `SQS_*` and `S3_*` overrides for each service.
- `SESSION_DIR`: the folder holding the session, which is the SQLite file `auth.sqlite3` in it. The folder is created if missing (mode 0700). The file also holds the connector's disappearing-messages durations (table `baileys_sqs_ephemeral`). While the connector runs, SQLite's write-ahead log keeps `auth.sqlite3-wal` and `auth.sqlite3-shm` beside it; they are part of the database, so back up all three files, or stop the connector first. Without `SESSION_DIR` (or with `SESSION_DIR=:memory:`) the session is kept in memory only: nothing is written to disk and every start pairs a new device, which suits tests and CI; the connector warns about it at start. The TypeScript connector falls back to `./auth` instead, so a deployment that relied on that default must set `SESSION_DIR=./auth`. When the file is first created, a session the TypeScript connector left in the folder (`creds.json`, key files and `ephemeral-cache.json`) is imported, so an existing pairing keeps working; the original files are left in place. A TypeScript deployment therefore moves over unchanged: with the same `SESSION_DIR`, the connector creates `auth.sqlite3` there and keeps the pairing.
- `USE_PAIRING_CODE=true` with `PHONE_NUMBER` links with a pairing code instead of the QR code. One code is requested per start, also when WhatsApp refuses it (the log says why). QR codes keep coming either way, so scanning one always works; restart the connector for a new pairing code, or, in relink mode while no device is linked, send `{"type":"relink"}`.
- `WHATSAPP_VERSION`: unset, the connector uses the WhatsApp Web version built into baileys-rs, which each release keeps current. A JSON array such as `[2,3000,1060042243]` pins a version. `latest` reads the version upstream Baileys's master currently defaults to from GitHub, and falls back to the built-in version if that fails or takes over 5 seconds. A value that does not parse is logged as an error and the built-in version is used.
- `RELINK_ON_LOGOUT=true` (Rust-only, default off; only the exact value `true`) links a new device after WhatsApp logs this one out, for example after the account moved to a new phone, instead of stopping as the TypeScript connector does:
  - On a 401 from the server (never after our own logout or a failed connect), the connector publishes `disconnected`, then `{"type":"connection","payload":{"status":"logged_out","error":...,"code":401}}`, copies `auth.sqlite3` to `auth.sqlite3.logged-out.bak` in `SESSION_DIR` (one file, replaced by the next relink), and resets the session: new credentials, every key and message secret gone. Undelivered inbox messages, the disappearing-messages durations and poll secrets are kept.
  - It then registers again at once, publishing QR codes and, with `USE_PAIRING_CODE` and `PHONE_NUMBER`, one new pairing code. WhatsApp is now unreachable for the user, so show the code or QR on another channel (a pairing code suits a single-user bot best: 8 characters to type on the new phone).
  - Until a new device is linked, commands fail with "WhatsApp is logged out; waiting for a new device to be linked" (an error ack), and the HTTP endpoint answers 503 until the next connection starts.
  - While no device is linked, pairing attempts wait 5 s, 30 s, 2 min, then 10 min. After `RELINK_WINDOW` minutes (default 30) the connector publishes `{"type":"connection","payload":{"status":"pairing_paused"}}` and waits for `{"type":"relink"}` (see Commands). This also applies to a first start without a session.
  - No message is sent after the new link. A newly linked device stays invisible to contacts until it sends one message, so the application should send one after the first `connected` that follows a `logged_out`.
- `RECONNECT_POLICY` (Rust-only): `fixed` (default, and any other value) reconnects 5 seconds after every close except a logout, as the TypeScript connector. `upstream` follows upstream Baileys' reconnect policy (as of master #3666): after a 515 (the restart that follows a new link) at once, but a second 515 in a row backs off; on 403, 411 and 440 (another client took over the session), and also 402, 405 and 406, it stops as after a logout, without touching the session; otherwise it backs off 1, 2, 4, 8, 16, then 30 seconds, each spread by ±25 % and capped at 30 s, counted from the last open connection; the first reconnect after a connection that was open for 10 seconds and then lost (408, 428) waits under 250 ms. Unlike upstream it keeps trying while no device is linked.
- `S3_BUCKET` and the other `S3_*` variables upload incoming media to S3 and put a presigned URL in `_media.url`; without them media is inlined as base64.
- `PORT`, `HTTP_HOST`, `AUTH_TOKEN` enable the HTTP endpoint. Without `AUTH_TOKEN` it accepts unauthenticated requests; an `AUTH_TOKEN` that is set but empty stops the connector at start.
- `METRICS_PORT` (and `METRICS_HOST`, default `0.0.0.0`) serves Prometheus metrics on `GET /metrics`; see [Metrics](#metrics).
- Durable inbox (Rust-only, always on; `DURABLE_INBOX` is no longer read): each received message is kept in `auth.sqlite3` from the moment its keys are used until its `messages.upsert` is on the output queue.
  - If the process dies in between, the message is published again after the restart, as a `messages.upsert`. A message whose send failed is also published again after the next restart.
  - The consumer must tolerate the same message twice: deduplicate by `key.id`, including for poll votes.
  - Rolling back to an image without the inbox leaves the kept rows in the file, with their decrypted content.
  - With an in-memory session (`SESSION_DIR` unset) nothing survives a restart.
- `DECRYPT_ADDONS=true` (Rust-only, default off; only the exact value `true` turns it on) decrypts what other people attach to messages with the messages' secrets, using the secrets kept in `auth.sqlite3`, and publishes the results as upstream Baileys 7.3.1 does. The TypeScript connector on Baileys 7.2 or later has no switch for this: it always decrypts. Not yet checked live. With it on, the output gains:
  - Poll votes: a `messages.update` with `update.pollUpdates` (`pollUpdateMessageKey`, `vote.selectedOptions` as base64 option hashes, `senderTimestampMs`). Its `meta.updates[].message_id` is the **poll's** id. The raw vote `messages.upsert` still comes first, so a consumer that decrypts votes itself (with `send_poll`'s `message_secret`) would count each vote twice.
  - Event responses: a `messages.update` with `eventResponses`.
  - Encrypted reactions (on channel and community messages, and `encReactionMessage`): a `messages.reaction`.
  - Edits made on current phones (WhatsApp 2.27 sends them as secret-encrypted add-ons): a `messages.update` with `update.message.editedMessage` and `messageTimestamp`, keyed by the edited message. With `DECRYPT_ADDONS` off they arrive only as the raw `secretEncryptedMessage` upsert.
  - Encrypted comments: the comment's `messages.upsert` carries the decrypted comment and `commentMetadata` (it replaces the raw upsert, same `key.id`). Only when the connector replays kept messages after a restart do two upserts arrive under the **same `key.id`**: the raw comment first, then the decrypted one with `commentMetadata`. Deduplicating by `key.id` alone would then keep the raw one, so prefer the upsert with `commentMetadata`.
  - Secret-encrypted edits (of events, polls and newer messages): a `messages.update` with `message.editedMessage`.
  - Meta AI replies: a `messages.upsert` (`notify`, or `append` when offline) from the bot's `@bot` JID. Without the switch they are refused (NACK 495) and never published. They are not kept in the durable inbox: a crash between their receipt and their publish loses them.
  - The raw add-on's `messages.upsert` carries its target key from this account's side, as upstream sends it.
- Message keys carry `device` whatever `DECRYPT_ADDONS` says (upstream master #3615): the sender's device, `0` for their phone, absent for channels, bots and history, and on the update keys of edits and deletes. Our own sent messages' keys don't carry it (upstream's own message is a protobufjs message, whose key JSON has only `remoteJid`, `fromMe`, `id` and `participant`); a message sent from our phone does (`fromMe: true`, `device: 0`). Commands ignore `device` in the keys you pass.
- `GROUP_HISTORY` (Rust-only, on by default since 2026-12-27 as upstream; only the exact value `false` turns it off) receives the recent messages a member's phone shares when it adds this account to a group (upstream Baileys 7.3.1 with `autoImportGroupHistory`):
  - The bundle itself arrives as a `messages.upsert` whose message is a `messageHistoryBundle` (with `false` the bundle message still arrives, but nothing is imported).
  - Its messages follow as one `messaging-history.set` with `chats: []`, `contacts: []` and the `messages`, newest first, each with `groupHistoryIndividualMessageInfo.bundleMessageKey` naming the bundle; no `syncType` or other sync fields. The same message may also come by other routes: deduplicate by `key.id` and `key.participant`. Media in them is not downloaded, as for history sync.
  - A device advertises that it receives group history only when it is linked, but in the live check (2.27 phones) a device linked without it received and imported bundles too.
  - Who may share a group's history: `memberShareGroupHistoryMode` (`admin_share` or `all_member_share`) in fetched group metadata, and a `groups.update` when it changes.
- `STATUS_SESSIONS` (Rust-only; on by default since R11, 2026-12-30, as upstream) decrypts statuses on their own status-scoped Signal session, as upstream Baileys 7.3.1 does: unset (or any value but `forced` and `false`) for a status (`status@broadcast`, or a group `<status>`) whose stanza asks for it with `<meta session_scope="status">` (upstream's default, receiver mode), `forced` for every `status@broadcast` stanza. With exactly `false` (the default before R11), such statuses are decrypted on the chat session as before: they still arrive, but a status's handshake replaces the chat session that was open, so this account's own messages to that contact then go out on the status ratchet. A status that fails to decrypt because of this has not been reproduced; upstream added status sessions for statuses that did fail. The status sessions are kept in `auth.sqlite3` (a `status_sessions` table, sealed when the session database is encrypted). A message that keeps failing to decrypt makes the connector rebuild the sender's session (in groups and statuses too, where before R11 nothing happened), as upstream does, whatever the value. An older image ignores the status sessions it finds after a rollback, and decrypts those statuses on the chat session again.
- Removed switches (2026-12-30): `CHANNEL_POSTS`, `SEND_TO_MISSED_DEVICES`, `ROTATE_GROUP_SENDER_KEYS`, `REPORT_WITHHELD_MESSAGES`, `STATUS_READ_RECEIPTS` and `RECEIPT_FIELDS_BY_STATUS`. Their behaviour is now always on, as upstream (channel posts as 7.3.1 sends them; a 1:1 send also goes to the devices the server says it missed, #3483; our group key is replaced when a member who holds it leaves, removes a device or reinstalls, #3298; messages kept off linked devices are published as stubs naming the reason, #3271; status receipts as WhatsApp Web sends them, #3279; group and status receipts name their time by status, ad4b9dd9). A value set for one is ignored, and the connector logs a warning at startup.
- Removed switches (2026-12-30, R11): `STATUS_STANZAS`, `GROUP_ADMIN_REPORTS`, `RETRY_MISSING_PRE_KEY`, `STREAMING_SIDECAR`, `STATUS_REACTIONS_PAIRWISE` and `SOUND_STICKER_FORWARDS`, ignored with a startup warning. Always as upstream now: status receipts carry `class="status"`, a `<status>` stanza from anything but `status@broadcast`, a group or a channel is refused, an undecryptable group status older than a day gets no retry, and a status's key is `fromMe` when it was posted from this account's phone under its LID and names the poster's other address in `key.participantAlt`; a group's admin-reports change is a `groups.update` with `allowAdminReports`; a handshake whose one-time pre-key is gone is retried and published as a stub (`decryptPreKey failed: unknown prekey`); sent video and audio carry a `streamingSidecar`; a status reaction goes pairwise to the poster (its `participant`, taken to its LID when known) and this account's other devices, and one whose key has no `participant`, isn't `fromMe` and comes without `options.statusJidList` is refused; a forwarded sticker with sound keeps its `audioStickerMessage` wrapper (without its sound to a channel, status or bot) and a quoted one is quoted without its sound.
  - `send_text`, `send_media`, `send_poll`, `send_location`, `send_contact` and `raw` publish a post. Media is uploaded to the channel upload paths, unencrypted, and published with the upload's handle (also a server-made thumbnail for images and videos). `options.newsletterSubscriberOnly: true` marks a post (or an edit or delete) as for subscribers only. `options.quoted` keeps a quote of a post of the same channel; a quote from another chat is left out.
  - The server's acknowledgement of a post carries its `server_id`, which reactions and deletes need. It comes after the `command_ack` (which has only `message_id`), in one of two ways: usually merged into the post's own `messages.upsert` (`type` `append`), which then has `key.server_id` and `status` `SERVER_ACK`, because that upsert waits about 100 ms to be published and the acknowledgement comes sooner; otherwise as a `messages.update` with `update.key.server_id` and `update.status` 2 (`SERVER_ACK`), keyed by the post's id. Read both, as upstream's documentation says. A post rejected by the server gets the usual `messages.update` with `status` 0 (`ERROR`).
  - `send_edit` and `send_delete` with the post's `message_key` (its `id`; `remoteJid` defaults to `to`) edit or delete it under the post's own id. A delete needs the post's `server_id`: put it in `message_key.server_id`, or send the delete after the post's `messages.update` arrived on the same connection (the connector remembers the last 1024). Both wait for the server; a refusal is an error ack with the server's code (for example 403), and does not mark the post as failed. 409 means another edit, delete or reaction of the same post is still waiting, and 408 that the server did not answer in time.
  - `send_reaction` reacts to a post (the reaction is its own stanza, an empty `reaction` takes it back); `message_key.server_id` is needed in the same way, and the reaction waits for the server.
  Off, channel sends go out in Baileys 7.0.2's format, as before. Receiving from channels is the same either way.
- Either way, received messages gain upstream 7.3.1's `statusKind` (`personal` for `status@broadcast`, `group`, `channel`) and `isGroupStatus` (`true` for a group status or a reaction to one) when they apply.
- `LOG_LEVEL` (pino level names) and `SOCKET_URL`. As with pino, the level covers the connector and the WhatsApp library; other crates log warnings and errors only. `RUST_LOG`, when set, replaces the filter.

The bucket is not created automatically.

## Commands

Send the JSON below to `INPUT_QUEUE`, or POST it to `http://<host>:<PORT>/commands` with `Authorization: Bearer <AUTH_TOKEN>`. `GET /health` returns `{"ok":true,"connected":<bool>}` without authentication.

| `type` | Fields |
|---|---|
| `send_text` | `text`, or a full content object in `message`; `options` |
| `send_media` | `media: {type, data_base64 \| url, mimetype?, filename?}`; `message` (its `text` becomes the caption); `options` |
| `send_presence` | `presence`: `composing`, `recording` or `paused` |
| `send_reaction` | `reaction` (empty string removes it), `message_key` |
| `send_read_receipt` | `message_key` or `message_keys` |
| `send_edit` | `text`, `message_key` (`fromMe` defaults to true) |
| `send_delete` | `message_key` (`fromMe` defaults to true) |
| `send_location` | `location: {latitude, longitude, name?, address?}` |
| `send_contact` | `contact` or `contacts`, each with a `vcard` |
| `send_poll` | `poll: {name, values, selectableCount?, contentType?, optionImageHashes?}`; `options` |
| `vote_poll` | `message_key` (the poll's), `selected_options` (option names; empty withdraws the vote), `message_secret`? (base64), `poll_creator_jid`?, `voter_jid`? |
| `request_resend` | `message_key` or `message_keys` |
| `decrypt_scheduled` | `message` (a scheduled message's placeholder, as received in `messages.upsert`), `reveal_key` (base64, from `scheduled-message.key`), `timestamp`?; needs `correlation_id` |
| `group_allow_admin_reports` | `allow` (true or false); `to` is the group |
| `group_fetch_admin_reports` | none; `to` is the group |
| `group_report_message_to_admins` | `message_id` or `message_key.id`; `to` is the group |
| `reset_group_sender_key_memory` | none; `to` is the group |
| `send_group_history` | `receivers` (JIDs or phone numbers), `messages` (the group's messages, as received), `options`?; `to` is the group |
| `raw` | `body`: any Baileys `sendMessage` content object; `options` |
| `relink` | none (no `to`); only with `RELINK_ON_LOGOUT=true` while no device is linked; over HTTP only with `AUTH_TOKEN` set |

`to` is a phone number or a JID. `options` follows Baileys' send options (`quoted`, `ephemeralExpiration`, `messageId`, …). A command with a `correlation_id` gets a `command_ack` on `OUTPUT_QUEUE`:

```json
{"type":"command_ack","payload":{"correlation_id":"...","command_type":"send_text","to":"1234567890@s.whatsapp.net","from":"18005551234:1@s.whatsapp.net","me_lid":"123456789012345@lid","ok":true,"message_id":"3EB0..."}}
```

On failure `ok` is false and `error` holds the message. `send_poll` acks carry `message_secret` (base64), needed to decrypt votes later. A command that arrives before the first connection has succeeded (right after start, or while that first connect keeps failing) is dropped with the log line "Socket not initialized", and its ack still says `ok: true`, with `to`, `message_id` and `from` null, as the TypeScript connector does (`index.ts` `handleCommand` returns nothing, and the ack is sent for any result). Recognise it by `ok: true` with `to` null: every command that runs names its chat in `to`. After that, the last socket is kept while a later connection is down, so a send then fails with `ok: false`; after a logout with `RELINK_ON_LOGOUT`, commands are refused with an error until a new device is linked.

`relink` is not in the TypeScript connector. While no device is linked in relink mode, it restarts the pairing window at once (ending a `pairing_paused` wait) and allows one more pairing code, published with the next QR code. It is refused (an error ack, or HTTP 400) when a device is linked, since it never logs one out, and when `RELINK_ON_LOGOUT` is off; over HTTP without `AUTH_TOKEN` it is refused with 403, because it hands out link material. The codes themselves arrive on `OUTPUT_QUEUE`.

The three `group_*admin*` commands are not in the TypeScript connector; they call upstream 7.3.0's `groupAllowAdminReports`, `groupFetchAdminReports` and `groupReportMessageToAdmins`. Only a group admin may change the setting or fetch the reports; WhatsApp's refusal comes back as the ack's `error`. The reports come only in the `command_ack`, so `group_fetch_admin_reports` needs a `correlation_id`; without one the query runs and its result is dropped. The ack carries `reports`: `[{"messageId", "reporters": [{"jid", "timestamp"}]}]`, `timestamp` in seconds (0 when WhatsApp sends none). `group_report_message_to_admins` reports a message in the group to its admins (the group must allow it) and echoes its id as `message_id`. Not yet checked live.

`reset_group_sender_key_memory` is not in the TypeScript connector; it calls upstream's `resetGroupSenderKeyMemory`. It makes the next message to the group hand this account's sender key to every member device again, which can help when members can't read this account's group messages. It changes nothing on WhatsApp's side by itself and waits for a send in progress.

`send_group_history` is not in the TypeScript connector; it calls upstream 7.3.1's `sendGroupHistory`, WhatsApp's "Send message history": the group's recent messages go to new members as one encrypted bundle, sent to the receivers and this account's other devices only, and then a notice to the whole group. The connector keeps no messages, so `messages` carries them, as they came in `messages.upsert` (upstream-shaped `WAMessage`s; the ones WhatsApp would share are picked: the last 30 days, at most 100, text, media, contacts, locations, polls, events, albums and deleted messages, never view-once media or group statuses). Each receiver must be a member (by LID or phone number). Only admins may send history, or every member when the group's "Send message history" setting allows it. `options` follows upstream: `sendNotice` (false skips the notice), `limit`, `timeLimitSeconds`, `mediaUploadTimeoutMs`, `pinnedMessages` (most recently pinned first; the latest one, if older than the window and not media, goes in too), `commentMessages`, `themeMessage` and `pollAddOptionMessages` (poll options, with `pollAddOption`). The ack carries the bundle's ID as `message_id`, `notice_id`, `shared_message_ids` (the in-window messages that went in, newest first) and, if the notice failed after the bundle was delivered, `notice_error`. Refusals come back as the ack's `error` with upstream's texts. Nothing remembers who already got the history: each command sends to every receiver given. Checked live on 2026-12-28: a member re-added without the phone's own history got it, and their phone showed it as shared history.

```json
{"type":"send_group_history","to":"120363000000000000@g.us","receivers":["92222222222222@lid"],"messages":[{"key":{"remoteJid":"120363000000000000@g.us","fromMe":true,"id":"3EB0..."},"message":{"conversation":"hello"},"messageTimestamp":1767000000}],"correlation_id":"h1"}
```

`vote_poll` is not in the TypeScript connector. It works in 1:1 chats and groups, on polls with one or several choices. A new vote from the same account replaces its previous one, and an empty `selected_options` withdraws it. The connector remembers every poll it sees in `messages.upsert`, received or sent (in the session database), so for those the poll's `id` is enough, and both the option names and the poll's limit on selected options (`selectableCount`, 0 for any number) are checked. For any other poll, such as one known only from a history sync, give `message_secret` (the poll's `messageContextInfo.messageSecret` or the history message's `messageSecret`, base64) and the poll's key as it appears in that message (`remoteJid`, `fromMe`, and `participant` in groups). Option names and their number are then sent unchecked. Its ack carries `poll_creator_jid` and `voter_jid`, the JIDs the vote is encrypted with: by default the creator's and our own, deviceless, in the chat's addressing mode (LIDs in a LID chat). Those are what WhatsApp clients decrypt with.

Add-ons and statuses as upstream Baileys 7.3.1 sends them go through `raw` (or `send_text` with a content object in `message`) and through `options`, in upstream's shapes:

- `{"pollVote":{"key":<the poll's key>,"selectedOptions":["A","B"]}}` votes (an empty list withdraws the vote; an image option goes by its 32-byte hash as `{"type":"Buffer","data":"<base64>"}`). `{"eventResponse":{"key":<the event's key>,"response":"going"|"notGoing"|"maybe","extraGuestCount":1}}` answers an event. `{"addPollOption":{"key":<the poll's key>,"optionName":"C"}}` adds an option to a group poll (at most 255 characters). Each is encrypted with the parent's secret, which the connector keeps in `auth.sqlite3` for every message it received or sent (with or without `DECRYPT_ADDONS`), also under the chat's other ID; for anything else (a history-sync message, say) pass `messageSecret` (32 bytes, base64 or Buffer JSON). The key is the parent's key as events carry it: `remoteJid`, `fromMe`, `id`, and in groups `participant`; `remoteJidAlt` and `participantAlt` are used when present. They go only to the chat the parent is in (individual chats and groups), and fail with upstream's 400 text otherwise (`Message secret not found; pass pollVote.messageSecret`, `pollVote must be sent to the chat the message is in`, ...). `vote_poll` still works as before.
- `{"keep":<key>}` keeps a message in a chat with disappearing messages, `{"unkeep":<key>}` lets it disappear again.
- `{"event":{..., "reminderOffsetSec":3600}}` reminds guests that many seconds before the event starts.
- `options.groupStatus: true` with `to` a group posts a group status (the post is wrapped in `groupStatusMessageV2`); a reaction or delete of a group status needs it too (`raw` with `react` or `delete` and the status's key), so the stanza is marked as a group status. `send_text`, `send_media` and `raw` take it.
- A personal status is a send to `status@broadcast` with `options.statusJidList` (who may see it; include this account's own JID for its phone to show it), and for text `options.backgroundColor` and `options.font`. `options.statusMentions` (at most 5 user or group JIDs) mentions them: the status names them, and each gets a mention notice in its own chat after the status (a failed notice is only logged). The `command_ack`'s `message_id` is the status's.
- A reaction to a status is `raw` `{"react":{"text":"👍","key":<the status's key, with participant>}}` to `status@broadcast`; it goes pairwise to the poster, as upstream 7.3.1 sends it.

HD photos, albums and image polls as upstream Baileys 7.3.1 sends them go through the same content objects (`send_media`'s `message`, `raw`'s `body`):

- `"association":{"type":<type>,"parent":<key or whole message>}` links a message to one sent before. The parent key is `{"remoteJid":<chat>,"fromMe":true,"id":<message_id from its ack>}`. A child of a parent this connector sent and whose server ACK hasn't come yet waits for that ACK (at most the query timeout) before uploading and sending; a parent ACK with an error fails the child with that code. Album images never wait.
- **HD photo:** first `send_media` the normal photo, then `send_media` the larger one with `"message":{"association":{"type":"HD","parent":<the first one's key>}}`. In chats and groups the HD copy goes wrapped (`associatedChildMessage`) and marked `<meta message_association_type="hd_image_dual_upload"/>`. A video with `HD` becomes an `HD_VIDEO_DUAL_UPLOAD` copy. Refused (400) for view once, video notes, GIFs, edits and `status@broadcast`.
- **Album:** `raw` `{"album":{"expectedImageCount":2,"expectedVideoCount":0}}`, then each image or video with `"association":{"type":"MEDIA_ALBUM","parent":<the album's key>}` (or the older `"albumParentKey":<key>`, the same on the wire; not both).
- **Image poll:** `send_poll` (or `raw` `{"poll":…}`) with `"contentType":"IMAGE"` and `"optionImageHashes"`: one SHA-256 digest per option, of the exact image file that will be sent for it, in option order, each `{"type":"Buffer","data":"<base64>"}`. It always goes as `pollCreationMessageV3`. A missing digest, a wrong count or a digest that isn't 32 bytes fails with 400 (`Provide one SHA-256 image digest per image poll option`). Then send each option's image with `"caption":<option name>` (`send_media`'s `message.text`) and `"association":{"type":"MEDIA_POLL","parent":<the poll's key>}`; it goes wrapped in `pollCreationOptionImageMessage`. Votes on an image poll are the hashes of the option names, as in any poll: the phones send that and ignore a vote that carries the `optionHash` instead (checked live). So `vote_poll`, or `raw` `pollVote` with option names, votes on one as on any other poll.
- Other association types (`BOT_PLUGIN`, `HEVC_VIDEO_DUAL_UPLOAD`, `ORIGINAL_IMAGE_DUAL_UPLOAD`, ...) are written as given; an unknown name fails with 400.

Stickers with sound and sticker packs as upstream Baileys 7.3.1 sends them go through the same content objects:

- **Sticker with sound:** `send_media` with `"media":{"type":"sticker","data_base64":<WebP>}` and `"message":{"sound":{"type":"Buffer","data":"<base64>"}}` (or `"sound":{"url":<HTTP(S) URL or file path on the connector's host>}`), or `raw` `{"sticker":<Buffer or {url}>,"sound":<Buffer or {url}>}`. The sound must be Ogg Opus or MP4/M4A, at most 1 MB and 30 seconds; anything else fails with 400 before anything is uploaded (`Sticker sound must be Ogg Opus or MP4/M4A audio`, `... not be larger than 1 MB`, `... be readable and at most 30 seconds long`), and so does a channel, `status@broadcast` or a bot as `to` (`Stickers with sound cannot be sent to channels, statuses or bots`). It goes as `audioStickerMessage`.
- **Sticker pack:** `raw` `{"stickerPack":{"name":"Cats","publisher":"Me","cover":<PNG or other image>,"stickers":[{"data":<WebP or other image>,"emojis":["😺"],"accessibilityLabel":"a cat"}],"description":"…","packId":"cats-1"}}`, every file a Buffer or `{url}`. 1 to 60 stickers, at most 180 emojis in all, WebP stickers at most 1 MB (sent unchanged); other images are converted to 512x512 WebP (lossless, first frame only), and the cover becomes the 252x252 PNG tray icon. A preview is drawn from the stickers. `packId` (1 to 128 letters, digits, `.`, `_`, `-`) is random when left out. Not to channels. Each refusal is a 400 with upstream's text, before anything is uploaded.

`request_resend` is not in the TypeScript connector either. It asks this account's primary phone to resend the content of received messages that arrived without it: a `messages.upsert` whose message has `messageStubType` 2 (`CIPHERTEXT`) and an empty `message`, typically because the sender's client encrypted no copy for this device. WhatsApp's own resend request (Baileys' `requestPlaceholderResend`) is made once, automatically, when such a message arrives; if the phone is offline then, the content never comes, and the connector logs a warning. Once the phone is online, send `request_resend` with the stub's key (`remoteJid` defaults to `to`, `fromMe` to false, and groups need `participant`). Each key waits two seconds, as upstream does, before the request goes out. The ack's `request_ids` holds, for each key, the request id, `"RESOLVED"` if the content arrived meanwhile, or null if a request for it is already pending. The content arrives as a `messages.upsert` with the same key and the request id as `requestId`. The phone is not bound to answer: in the only live test (2026-10-22, two messages about seven hours old that the phone itself had already shown and marked read), it answered neither request, with the phone unlocked and WhatsApp open. When every message from one contact arrives this way, their client has cached this account's devices from before this device was linked; sending that contact one message from the connector made their next messages readable.

`decrypt_scheduled` is not in the TypeScript connector either. A scheduled message arrives early as a placeholder (`message.conditionalRevealMessage`) and is published again with its content when its key arrives at the scheduled time. If the connector restarted in between, it no longer has the placeholder; it then publishes the key as `scheduled-message.key` instead (see Output). Keep placeholders by `message.conditionalRevealMessage.revealKeyId`; when a key comes for one, send `decrypt_scheduled` with the placeholder exactly as received, the key and its `timestamp`. The connector decrypts it and publishes it as the library's reveal's `messages.upsert` (`notify`): the placeholder's key and push name, the content and the scheduled time. It can come after the `command_ack` (`revealed: true`, `message_id`). The reveal's `chats.update` is not repeated. Keys that match no placeholder can be dropped after a while: when a key really comes before its message, the message is published readable at once, with nothing left to match. Without a `correlation_id` or a connection the command fails. Either event can come first, as they use different FIFO groups. Skip a placeholder that already has readable content under its id (the sender's phone may also send it later as an ordinary message) or was removed (an unscheduled message arrives as a delete, `messages.update` with `messageStubType` 1). A message you schedule from your own phone gets its key at once (`own: true`) and is published when WhatsApp posts it; after a restart that comes as `scheduled-message.post` with `status` `SUCCESS` (send `decrypt_scheduled` then) or a failure.

Outgoing sends to a chat with disappearing messages carry the chat's duration, learned from `chats.update` and from incoming messages and kept in the session database, unless `options.ephemeralExpiration` is set.

## Output

Every WhatsApp event is published as

```json
{"id":"messages.upsert-1700000000000-0.123","type":"baileys_event","event":"messages.upsert","meta":{...},"payload":{...}}
```

with Baileys' event names and payload shapes (`meta` summarises `messages.upsert`, `messages.update` and `presence.update`; incoming images, videos, audio and documents are attached to each message as `_media`, also inside disappearing, view-once and document-with-caption wrappers). Connection changes are `{"type":"connection","payload":{"status":"connected"}}` or `{"status":"disconnected","error":...,"code":...}`, and with `RELINK_ON_LOGOUT=true` also `{"status":"logged_out","error":...,"code":401}` and `{"status":"pairing_paused"}`; QR codes are `{"type":"qr","payload":{"qr":...}}`, and pairing codes `{"type":"pairing_code",...}`. By default the connector reconnects five seconds after every close except a logout (401); see `RELINK_ON_LOGOUT` and `RECONNECT_POLICY` for the other choices.

App-state changes made on another device include, as upstream master's #3291: `chats.clear` (`{id, keepStarred, messageRange}`, the range as protobuf JSON with its timestamps as strings), `chats.lock-settings` (`{hideLockedChats, hasSecretCode}`; the secret code itself is never published) and `favorites.update` (`{ids}`, the whole list in order). From #3399 (R22), mostly for business accounts: `labels.sublist` (`{type: "set", predefinedId, chatId, subListId}` or `{type: "remove", predefinedId, chatId}`), `chat-notes.update` (`{id, deleted: true}` or `{id, deleted: false, type, chatJid, content, createdAt?, modifiedAt?}`), `labels.reorder` (`{sortedLabelIds}`) and `quick-replies.update` (`{id, deleted, action}`, the action as protobuf JSON). From #3394 (R34): `status-mute.update` (`{id, idAlt?, muted}`: a person's or a group's statuses muted or unmuted; `idAlt` is the person's other address when the store knows it). A community owner change gives `groups.update` (`{id, owner, author?, authorPn?}`) and `community.owner.update` (`{id, oldOwner?, newOwner, timestamp}`). From #3397 (R35): `contacts.number-change` (`{oldJid, newJid, oldLid?, newLid?, timestamp?}`; sends keep going to the JID you pass), `contacts.lid-change` (`{oldLid, newLid}`), `contacts.sync-request` (`{after?}`) and `account.notice` (`[{id, accepted?, stage?, version?, timestamp?}]`, WhatsApp's notices to the account changed on another device; nothing is accepted). A `contacts` notification's `<update>` gives `contacts.update` with `imgUrl: "changed"`. A first login without history now syncs app state in the background before `creds.update` raises `accountSyncCounter` (#3273).

Group notifications, as upstream v7.4.0 (#3395, R33): every action of a notification is processed in order, and later stub messages of one notification get ids ending in `-1`, `-2`, …; as upstream, the new group events aren't held while a notification is processed, so they can reach the queue before that notification's stub messages and `groups.update`. New events: `groups.delete` (`{id, timestamp, author?, reason?}`), `group.admin-report` (`{id, timestamp}`), `group.invite-revoked` (`{id, participant, expiration, author?}`), `community.groups.update` (`{id, action, direction, groups, reason?, author?, timestamp}`), `community-participants.update` (`{id, linkedGroupJid?, author?, action, participants}`), `groups.dirty` (a list of group JIDs) and `group.membership-request` (`{id, method?, parentGroupJid?, timestamp}`). `groups.update` carries more fields (ephemeral duration and trigger, subject owner, description id, restrict threshold, growth lock, and the MEX properties with `propertyUpdateTime`), and `group.join-request` adds `participantUsername`, `parentGroupJid` and `suppressSystemMessage`.

Keys WhatsApp delivers to the device (`appStateSyncKeyShare`, `senderKeyDistributionMessage`, `fastRatchetKeySenderKeyDistributionMessage`, and the newer `groupRootKeyShare`, `groupRootKeys`, `rootSecretDistributeMessage`, `sharedDeviceContactHashKeyShare`, `revealKey` and `spieKey`) are removed from published events; the rest of the message, including `messageSecret`, is kept. The one exception is `scheduled-message.key` (`{revealKeyId, revealKey, timestamp, own, chat?}`), which exists to carry a scheduled message's key, as `revealKey` in base64; it comes only when the connector can't reveal the message itself, with `scheduled-message.post` (`{revealKeyId, status}`) for your own messages. A key only opens its own message, whose content is published once it is revealed anyway; but your own messages' keys are published when you schedule them, before their time.

A WhatsApp Business account that uses chat assignment (agents on its devices) also gets `agent.update` (`{id, name, deviceId, deleted, isMe, removed}`) and `chat-assignment.update` (`{jid, agentId}`, an empty `agentId` clears it), as upstream Baileys 7.3.1 emits them; other accounts never see them. There are no commands to assign chats (see SHORTCOMINGS.md). Not checked live (no business account).

For FIFO queues the group id is the chat (or the event type when there is none) and the deduplication id is a readable prefix plus the SHA-256 of the content, so a redelivered event is dropped within SQS's five-minute window. A connection status is never dropped: the same status recurs (`connected` after every reconnect), so its id also carries the send time. The `sender` uses a random deduplication id.

## Metrics

With `METRICS_PORT` set (the documented port is 9464), `GET http://<host>:<METRICS_PORT>/metrics` serves metrics in the Prometheus text format. It has its own listener, separate from the command endpoint, and no authentication, so keep the port on an internal network. The TypeScript connector has no metrics. Without `METRICS_PORT` nothing is recorded. Labels stay low-cardinality (no JIDs or message ids); the scraper is expected to add instance and service labels.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `baileys_connection_state` | gauge | `state`: connecting, open, closed | 1 for the current state |
| `baileys_reconnects_total` | counter | `code` (close code, or `none`) | Connections closed and retried |
| `baileys_logged_out_total` | counter | | Closes with 401: the device was unlinked |
| `baileys_relinks_total` | counter | | Sessions reset to link a new device after the server logged this one out (`RELINK_ON_LOGOUT`) |
| `baileys_pairing_code_requests_total`, `baileys_qr_codes_total` | counter | | Above 0 on a paired device means the session was lost |
| `baileys_session_import_total` | counter | `result`: ok, failed | Imports of a TypeScript session folder |
| `baileys_last_message_received_timestamp_seconds` | gauge | | Unix time of the last new incoming message |
| `baileys_messages_total` | counter | `direction`: in, out; `type`: content field (`conversation`, `imageMessage`, …), `stub` or `none` | Messages in `messages.upsert` (new, own and offline ones; not history syncs) |
| `baileys_messages_without_content_total` | counter | `reason` (`Message absent from node`, `Bad MAC`, `sender_drop` for a Restricted chat, …) | Incoming messages that arrived as `CIPHERTEXT` stubs |
| `baileys_missing_content_unrecovered_total` | counter | | Of those absent from node, the ones whose content never came from the phone |
| `baileys_placeholder_resends_total` | counter | `result`: requested, answered | Resends asked of the phone (automatic and `request_resend`) and its answers |
| `baileys_events_published_total`, `baileys_publish_errors_total` | counter | `event` (event name or message type) | Publishes to OUTPUT_QUEUE |
| `baileys_publish_duration_seconds` | histogram | | Time per publish |
| `baileys_commands_total` | counter | `type` (known commands, else `unknown`); `result`: ok, error | Commands from INPUT_QUEUE and HTTP |
| `baileys_command_duration_seconds` | histogram | `type` | Time per command |
| `baileys_input_poll_errors_total` | counter | `stage`: receive, delete | INPUT_QUEUE errors |
| `baileys_media_total` | counter | `type`: image, video, audio, document; `result`: ok, download_failed, upload_failed | Incoming media |
| `baileys_media_duration_seconds` | histogram | `type`; `stage`: download, upload | Time per download or S3 upload |
| `baileys_media_bytes` | histogram | `type` | Size of downloaded media |
| `baileys_event_queue_depth` | gauge | | WhatsApp events waiting to be handled |
| `baileys_events_dropped_total` | counter | | Events dropped because handling lagged |
| `baileys_prekeys`, `baileys_signal_sessions` | gauge | | Pre-keys and Signal sessions in `auth.sqlite3`, counted every minute |

These come from inside the library (its `metrics` feature, which the connector turns on):

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `baileys_decrypt_failures_total` | counter | `type`: pkmsg, msg, skmsg, plaintext, other | Encrypted parts of incoming messages that failed to decrypt. One message can carry several parts, so this counts parts by Signal message type, where `baileys_messages_without_content_total` counts the resulting messages by reason |
| `baileys_retry_receipts_total` | counter | `direction`: sent, received | Retry receipts we sent (asking a sender to resend) and received (a recipient asking us) |
| `baileys_prekey_uploads_total` | counter | `result`: ok, failed | Pre-key uploads; failed means it gave up after the retries |
| `baileys_app_state_syncs_total` | counter | `collection` (the five app-state collections); `result`: ok, retry, blocked, failed | App-state collection syncs; blocked means a key is missing and the collection waits for it |
| `baileys_history_notifications_total` | counter | `sync_type` (`INITIAL_BOOTSTRAP`, `RECENT`, `FULL`, …); `processed`: true, false | History sync notifications received |
| `baileys_lid_lookups_total` | counter | `direction`: pn_to_lid, lid_to_pn; `result`: hit, miss | JIDs looked up in the PN-LID mapping (after asking the server when needed) |
| `baileys_keepalive_timeouts_total` | counter | | Connections closed because the server stopped answering (408) |
| `baileys_query_timeouts_total` | counter | | Queries to the server that got no answer in time |
| `baileys_worker_panics_total` | counter | `worker`: connection, message, receipt, call, notification, … | Library workers that panicked (a bug); each closes the connection with 500 and the connector reconnects. If the connector's own WhatsApp loop panics, the process exits non-zero (a restart policy brings it back) |
| `baileys_task_panics_total` | counter | `task`: bad ack, groups dirty, placeholder resend, privacy token issue, … | One-off library side tasks that panicked (a bug); only that task is lost and the connection stays open |
| `baileys_inbox_write_failures_total` | counter | — | Received messages that could not be kept (they were published without the guarantee) |
| `baileys_inbox_replays_total` | counter | — | Kept messages published again after a restart |
| `baileys_inbox_dropped_total` | counter | `reason`: expired, attempts, unreadable | Kept messages given up |
| `baileys_socket_queue_depth` | gauge | `queue`: message, receipt, notification, call, own message | Stanzas added to a library worker's queue and not yet taken by the worker. It stays near 0; a queue that keeps growing means handling has stalled or can't keep up, and the library logs a warning at 1000 |

Some alerts that would have caught past incidents: `baileys_pairing_code_requests_total > 0` or `baileys_qr_codes_total > 0` on a paired device (lost session); `baileys_connection_state{state="open"} == 0` for a few minutes; `time() - baileys_last_message_received_timestamp_seconds` above what the account normally sees; `increase(baileys_messages_without_content_total[1h]) > 0`; `increase(baileys_prekey_uploads_total{result="failed"}[1h]) > 0`; `increase(baileys_worker_panics_total[1h]) > 0`; `increase(baileys_task_panics_total[1h]) > 0`; `baileys_app_state_syncs_total{result="blocked"}` rising; `baileys_signal_sessions` not growing while contacts write.

## Local development

Docker Compose starts RusticMQ (a Rust port of ElasticMQ, built from its GitHub repository with the same `elasticmq.conf`), MinIO, the connector, the listener and the sender. The images are built from the repository root so the library is in the build context. Run Compose from `baileys-sqs/`:

```bash
docker compose up --build
docker compose logs -f listener   # QR code and messages
docker compose run --rm sender
```

The image alone, for linux/amd64 and linux/arm64, from the repository root (the build stage cross-compiles on the builder's own platform; the image runs as uid 1001 in `/app`, like the TypeScript image, and its command is `baileys-sqs`, with `listener` and `sender` beside it):

```bash
docker buildx build --platform linux/amd64,linux/arm64 -f baileys-sqs/Dockerfile -t <registry>/baileys-rs:latest --push .
```

Without Docker:

```bash
# 1. Queue server, from a RusticMQ checkout
cargo run --release -- --config path/to/baileys-rs/baileys-sqs/elasticmq.conf

# 2. Environment
export AWS_REGION=elasticmq AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local
export AWS_ENDPOINT_URL=http://localhost:9324
export INPUT_QUEUE=http://localhost:9324/queue/input-queue
export OUTPUT_QUEUE=http://localhost:9324/queue/output-queue
export SESSION_DIR=./auth_info_baileys

# 3. Connector, listener and sender, each in its own terminal
cargo run --release --bin baileys-sqs
cargo run --release --bin listener
cargo run --release --bin sender -- "+1234567890" "Hello, World!"
```

WhatsApp blocks connections from many data-centre IPs; pair from a local machine first.

## License

MIT. Igor Ievsiukov <igor.ievsiukov@gmail.com>
