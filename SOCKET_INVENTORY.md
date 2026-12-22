# Socket inventory (STRATEGY.md §3, 2026-12-22)

This measures what sits in `src/socket/` against the three layers in STRATEGY.md §3:
- **core:** protocol logic, kept mapped to upstream;
- **shell:** runtime, designed freely;
- **edge:** the compatibility contract.

The counts were made with grep on master `6aa196c`. **[measured]**

## Size

- `src/socket/`: 12,889 lines in 32 files.
- Upstream's `src/Socket/*.ts` at 7.2.4: 12,193 lines in 11 files.
- Most of what upstream keeps in `Utils/` and `WABinary/` already lives in core modules outside `src/socket/` here, such as `groups.rs`, `messages.rs` and `relay.rs`.

## Per file

Columns:
- **build:** `BinaryNode::new` calls.
- **parse:** `.attr(` / `.attrs.` / `.child(` / `.children(` calls.
- **await:** `.await` and `tokio::` uses.

Classes:
- **S:** shell, with no protocol logic worth moving.
- **S+c:** shell with inline stanza building or parsing.
- **c:** a pure core helper that happens to live in `socket/`.
- **E:** edge.

| File | Lines | build | parse | await | Upstream | Class | Note |
|---|---:|---:|---:|---:|---|---|---|
| actor.rs | 1865 | 24 | 68 | 120 | socket.ts, messages-recv.ts | S+c | `node()` (420 lines) routes every incoming stanza; `response()` (180) routes IQ answers; pre-key upload nodes |
| mod.rs | 1891 | 2 | 6 | 99 | socket.ts | S | Config, connect, query routing, device lookup |
| events.rs | 1015 | 0 | 0 | 42 | Utils/event-buffer.ts | S | Typed events and the buffer |
| events/upstream.rs | 554 | 0 | 0 | 0 | Types/Events.ts | E | Upstream-shaped JSON for events |
| events/projection.rs | 422 | 0 | 0 | 0 | Types/Events.ts | E | Typed events → upstream maps |
| relay.rs | 643 | 1 | 3 | 30 | messages-send.ts | S | Calls `crate::relay` (core) |
| scheduled.rs | 586 | 0 | 0 | 38 | messages-send.ts / messages-recv.ts | S | Core is `crate::scheduled` |
| notifications.rs | 581 | 6 | 27 | 57 | messages-recv.ts | S+c | Inline parsing of several notification types |
| send.rs | 571 | 2 | 2 | 29 | messages-send.ts | S | `SendOptions::from_json` is edge |
| app_state.rs | 535 | 4 | 10 | 70 | chats.ts | S | Core is `crate::app_state` |
| retries.rs | 506 | 1 | 5 | 53 | messages-recv.ts | S | |
| groups.rs | 381 | 26 | 30 | 24 | groups.ts | S+c | Request nodes built inline, as upstream does |
| incoming_messages.rs | 359 | 0 | 6 | 24 | messages-recv.ts | S | Decrypt path: off limits while `durable-inbox` is open |
| communities.rs | 339 | 26 | 26 | 30 | communities.ts | S+c | Like groups.rs |
| media.rs | 330 | 0 | 1 | 28 | messages-send.ts | S | |
| newsletters.rs | 322 | 0 | 0 | 31 | newsletter.ts, mex.ts | S | Core is `crate::newsletters` |
| group_effects.rs | 318 | 0 | 0 | 19 | messages-recv.ts | S | |
| protocol_messages.rs | 275 | 0 | 0 | 13 | Utils/process-message.ts | S | |
| username.rs | 267 | 0 | 0 | 27 | chats.ts | S | Core is `crate::username` |
| incoming_receipts.rs | 259 | 0 | 4 | 15 | messages-recv.ts | S | |
| chats.rs | 235 | 2 | 3 | 27 | chats.ts | S | |
| presence.rs | 230 | 4 | 11 | 6 | chats.ts | c (pub) | `update_node`, `decode`, `subscription_node` are pure |
| business.rs | 188 | 0 | 0 | 19 | business.ts | S | |
| dispatch.rs | 187 | 0 | 4 | 8 | socket.ts / messages-recv.ts | c (pub) | `kind`, `ignore_target`, `is_ignored`, `admission` are pure |
| startup.rs | 178 | 3 | 21 | 13 | socket.ts / chats.ts | c (pub) | `props_query`, `extract_props`, blocklist helpers are pure |
| initial_sync.rs | 154 | 0 | 0 | 5 | chats.ts | c (pub) | A clock-driven state machine with no I/O |
| proxy.rs | 151 | 0 | 0 | 14 | — | S | Rust-only transport |
| receipts.rs | 137 | 0 | 0 | 19 | messages-send.ts | S | |
| acks.rs | 116 | 0 | 10 | 7 | messages-recv.ts | S | |
| event_responses.rs | 102 | 0 | 0 | 4 | — | S | |
| calls.rs | 92 | 0 | 1 | 9 | messages-recv.ts | S | |
| supervisor.rs | 76 | 0 | 0 | 7 | — | S | Rust-only |

## The other direction: core modules that do I/O

These modules sit outside `socket/` but use tokio or the store, measured by `.await`/`tokio::`/`spawn_blocking` and store calls:
- `history.rs`, `app_state/{codec,sync,network,page}.rs`, `devices.rs`, `media/{http,prepare,process}.rs`, `link_preview/fetch.rs`, `offline.rs`, `version.rs`, `calls.rs`.
- Store access only: `signal/*`, `privacy.rs`, `relay/transaction.rs`, `messages.rs`, `auth/*`.

Most of these mirror upstream `Utils/` files that also do I/O (download, fetch, store). Making them pure would mean splitting each one into a decision part and an I/O part. That's a large change for little gain, so it's out of scope for this round.

## Errors

- `socket::Error` has 42 variants. 28 `pub enum Error` types exist in the crate. None is `#[non_exhaustive]`.
- `socket::Error::status_code()` already maps most of them to upstream's numbers.
- No `DisconnectReason` exists here, though upstream exports one (`Types/index.ts`). Callers compare raw numbers; chalet-chat's `sync.rs` matches 401, 405 and 440.
- chalet-chat still matches one error by text: `media.rs` checks `error.to_string().contains("reupload failed by device")`. A typed match is already possible (`Error::Media(media::Error::RetryResult { .. })`), but it is not obvious.

## Queues

All seven unbounded channels are created in `Socket::connect` (`mod.rs`):

| Channel | Sender | Receiver | Receiver awaits the actor? |
|---|---|---|---|
| cancel | socket handles | actor | — |
| receipts | actor read loop | receipt worker | yes (queries, sends) |
| messages | actor read loop | message worker | yes (session queries, retry receipts) |
| notifications | actor read loop | notification worker | yes (group metadata, app-state sync) |
| calls | actor read loop | call worker | yes (sends) |
| offline | actor read loop | offline queue | yes |
| own messages | relay | own-message worker | yes |

Every stanza queue is fed by the actor's read loop, and every worker on the other end waits for IQ answers that only that same read loop delivers. A bounded `send().await` would deadlock once a queue is full: the actor waits for the worker, and the worker waits for the actor. Dropping stanzas instead would lose messages. So bounding them is a design decision, not a mechanical change.

Checked in the code: the actor's read loop sends to the receipt, message, call and notification queues and to the offline queue (`actor.rs`, the admission block in `node()`). Each worker reaches the actor through the bounded `commands` channel (64), as `send_node` does. The own-message queue is filled by `send_message`, in the caller's task.

## Supervision

Already done (`supervisor.rs`): the actor, the stanza workers, the offline handlers, the init queries and the event flusher. A panic closes the connection with 500.

Not covered: the one-off side tasks listed in SHORTCOMINGS ("Worker panics"). A panic there loses only that task, silently.

## Round 1 (2026-12-22, branch `restructure`)

Done:
- **Errors.**
  - `connection::disconnect_reason` gives upstream's close-code names, checked against its enum.
  - `socket::Error` is `#[non_exhaustive]`.
  - The re-upload refusal is tested as `media::Error::RetryResult`, so chalet-chat can drop its text match.
- **Side tasks.** The 15 fire-and-forget tasks run under `supervisor::detach`: a panic is logged and counted (`baileys_task_panics_total`), and the connection stays open.
- **Queues.** Still unbounded, for the reason above. Five queues export `baileys_socket_queue_depth`, counted where items are added and taken (`socket/queue.rs`), and warn at 1000 items.
- **Moves.**
  - `groups::request` and `communities::request` build every group and community IQ and read their replies.
  - `socket/groups.rs` and `socket/communities.rs` now hold only I/O.

Left for later rounds:
- **`actor.rs`:** `node()` and `response()`, the stanza and reply routing.
- **`notifications.rs`:** inline notification parsing.
- **Decrypt path:** `incoming_messages.rs` and the decrypt code wait for the durable inbox (`durable-inbox`).
- **Real queue bounding.** It needs a design where workers don't wait on the actor that feeds them, or a policy for full queues. That is a decision for the user.
- **Reconnect policy:** upstream's opt-in reconnect policy and lifecycle (7.1.0 triage row 4.10) is a feature, not a restructuring.
- **Already-pure helpers:** the ones in `presence.rs`, `dispatch.rs`, `startup.rs` and `initial_sync.rs` stay where they are. Moving them would only add re-exports, since chalet-chat uses `socket::presence::Presence`.

## Round 2 (2026-12-22, branch `restructure-notifications`)

- `socket/notifications.rs` held less inline parsing than its counts suggested. Most of it already lives in `crate::notifications::process`.
- **Moved to `signal::wire`:** the pre-key upload IQ (from `actor.rs`), and the digest, pre-key count and signed pre-key rotation IQs.
  - Upstream keeps these in `Utils/signal.ts` and `socket.ts`.
  - They are pinned by a new fixture generated from upstream's own code: `prekey_nodes.json`, the same from 7.0.2 to 7.2.4.
- **Moved to `crate::notifications`:**
  - the chats.upsert entry for a created group (`GroupUpsert::chat`);
  - the stored disappearing mode (`disappearing_mode`);
  - the server_sync collection list (`server_sync_collections`, newly tested).
- **Left:**
  - the privacy-token sender lookup (a few lines);
  - the own-device log line;
  - routing in `actor.rs`.
