# Durable inbox: design for step 2 (2026-12-22; always on since 2026-12-23)

The code is authoritative where this note differs. Changes made while building:
- Newsletter messages are published, so they keep their row like any other.
- `Event` stays exhaustive. chalet-chat's matches end in a wildcard (checked by grep), and the crate's own tests name every variant.
- A successful replay resets `attempts`.
- `peer` stanzas are not kept.
- Raw payloads are kept for `Event::RawMessage`.
- Rows were rekeyed before the event went out; since 2026-12-23 rows are deleted by `seq`, so there is no rekey.
- A replay skips rows delivered or confirmed after it read them.

This is the design behind STRATEGY.md §4.1. Step 1, decrypting a stanza's parts in one transaction, is `0a61d3c`.

## The rule

If the process dies after a message's keys are used but before the caller has the message stored safely, the message must come back later. A message the caller has confirmed must never come back.

## Storage

- A new table in the existing `SqliteAuthStore` database. It is created with `CREATE TABLE IF NOT EXISTS`, and `user_version` stays at 1.
- It is in memory or on disk exactly as the store is (user's decision, 2026-12-22).

```sql
CREATE TABLE IF NOT EXISTS inbox (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  key_id TEXT NOT NULL,          -- message key id; HMAC'd like signal key ids when the store is encrypted
  stored_at INTEGER NOT NULL,    -- unix seconds
  attempts INTEGER NOT NULL DEFAULT 0,  -- replays started; committed before each replay
  data BLOB NOT NULL             -- sealed like signal_keys.data when the store is encrypted
)
```

- `key_id` is `remoteJid|participant|id|fromMe`, built from the key the caller is finally given. That is after `clean` and a scheduled reveal, so the row's key is rewritten if delivery changes it.
- A test runs the incoming fixtures live, confirms only the keys of the emitted upserts, and asserts the table is empty.
- `key_id` is not unique: rows are deleted by `seq`, and confirmations by `key_id`.

### What a row holds

Each row holds the inputs of delivery, not its output:
- The stanza node with each `enc` and `plaintext` child's bytes removed, encoded with our binary codec. Delivery reads the node's attributes and children, such as `offline`, `meta` and `unavailable`.
- The finished `Envelope`, as it stands when the stanza's last part has decrypted:
  - `message` is protobuf;
  - the rest is JSON, shaped like `EnvelopeMetadata`.
- No plaintext payloads beyond the envelope, and no ciphertext.

A row exists only if the stanza has at least one `enc` or `plaintext` part and **every** part decrypted. A stanza with any failed part leaves no row; it gets a retry receipt or a ciphertext stub, as today.

## Writing: inside the stanza's transaction

- `StanzaDecryptor` gains `keep(&mut self, node, envelope) -> Result<(), Error>`, a no-op by default.
- `SignalStanza::keep` writes the row in the same transaction as the ratchet steps, under its own savepoint, and returns its `seq`.
  - A failed row write must **not** fail the stanza. A failed stanza is nacked with 500, which stops redelivery, so a rollback would lose the message for certain.
  - Instead the savepoint is rolled back, the failure is logged and counted, and the ratchet steps commit without a row, as with the inbox off.
- If the whole transaction is aborted after `keep`, there is no row and the keys are unused. Test it; the mutant writes the row outside the transaction.
- `decrypt_node` calls `keep` last inside the `stanza` closure, only when the inbox is on and every part decrypted.
- The socket holds a concrete `SignalDecryptor` (`Inner::decryptor`), so the switch lives there (`SignalDecryptor::with_inbox`). `decrypt_node`'s signature is unchanged, and a custom `Decryptor` keeps the no-op `keep`.
- `Socket::decrypt_message` (manual decryption) writes no row. It returns the result to its caller, who handles it.
- `decrypt_node` returns the `seq` written (`Decrypted::inbox_seq`) so the socket can delete exactly that row.

## Delivering: one function for live and replay

`incoming_message_work` is split, as a no-behaviour-change commit first:
- **`receive`:** decode, decrypt, plan, then the receipt or ack.
- **`deliver(node, envelope, kind)`:** `preprocess_scheduled`, `clean`, the recent-message cache, then `publish_message`.

- The live path calls `receive` then `deliver`.
- Replay re-runs `incoming::plan` on the stored node and envelope, sending nothing, so a message the live path would drop is dropped on replay too. Then it calls `deliver` when the plan publishes.
- Whether `plan` changes the envelope is to be checked first.

### Which event

- **Live:** `MessagesUpserted`, as today.
- **Replay:** `Event::MessagesReplayed(own::Upsert)`, chalet-chat's ask.
  - Same payload, with the stored offline flag deciding `Append` or `Notify`.
  - The connector publishes it as `messages.upsert`.
  - `Event` is not `#[non_exhaustive]`, so a new variant breaks exhaustive matches. Check chalet-chat's matches first, and mark `Event` `#[non_exhaustive]` in the same release, with a migration note.
  - The other side effects of `publish_message` run again on replay, such as contact names and protocol messages.

## Confirming: receipts (2026-12-23)

The inbox is always on; there is no switch and no `confirm_messages` call.

- **Every kept message's event carries a receipt.** `Upsert::receipt` holds one part per kept row, by `seq`. It is empty for messages that were never kept.
- **Automatic confirmation:** once a receiver has taken the event and the last copy is gone, the rows are deleted.
  - Every broadcast `recv` clones the event, and cloning a receipt marks it taken. An event no receiver took keeps its rows: it lagged out of the channel, nobody was subscribed, or it was left in the buffer. Since 2026-12-29 (early 7.4.0 E1) its rows also leave the in-memory delivered set (below) the moment the event is dropped untaken, so they come back on the next connect in this process, not only after a restart. That happens in the receipt's drop, so it doesn't depend on the task that ends with the connection. A plain app that handles each event and drops it confirms without calling anything.
  - tokio's broadcast channel keeps an event in its slot until every receiver that existed when it was sent has read it.
  - So a receiver that is alive but doesn't read delays the confirmation. It lasts until the receiver reads the event, is dropped, or falls `Config::event_capacity` events behind and the slot is overwritten.
  - In the overwritten case the event counts as lost for that receiver. The confirmation goes ahead only if another receiver took it, since the mark doesn't say which receiver. On an idle socket, a receiver that never reads holds it until it is dropped. The age cap still applies.
- **A later confirmation point:** `upsert.receipt.hold()` returns an owned `Held` (Send, 'static).
  - `held.confirm()` releases it.
  - Dropping a `Held` unconfirmed **vetoes** the confirmation. The rows stay and come back after the next restart.
  - Rows are deleted only when the last copy and the last `Held` are gone, with no veto.
  - The connector holds each `messages.upsert` until SQS accepts the send. chalet-chat holds until its archive flush.
- **Deletion is asynchronous:** the last drop sends the `seq`s to a task that deletes them. A process that exits right after may replay them once more, which is the at-least-once trade.
- **The event buffer** turns events into JSON and merges them, so receipts can't travel inside it.
  - While buffering, the emitter takes an upsert's receipt and files each part under its message's key (`remoteJid|participant|id|fromMe`).
  - When a `messages.upsert` leaves the buffer, the parts for its messages' keys are attached.
  - Parts left over once the buffer stops buffering, because their message was merged away or a batch failed to decode, are dropped untaken, so their rows stay and come back on the next connect (a merged-away message can then arrive twice; at-least-once allows it).
- **Messages that are never published delete their own row, by its `seq`**, never by key, at the end of `incoming_message_work`:
  - `Plan::Drop` (also the fan-out stub);
  - `Plan::Newsletter`.
- **A redelivered stanza** fails on its used key and is dropped. It wrote no row, so it deletes none. Deleting by key here would remove the original's row.
- **An error in `deliver`** leaves the row, which is replayed on the next connect.
- **Poison rows:** a replay commits `attempts + 1` before it starts. After 3 attempts the row is dropped, with an error log and a count. This also ends a loop where a replay panics, closes with 500, reconnects and replays.
- **Logout** (`clear`) deletes every row. `encrypt_store` seals existing rows when a store is encrypted in place.
- **Age cap:** rows older than `Config::durable_inbox_max_age` (default 7 days) are deleted on connect, with a warning and a count.

## Replaying

- **A reconnect is not a crash.** The store handle keeps an in-memory set of the `seq`s it has delivered, shared by every connection that uses it.
- On connect, once the connection opens, only rows outside that set are replayed, oldest first. After a restart the set is empty, so everything unconfirmed comes back.
- Rows the process delivered and a receiver took, but the caller never confirmed (a `Held` dropped unconfirmed), are not re-emitted while the process lives. The caller retries those from its own memory; the connector does this for a failed SQS send.
- Rows whose event no receiver took (the receiver was gone, lagged or never read before it was dropped) are taken out of the set when the event is dropped, so the next connect replays them. An event still waiting unread in a live receiver (a `Socket::new` socket across `disconnect` and `open`) stays in the set and is not replayed. A replay that is published counts no failed attempt, so a message left unread over many reconnects is never given up for it. A receiver dropped only after the next connect's replay has run delays the message to the connect after that.
- chalet-chat must reuse one store handle across connects, as the connector does. To be checked.

## Redelivery after a crash

When the process dies after the commit but before the receipt:
1. WhatsApp sends the stanza again.
2. Its keys are already used, so decryption fails with a replay error.
3. It is nacked (487) and dropped, as today.
4. The stored row is untouched, and no second row is written.
5. On reconnect, replay delivers the message.

The sender may see the message as not delivered, because no delivery receipt went out. A receipt instead of the nack would change what we send, so it would need a live check first. Not in this version.

## Callers and duplicates

- **mimi** (asked mimi-app-01, 2026-12-22):
  - Inbound messages are deduplicated (`lib/sqs_baileys_listener.rb:233`).
  - fromMe messages create nothing.
  - Scheduled-message handling is keyed, so it is idempotent.
  - **Poll votes are not deduplicated** (`handle_poll_vote`): every delivery creates an `acceptance.events` row and a `TermsAcceptanceRespondedJob`. That includes votes from contacts, which is the live case.
  - Replays stay off for mimi until that handler has a guard. mimi-app-01 wrote the guard on 2026-12-23; it must be deployed before mimi's prod runs the always-on build.
- **chalet-chat** gets the distinct replay event. Its projections are idempotent.

## Config

- The inbox is always on; `Config::durable_inbox` and the connector's `DURABLE_INBOX` were removed on 2026-12-23. A store kept in memory keeps rows in memory, which saves nothing across a crash.
- `Config::durable_inbox_max_age` stays.
- Delivery is now at-least-once for every caller: after a crash a message can arrive twice, the second time as `Event::MessagesReplayed`.
  - mimi's poll-vote guard must be in prod before mimi's prod gets this build.
  - chalet-chat holds receipts until its archive flush (agreed 2026-12-23).

## Tests

- **Atomic write:** make the row write fail, and the same ciphertext decrypts again. Mutant: write the row outside the transaction.
- **Crash window:** a message held and dropped unconfirmed is not replayed on a reconnect, is replayed after a restart, and is gone once its replay is let go.
- **Receipts:** held until confirmed, from another task; a second receiver that hasn't read delays deletion; a lagged receiver's and a receiver-less message stay kept; one no receiver took comes back on the next connect, also after several untaken reconnects, and one still waiting in a receiver does not; group, offline and hosted-JID messages keep their receipt through the buffer.
- **Paths that never publish:** each leaves no row.
- **Redelivered stanza:** nacked, and the row is unchanged.
- **Encrypted store:** the row's data and key_id are sealed.
- **Live:** SIGKILL the test container mid-traffic with mimi-app-01 and wa-lab-01, then check that every message arrives.

## Redelivered copies (upstream master #3116, 2026-12-29)

A stanza that decrypts gets its own inbox row, even when it is a redelivered copy of a message already received (rows aren't looked up by message id). A copy that the socket drops as a redelivery (same id, chat and author within ten minutes) deletes only its own row; the first copy's row stays until that copy's event is taken, so a first copy that reached no receiver is still replayed.
