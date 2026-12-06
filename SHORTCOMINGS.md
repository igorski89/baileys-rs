# Shortcomings

Known gaps and deliberate deviations from upstream Baileys, kept here so they can be addressed later. `PORT_STATUS.md` is the chronological log; this file is the current list. Add an entry whenever an increment introduces a deviation, and remove it when it is resolved.

## Not yet ported

- **Live validation** is partial. Through the baileys-sqs connector (2026-10-20), on two real accounts beside the TypeScript connector: pairing, reconnects, history sync, text, media (including a 16 MB video), reactions, edits, deletes, polls, groups, disappearing messages and offline delivery work, and the event JSON matches upstream's apart from the deviations below. A view-once photo from a phone arrived live (2026-10-29) as upstream's empty upsert with `is_view_once`, and with its content (downloadable) in the initial history sync of a device linked an hour later, while it was still unopened (once opened, history carries it without its media keys); the fanout variant, which upstream drops without an event, has not been confirmed in a trace. Not yet exercised live: calls, stickers, group administration, newsletters, business and community features, and anything run for longer than an afternoon.
- **Type-level audit.** `scripts/audit-socket-api.mjs` (150 socket methods) and `scripts/audit-utils-api.mjs` (157 utility exports covered, 38 without a counterpart on purpose, none missing) match by identifier only. Upstream's exported types (`src/Types`) were compared by hand for the socket configuration and the event map only.
- **Message schema behind WhatsApp Web.** `proto/WAProto.proto` is upstream's (last refreshed 2025-11-06 from WhatsApp Web 2.3000.1029496320) plus the additions listed under "Schema additions". Upstream's extractor run against 2.3000.1053070940 (2026-11-04) has about 155 more types, 250 more fields and 190 more enum values, and the library drops those fields on decode. Among them are the `Message` types `pollAddOptionMessage`, `spoilerMessage`, `conditionalRevealMessage`, `eventInviteMessage`, `musicMessage`, `instantImageMessage` and `audioStickerMessage`. None of the new `Message` types occurred in one account's 11,653 history messages (2019 to 2026-10); live delivery has not been measured. The extractor's output cannot replace our file: it has `required` labels in a proto3 file, renames fields that upstream's JSON uses, and lacks `LIDMigrationMappingSyncPayload`, which upstream's code still decodes.

Not gaps, but worth knowing: like upstream, the socket does not reconnect by itself (`examples/live.rs` shows the loop), and EXIF orientation is ignored when making thumbnails (sharp is used without `rotate()` upstream too).

## Deviations from upstream behaviour

### Logging
- Upstream's `logger.warn`/`logger.error` calls are ported with their text and level (audited against `0af2386`), except:
  - "Invalid or empty LID user for PN" and "Invalid entry for pn (pair not resolved)" (lid-mapping.ts): upstream cannot reach them, and in Rust they would fire where upstream fetches instead.
  - Logs of features or code paths not ported, or unreachable upstream: temp-file clean-up (Rust deletes on drop), `printQRInTerminal`, the socket end handler, the WS-not-open keep-alive, the tctoken index load/save, the push-name presence and the commented-out poll-vote logs.
- "transaction failed, rolling back" is logged for every failed `transaction_with_error`; upstream wraps only explicit key-store transactions.
- Offline messages and calls are logged once, by their handler ("error in handling message/call"), not again by the offline wrapper, as upstream.
- Whole stanzas, newsletter `data` and call nodes are not logged where upstream logs them; their tags, ids and types are. The exception is `<stream:error>`, logged whole as upstream does, since it holds no message content.
- A failure to generate pre-keys for an upload is reported to callers waiting on `upload_pre_keys` as `Error::PreKeyUpload`, not as the store error that caused it (upstream rethrows the cause).
- The socket's PN-LID mapping store has no resolver; the socket resolves unknown PNs itself (`resolve_lid_mappings`). The store's own USync fallback, and its "USync fetch yielded no results" warning, only run for a store given a resolver.

### Metrics
- The optional `metrics` feature (off by default) counts socket internals with the `metrics` crate: decrypt failures, retry receipts, pre-key uploads, app-state syncs, history notifications, PN-LID lookups, keep-alive and query timeouts (`baileys_rs::metrics::COUNTERS`). Upstream has no metrics. Without the feature the calls compile to nothing; with it, nothing is kept until the application installs a recorder. `baileys_rs::metrics::describe()` gives the help texts. The baileys-sqs connector turns it on.

### Link previews
- Opt-in through `Config::link_previews.enabled`. Upstream generates previews whenever its optional `link-preview-js` dependency is installed.
- Page parsing is a reimplementation of `link-preview-js` on the `scraper` crate (html5ever), pinned by 126 upstream cases. A new upstream release of that package would need the fixtures regenerated; the generator needs `link-preview-js` installed in `.cache/fixture-tools`.
- Relative image URLs are resolved with WHATWG rules, not Node's legacy `url.resolve`.
- Request headers and proxy settings come from the caller-supplied `Config::media_http` client, not from per-request fetch options.
- No test fetches a real page over TLS.

### Newsletters and MEX
- The reach-out timelock state is its own event (`ReachoutTimelockUpdated`), not part of the connection event.
- Newsletter metadata and untyped MEX results are returned as JSON values.
- `newsletter_update_picture` is tested against a mock server (request shape, 640×640 JPEG); it cannot be replayed byte for byte because the JPEG encoder differs from sharp's.
- Identifiers in MEX notification payloads are taken as strings.
- A plaintext newsletter message whose final string field is truncated is rejected; protobufjs accepts it.

### Business
- Product prices are unsigned integers, not arbitrary JavaScript numbers.
- A catalog add or edit result without a product is a typed error.

### Groups and communities
- V4 invite: the account embedded in the stub message is serialized in the native field order.
- V4 invite: an invite without an expiration is a typed error raised before the request.

### App state and chats
- Typed chat modifications cannot express an empty or unknown modification object, or NaN timestamps.
- A changed push name is sent to the server as `<presence name="…"/>`, as upstream does, only when the name really changes. Upstream compares the stored name with `update.me?.name` on every `creds.update`, so an update without `me` (pre-key uploads, sync counters) sends a bare `<presence/>` once a name is known; that is not copied.

### Keys and sessions
- Privacy tokens are pruned once a day when coming online, as upstream does, but the index of tracked JIDs is written with each token rather than on a debounce timer.
- Signed-prekey rotation and the key-bundle digest check have mock-server tests only (upstream never calls rotation itself).
- Concurrent external credential writers during an active connection are not supported.
- Rotating the signed pre-key discards the previous one, as upstream does; there is no signed-prekey history.

### Relay
- A member label cut inside an astral character drops that character; upstream keeps half of it and sends it as invalid UTF-8, which a Rust string cannot hold.
- The asynchronous patch hook is awaited on the relay blocking worker (`Handle::block_on`); it must not wait on the relay it is patching.

### Poll votes (an addition)
- Upstream can decrypt votes but not send them. `Content::PollVote` builds an encrypted `pollUpdateMessage` (`encrypt_poll_vote`, the inverse of `decrypt_poll_vote`), and its stanza is copied from a phone's vote captured live: `decrypt-fail="hide"` on each `enc`, `<meta polltype="vote" content_type="add_on"/>`, and an empty `metadata` in the message. Without the meta node the server acked the stanza but did not deliver it. `relay_message` adds the meta node to every `pollUpdateMessage`, so a retry resend carries it too. A retry's `enc` node also carries `decrypt-fail` whenever the first send's does, which covers reactions and pins as well. Upstream omits it on retries; this follows the upstream PR WhiskeySockets/Baileys#2870. Both JIDs must be deviceless, on `@lid` or `@s.whatsapp.net`, and on the same one of the two; anything else fails with a 400 error. The caller supplies the poll's secret and both JIDs (deviceless, in the chat's addressing mode: LIDs in a LID chat). Verified live in a 1:1 chat and in a LID-addressed group, voting on someone else's poll and on our own: the other side decrypts each vote, and both phones count it.

### Schema additions
- `proto/WAProto.proto` differs from upstream's, additively, with numbers taken from WhatsApp Web 2.3000.1053070940. Events and upstream JSON carry the new fields when they occur, where upstream drops them. Fixtures come from upstream's codec generated from this file (`~/Work/Baileys-proto`, branch `feat/waproto-history-fields`).
- `Message.pollResultSnapshotMessageV3` is 115, not upstream's 114. WhatsApp Web has nothing at 114. Proposed upstream as WhiskeySockets/Baileys#2887.
- `Message.pollCreationMessageV6` (119) and `PollCreationMessage` fields 9 to 11 (`endTime`, `hideParticipantName`, `allowAddOption`; names as in whatsmeow): polls with an end time or hidden voter names, which decoded as empty messages (WhiskeySockets/Baileys#2915). These fields have no upstream-JSON fixtures yet. As for `pollCreationMessageV5`, `aggregate_votes` and the stanza type of a sent message do not know it. Not seen live yet; voting on such a poll is untested.
- `Conversation` fields 55, 56, 59 and 60 and `WebMessageInfo.hsmTag` (79), seen in real history. `HistorySync` fields 19 to 22, 25 and 26 and the types they use. `HistorySyncConfig` fields 20, 24, 25 and 28. On-demand `supportInlineResponse`, `mode` and `RecentConversationsOnDemandRequest`, with their enum values. Declaring the four `HistorySyncConfig` fields (2026-11-06, a personal account, iOS phone) changed nothing: the same sync types, 11,583 messages against 11,653 without them, the same depth, and none of the new `HistorySync` fields set.
- History sets of sync type 9 (`RECENT_CONVERSATIONS_ON_DEMAND`, `history::RECENT_CONVERSATIONS_ON_DEMAND`) are processed like `ON_DEMAND`. Upstream's list of processable types does not know the type. Not seen live yet.
- `Config::emit_raw_messages` (off by default) emits each decrypted incoming message's protobuf as `Event::RawMessage`, unknown fields included, never buffered and without an upstream JSON form. The bytes hold what events hide (key shares in protocol messages, sender-key distributions), so they need the same protection as the session.

### History sync (additions)
- `socket::Config::full_history()` is the default configuration with a desktop browser (`Browser::windows("Desktop")`, sent as the WIN_HYBRID sub-platform), `sync_full_history` and a history policy that also processes the FULL (type 2) sync, which upstream's default skips. Full history arrives only on a newly linked device's first connection. Not macOS: on 2026-10-28 the server reset the connection right after the handshake, before any QR code, for `Browser::macos("Desktop")` with `sync_full_history` (the DARWIN sub-platform) in 6 of 7 tries with upstream and every try with this port; the registration payloads are byte-identical. Windows Desktop received a QR code every time in both. Reported upstream as WhiskeySockets/Baileys#2880. Desktop identities cannot link by pairing code: on 2026-11-11 (Android 14 primary, WhatsApp 2.26.44.71) the phone refused the code at once ("Couldn't link device") for Windows Desktop (platform 8) with and without `sync_full_history` and for macOS Desktop (7), while Chrome on macOS and on Windows (1) linked first time; the same happened from an iPhone. The `companion_hello` matches upstream's, so `full_history()` needs a QR code. A browser identity with `sync_full_history` does receive a FULL sync: on 2026-11-11 a Chrome on Windows link by pairing code (iOS phone, `full_sync_days_limit` 3650 with `on_demand_ready` and `complete_on_demand_ready`) got INITIAL_BOOTSTRAP, RECENT and FULL (2 chunks) within 16 s, 11,416 messages, as deep as a Windows Desktop link to the same phone (11,300). Earlier, on 2026-10-21, a Chrome link (a Business account, iOS) received INITIAL_BOOTSTRAP, NON_BLOCKING_DATA, PUSH_NAME and RECENT but no FULL. Run live on 2026-10-29 (a personal account, iOS phone): INITIAL_BOOTSTRAP, PUSH_NAME, RECENT and FULL each arrived as one chunk within 7 s of the first connection, FULL with 3,380 messages, back to 2019. FULL is capped: the archive held about the last 12 months, and older chats only their latest message (from the INITIAL_BOOTSTRAP conversation list), although the phone had years more. `PayloadConfig::history_sync_config` (not upstream) replaces the history sync configuration sent at registration, which upstream fixes (`connection::upstream_history_sync_config`, the default). Upstream leaves `full_sync_days_limit`, `full_sync_size_mb_limit`, `on_demand_ready` and `complete_on_demand_ready` unset; declaring `on_demand_ready` and `complete_on_demand_ready` (with a 3650-day limit) did not make an iOS WhatsApp Business phone answer on-demand requests (2026-10-29), and changed the sets it sent (no INITIAL_BOOTSTRAP; empty NON_BLOCKING_DATA and INITIAL_STATUS_V3). With `full_sync_days_limit` 3650 and `full_sync_size_mb_limit` 10240, an iOS phone (regular WhatsApp) sent a FULL sync about three years deep (9,608 messages in 2 chunks; 11,307 in all against 5,079 with upstream's configuration, same phone and day). Dense history began 2023-10/11, 1,095 days before, so the phone seems to clamp the day limit to three years. On 2026-11-06 the phone's linked-device page explained this: it showed "messages synced up to 2023" and offered "3 years of chat history" (ticked by default) or "All chat history". The phone's choice sets the depth; our `full_sync_days_limit` does not. Choosing "All chat history" sent no payload, only a history notification of type 8 (MESSAGE_ACCESS_STATUS) with `messageAccessStatus.completeAccessGranted`, which arrives in `messages.upsert` like any protocol message and is not processed, as upstream. The phone says older messages load on scroll, i.e. through on-demand requests. A second device linked to the same account 100 minutes after the first, with the same configuration, got no history: in 12 minutes only an empty NON_BLOCKING_DATA set, no INITIAL_BOOTSTRAP, RECENT, FULL or PUSH_NAME, while live messages arrived. Whether the phone limits full history per period, per active recent companion, or after "All chat history" is unknown. On-demand requests went unanswered on that account too (iOS, regular WhatsApp, phone unlocked with WhatsApp in front, after complete access was granted): one with the chat's LID and `supportInlineResponse`, and three hours later upstream's exact request (the stored key, phone-number JID, nothing added). Neither got any history notification or error within 120 s. Nor did, minutes later, a `RecentConversationsOnDemandRequest` (10 × 50) or a `FullHistorySyncOnDemandRequest` with a 3650-day configuration, which defines a response code even for a refusal: no PDO response at all. No phone has yet answered a peer data operation from this port (placeholder resends went unanswered too, on 2026-10-22). The stanza matches upstream's, which also wraps the request in a `deviceSentMessage` for the phone, as it has since PDO support was added; whether WhatsApp Web sends it differently is unknown without a capture. Official clients get no more: on 2026-11-11, on an iOS phone (online, on the charger) whose linked devices all held only the last message of a chat with older messages on the phone, WhatsApp Web's "retrieve older messages from your phone" answered "use WhatsApp on your phone to see older messages", and the WhatsApp Mac app's "Load more messages" did nothing, even after "All chat history" was chosen for it. So an iPhone seems to send no history beyond the first transfer to any companion, and the unanswered requests may be the phone's normal behaviour rather than a fault here. Android is untested.
- `Socket::fetch_message_history_set` sends upstream's on-demand request and waits, with a required time limit, for the type-6 `MessagingHistorySet` answering it (`wait_for_history_set` does the waiting alone). Upstream emits the answer and leaves the matching to the caller. `history::Set::answers` matches a set whose `peer_data_request_session_id` is the request's message id, or one with messages from the requested chat. Neither rule has been checked live. The phone has never answered a peer data request in our tests (see the placeholder resends in `~/Work/live-test/FINDINGS.md`). On 2026-10-29 an iOS WhatsApp Business phone, in the foreground, sent a `peer_msg` receipt for upstream's exact on-demand request from a newly linked Windows Desktop companion, but no history in 60 to 90 s. Neither the PN chat JID, nor setting `accountLid`, nor both, nor a count of 50 got an answer either. A non-Business or Android phone has not been tried.
- `Config::emit_history_payloads` (off by default) also emits each processed history notification's inflated `HistorySync` protobuf, unknown fields included, as `Event::HistorySyncPayload`, never buffered and without an upstream JSON form. Payloads fetched by a custom `history_downloader` are kept only if it is made with `Downloader::new_raw`; inline payloads always are. Verified live (2026-10-29). With `support_call_log_history: true` in `PayloadConfig::history_sync_config` (upstream sends false), the NON_BLOCKING_DATA set carried the call log (132 records over three years); upstream does not process `callLogRecords`, so they reach a caller only through these payloads.
- There is no completion signal for the FULL sync. As upstream, `MessagingHistoryStatus` reports INITIAL_BOOTSTRAP complete and RECENT complete (progress 100) or paused (120 s without a chunk).

### View-once (an addition)
- `Config::report_view_once_fanout` (off by default) upserts the `<unavailable type="view_once_unavailable_fanout"/>` placeholder, which upstream acks and drops without an event, the way the `view_once` placeholder is upserted: no content, no stub, `is_view_once`, and the key metadata's `unavailable_type` set to the placeholder type (`unavailableType` on the JSON key). The ack is unchanged and no resend is requested. Not yet run live.

### Media
- AVIF images and JPEG-compressed (YCbCr) TIFF images cannot be decoded for thumbnails or profile pictures; sharp handles both.
- Thumbnails and profile pictures are not byte-identical to sharp's: resampling and JPEG encoding differ. On the audit picture the mean channel difference is about 4 to 7 out of 255 (1 for greyscale).
- Waveforms are produced for AAC, M4A and non-16-bit WAV, where upstream's decoder yields none. Lossy formats may differ by one level per bin.
- A video note (`ptvMessage`) can be reuploaded by the phone (`update_media_message`, and the reupload in `download_media_message_to`); upstream's `assertMediaContent` has no video note, so its reupload fails with "given message is not a media message". Verified live (2026-10-29): a four-month-old video note was reuploaded and matched its SHA-256.
- `DownloadOptions::reupload_on_forbidden` (off by default) makes `download_media_message_to` also request a phone reupload on HTTP 403; upstream does so on 404 and 410 only. Live (2026-10-29), a stored URL with a damaged path got 403 from the CDN, and with the option on, the library's reupload then downloaded it with a matching SHA-256. A genuinely expired URL has not been tried.
- Downloads fail after 300 seconds without data, the default of Node's fetch, unless the caller supplies its own `media_http` client. Uploads are not affected.
- The remote download limit counts received bytes exactly; upstream counts each chunk twice, so its effective limit is lower and depends on chunk sizes.
- Media downloads follow redirects in the library (upstream 7.0.2's rules), so they use a client that does not follow redirects itself: with `HttpClient::with_clients`, that is the `upload_without_redirects` client, whose own timeouts then apply to downloads too. Upstream uses its one dispatcher for both.
- The 7.0.2 media rules (redirects, trusted hosts, the MAC check) are tested against local servers only; no WhatsApp CDN redirect has been seen yet.

### USync and device cache
- Backported from upstream's unreleased `develop` (#2751): a hosted device's domain applies to that device only. On master (`0af2386`) it carries over to every later device of the same user, which is then addressed on the hosted server. The usync and devices fixtures are corrected to the fixed result after generation (`scripts/generate-usync-fixtures.mjs`, `scripts/generate-device-fixtures.mjs`).
- A USync query assembled through its public fields rather than the builder methods lists built-in protocols before custom ones.
- The external device store holds the encoded JID with each device; upstream recomputes it on every read.

### Logout
- On an open connection, `Socket::logout` waits (up to the query timeout) for the server's answer to `remove-companion-device` before closing with 401, and a 401 close caused by the removal counts as success; upstream sends the request and closes at once. Live (2026-10-29) the server answered the removal, but an iPhone still listed the device a minute later, as it did after a logout that did not wait. Whether official companions also notify the phone is unknown; until then the device may also have to be removed on the phone.

### Configuration
- Proxies are given as a URL in `Config::proxy` (HTTP CONNECT or SOCKS5, for the WebSocket) and through the caller's `media_http` client (for media and link previews); upstream takes agent objects. `socks5://` and `socks5h://` both let the proxy resolve the host name. An HTTPS proxy (TLS to the proxy itself) is not supported for the WebSocket, and no test crosses a real proxy.
- The caches a caller can supply are typed (`cache::Cache<u64>` for retry counters, `Cache<Option<Envelope>>` for placeholder resends, `Cache<Vec<u8>>` for prepared media, `devices::Store`, `calls::Cache`) where upstream has one untyped `CacheStore`. Their calls cannot fail, except the call-offer cache's.
- `Config::transaction` (upstream's `transactionOpts`) retries only the commits that end an app-state synchronization or patch upload; every other storage write is one SQLite transaction without retries.
- Cached group metadata is passed per send as a value; upstream takes one lookup callback in the configuration.
- Notifications of a type nothing processes (`status`, `contacts` and others) are acked as soon as they arrive, also while offline ones are still queued; upstream acks every notification after its handler, in queue order. With `process_notifications` off, the caller acks every notification itself, as with `process_app_state_notifications` or `process_media_notifications` off for theirs. Before 2026-12-04 these types were never acked: the server redelivered the same one after each reconnect and ended the stream with `<stream:error><ack class='notification' .../></stream:error>`, about once an hour on chalet's two backup devices.

### Exported helpers
- `aggregate_event_responses` reads the decrypted responses the socket publishes. Upstream reads a runtime `eventResponse` property that its own events never set.
- The message update and aggregation helpers identify authors by the key's participant or chat; the alternate PN/LID key fields upstream prefers are not part of the protobuf key.
- `update_with_receipt` keeps stored device lists when the receipt's lists are empty.
- `media_extension` returns nothing where upstream throws (a message without a MIME type).
- `BinaryNode::dictionary` keeps insertion order and skips children without a name or value; JavaScript lists integer-like keys first.
- `Browser::appropriate` reads the kernel release from `uname -r` (or `ver` on Windows) and leaves it empty when that fails.
- The version lookups take a `reqwest::Client` instead of fetch options, and versions above the 32-bit range are treated as unparsable.
- The built-in WhatsApp Web version (`defaults::WA_VERSION`) is `[2, 3000, 1056491763]`, upstream's since 7.0.0; our reference `0af2386` has `[2, 3000, 1043857760]`.

### Upstream JSON conversions
- `Event::upstream()` writes protobuf values as `JSON.stringify` writes upstream's, following which of them are protobufjs messages there: those use `toJSON` (base64 bytes, enum names, decimal-string longs), and the plain objects holding protobuf values (received envelopes, update and receipt entries, `chats.upsert`) use Buffer bytes, enum numbers and JavaScript-number longs. `EnvelopeMetadata::protobuf` marks the upserted messages upstream builds with `fromObject`. Checked against protobufjs for every schema field and against the TypeScript connector live. Known gaps: a required field holding its zero value is omitted (the native types cannot tell it from an absent one; protobufjs writes it), and a placeholder resend restored onto a cached message has its decoded `Long` timestamp as a string, not `{low, high, unsigned}`.
- A closed connection's `lastDisconnect.error` has upstream's Boom status and message (`ConnectionState::Closed::message`) but `data: null` where upstream keeps the stream-error stanza, and its `date` is the time of conversion. `creds.update` has an empty payload, and raw stanza events produce no entry.
- `content_from_json` takes dates (`event.startDate`, `timestamp`) as millisecond numbers, and accepts media as `{ url }` or a BufferJSON buffer; upstream cannot receive a buffer through `JSON.parse` at all, and streams have no JSON form.

### WAM
- The event tables are generated from one upstream revision (`scripts/generate-wam-constants.mjs`) and must be regenerated when upstream updates them.

## Performance and robustness (deferred by decision: parity first)

- The event buffer converts events to JSON and back while buffering.
- SQLite runs with write-ahead logging and full synchronous writes; `synchronous=NORMAL` would be faster but could lose the last commits (keys, sessions) on a power loss.
- Slow event subscribers lose events when the broadcast channel lags; the capacity is 256 by default.
- Receive and worker queues are unbounded.
- Storage calls hop through `spawn_blocking`.
- Several socket futures are tens of kilobytes (sending, receipts, notifications). The deepest are boxed after a debug-build stack overflow on a 2 MiB test thread, but there is little headroom; `-Zprint-type-sizes` shows the sizes.

## Test coverage gaps

- In the handler fixtures (`notification-handlers.json`) upstream's session refresh, pre-key upload and token issuance are stubs; the replay compares them with the requests the port puts on the wire, and always fails the key-bundle request, so a successful refresh is covered only by the session tests.
- Fixture generators depend on Node's experimental `stripTypeScriptTypes` and on slicing upstream sources by text markers, so they are tied to upstream commit `0af2386292`.
