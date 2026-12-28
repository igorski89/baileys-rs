# Upstream 7.2.4 triage

Written 2026-12-20 from the diff `v7.2.3..v7.2.4` (release 2026-12-17, merge `e3e20550`), upstream's release notes (`docs/release-notes/v7-2-4.mdx`) and this repo at `0a9910e`. Reviewed with the advisor. 68 commits, about 7.8k lines, half of them tests and docs. Upstream: 7.2.3 auth state works without relinking; sending `buttonsMessage` is rejected.

Status: the user approved rows 1-3, then 7 (2026-12-20), then the rest (2026-12-21: 4, 5a, 5b, 6, 8 and 9's download, ported on `port-7.2.4-rest`; 9's send is not ported; 10 and 15 stay parked). Rows 1-3 and 7 are ported on `port-7.2.4`; row 7 was checked live on the test container on 2026-12-20 (a5b0e3e, lab numbers: received, revealed, cancelled, own scheduled; see SHORTCOMINGS).

| # | Change (PR / commit) | baileys-rs today | Proposal |
|---|---|---|---|
| 1 | Media re-upload reply without `directPath` → Boom 502, thrown before anything is assigned, so the message is untouched (e2448f7f; verified in v7.2.4 messages-send.ts) | `media/message.rs` stores `direct_path = None` first, then fails with `InvalidUrl` → clears the stored path | **Port** (small bug fix; chalet's new re-upload path uses this) |
| 2 | `fetchBlocklist` emits `blocklist.set` with the full list, also on connection open (#3191) | No such event | **Port** (small; new event for mimi) |
| 3 | `extractMessageContent` returns media from an interactive header (47be9c60) | Buttons/template headers handled, interactive not | **Port** (small; receive side). Audit every caller of `generation::extract` first: some now see header media instead of the interactive message |
| 4 | Usernames learned from messages, group receipts, group notifications, group metadata, blocklist and MEX notifications → `contacts.update {id, username}`, once per change (per-socket LRU of 5000, so re-emitted after reconnects); removal = explicit `username: undefined`; own-account sync updates `creds.me.username` (calls `getUsername`); USync parser reads byte usernames (#3185, eababf90, 52340729) | Only 7.2.3 row 11 (message attrs) | **Port** (medium). Decide how baileys-sqs publishes a removal (`undefined` vanishes in JSON: null?) and warn mimi about bursts after group fetches |
| 5a | `getUsername` (read) | none | With 4 |
| 5b | set/remove/check username, username key (#3183) | none | **Optional later**: changes the account; live test on a lab number only |
| 6 | `resolveUsername`, `fetchUsernames` (#3185) | none | With 4 (queries only) |
| 7 | Receive scheduled messages: keep the encrypted `conditionalRevealMessage`, decrypt when the key arrives, re-emit in `messages.upsert` (`notify`) with the same id and the scheduled time; key before message kept; `scheduledMessageCache` in memory, 30 days; event buffer keeps placeholder updates; `MESSAGE_UNSCHEDULE` handled like a revoke (#3163) | These messages stay unreadable | **Port** (large). Consumers that dedupe by id will drop the reveal: warn both peers. In-memory cache loses waiting messages on restart (persisting = deviation, user's call; must be sealed in encrypted stores). Fixtures need v7.2.4 `event-buffer.ts` in the oracle tree. `MESSAGE_UNSCHEDULE` exists in our WAProto |
| 8 | Send / unschedule scheduled messages (#3165, 2b634a3c) | none | Optional, after 7 |
| 9 | Sticker packs: send (#3180); download a received pack's ZIP | none | Download: port (small-medium). Send: optional. **Download ported** (see SHORTCOMINGS.md, row 9); **send ported 2026-12-28** (track 11, branch `sticker-sending`) as 7.3.1 has it, with 82fc7b46e8; see SHORTCOMINGS.md, "Track 11" |
| 10 | Interactive messages one way (`mixed`); raw `buttonsMessage` content rejected with 400 (#3184) | Button/list sending parked; raw `buttonsMessage` content is probably still accepted | **Parked**. Record the 400 difference in SHORTCOMINGS; user to decide |
| 11 | `getAggregateResponsesInEventMessage` counts responses (#3191) | Helper not ported | N/A |
| 12 | `useSqliteAuthState` on node:sqlite: driver layer only (BEGIN IMMEDIATE/savepoints, same schema, same WAL/NORMAL pragmas) | Own Rust store | N/A (checked) |
| 13 | Label type exports, docs | — | N/A |
| 14 | 409 when a mutation send shares a pending ack (2b634a3c) | No ack tracking yet (arrives with channels) | N/A now; note for the channels work |
| 15 | `interactive-messages.ts`: send helpers only; reply parsing unchanged | — | Parked with 10 |

Order: 1+2+3 (one small branch) → then the user's choice: 7 (unreadable scheduled messages) or 4+5a+6 (usernames, more contact events) → then 9-download, 8, 5b.
`port-app-state` was rebased onto the new master and merged on 2026-12-21 (`b800863`).
