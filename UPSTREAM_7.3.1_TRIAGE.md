# Upstream 7.3.1 triage

Written 2026-12-26 from the diff `v7.3.0..v7.3.1` (release 2026-12-25, a security release) and this repo at `3f8f81a` (Round D of 7.3.0 merged). The diff has 9 commits without merges: six fixes, two test fixes and the release commit. Upstream says it needs no code changes and no relink.

Status: the user approved Round E (rows 1, 2, 3, 6 and 7) on 2026-12-26; merged into master on 2026-12-26 and `:latest` moved to image `404f778`, after a live check on the lab accounts (see SHORTCOMINGS.md, 7.3.1).

## Advisories

| # | Advisory | Upstream | Here before Round E | Decision |
|---|---|---|---|---|
| 1 | GHSA-x2pr-g2wh-m7pq (medium): a message could be resent to someone who was not a recipient | 60f09cf7 (+142c192e tests): group, status and reaction resends only to recipients, recorded per sent message; members checked with the server after a restart; status reactions only to the poster; statuses stay cached after a resend | `send_messages_again` (`src/socket/incoming_receipts.rs`) resent to whoever sent the retry receipt. Limited by the in-memory retry cache (the connector sets no `get_message`) | **Ported** (`2132d3f`) |
| 2 | GHSA-9xf3-r85r-v86j and GHSA-mxpf-29q3-gxf6 (medium): no size limit when unpacking downloaded or inline history | dd5f5d16: 256 MiB cap on the inflated history, both paths, 413 | `history::inflate` (`src/history.rs`) has no output cap; used for both paths | **Ported** (`8f19afa`) |
| 3 | GHSA-7jgx-6q7c-cxq7 (low): a crafted video could make `ffmpeg` read another file | a666c51e: `-protocol_whitelist file`, a video `-format_whitelist`, a `file:` input, `-nostdin`, a 60 s timeout | `MediaProcessors` (`src/media/process.rs`) runs ffmpeg with none of these, for video thumbnails and our own audio waveform fallback. Opt-in; the connector doesn't use it | **Ported** (`bb7f16d`) |
| 4 | GHSA-pp2h-42hr-fw78 (medium): logs could contain the history media key and account sync secrets | ee3aa551, 2f1e722d | The history notification log line already prints only metadata (`src/socket/protocol_messages.rs`); sync actions are never logged with their values, and the key share logs only key ids | Nothing to port (rechecked: unhandled sync actions are dropped without a log line, decoded mutations are never logged or emitted, and the connector logs none) |
| 5 | GHSA-jh5r-fcvq-7393 (low): shared group history could mix up a PN and a LID with the same digits | 5c3310b1 | Group history sharing was not ported | **Ported** with group history receiving (track 3, branch `group-history`): `group_history::is_receiver` compares the address kind (pn, lid or server) as well as the user, checked against 7.3.1 in `tests/group_history.rs` |

## Also in Round E

| # | Change | Source | Here | Decision |
|---|---|---|---|---|
| 6 | A revoked message is dropped from the retry cache once the revoke is sent | 7.2.0, c10793fa (came with the message-secret store, which is not ported) | Kept until it expires, so a retry receipt could get it back | **Ported** with row 1 (`2132d3f`) |
| 7 | Repeated number fields written unpacked, as WhatsApp Web reads them (e.g. `scanLengths` of progressive JPEGs, which Web otherwise drops) | upstream master 67f6e8ae (#3441, merged 2026-12-26, not released) | `proto/WAProto.proto` is proto3, so prost packs them. All 15 repeated number and enum fields now carry the same packed option as upstream's schema at 67f6e8ae, and none is ours only | **Ported** (Round E, "write the repeated numbers WhatsApp Web reads unpacked"), ahead of the release |

## Not in 7.3.1, seen on upstream master (2026-12-26)

Speed work (login without waiting for media servers, one key query, cache timers, key locks, app-state memory, history tokens, binary writer, shared-store reads), channel request ids and subscriber counts, SQLite store fixes, a message-before-end fix, CI. Upstream announced 7.4.0 as coming soon; these are triaged with it.
