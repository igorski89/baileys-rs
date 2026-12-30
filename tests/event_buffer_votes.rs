//! Upstream master #3275 (`event-buffer.test.ts`, "buffered poll updates and
//! event responses"): buffered votes and event responses are merged per voter
//! by sender time.
use baileys_rs::event_buffer::*;
use serde_json::{Value, json};
use std::time::Duration;

const GROUP: &str = "120363000000000001@g.us";
const ALICE: &str = "100000000000001@lid";
const BOB: &str = "100000000000002@lid";

fn run(steps: Vec<(&str, Value)>) -> Vec<Batch> {
    let mut buffer = Buffer::new();
    buffer.buffer(Duration::ZERO);
    for (event, payload) in steps {
        assert!(buffer.emit(event, payload).unwrap().is_empty());
    }
    buffer.flush().1
}
fn vote(who: &str, id: &str, option: u8, ms: i64) -> Value {
    let options: Vec<Value> = if option == 0 {
        vec![]
    } else {
        vec![json!(vec![option; 32])]
    };
    json!({"pollUpdateMessageKey": {"remoteJid": GROUP, "participant": who, "id": id}, "vote": {"selectedOptions": options}, "senderTimestampMs": ms})
}
fn poll_update(vote: Value) -> (&'static str, Value) {
    (
        "messages.update",
        json!([{"key": {"remoteJid": GROUP, "fromMe": true, "id": "POLL-1"}, "update": {"pollUpdates": [vote]}}]),
    )
}

#[test]
fn buffered_votes_keep_the_newest_per_voter() {
    let alice_new = vote(ALICE, "V2", 2, 2_000);
    let alice_old = vote(ALICE, "V1", 1, 1_000);
    let bob = vote(BOB, "V3", 3, 1_500);
    let batches = run(vec![
        poll_update(alice_new.clone()),
        poll_update(alice_old),
        poll_update(bob.clone()),
    ]);
    let updates = &batches[0].events["messages.update"];
    assert_eq!(updates.as_array().unwrap().len(), 1);
    assert_eq!(updates[0]["update"]["pollUpdates"], json!([alice_new, bob]));
}

#[test]
fn a_vote_taken_back_while_its_poll_is_not_buffered_is_kept() {
    let batches = run(vec![
        poll_update(vote(ALICE, "V1", 1, 1_000)),
        poll_update(vote(ALICE, "V2", 0, 2_000)),
    ]);
    assert_eq!(
        batches[0].events["messages.update"][0]["update"]["pollUpdates"],
        json!([vote(ALICE, "V2", 0, 2_000)])
    );
}

#[test]
fn event_responses_absorbed_into_a_held_event_keep_the_newest_per_voter() {
    let key = json!({"remoteJid": GROUP, "fromMe": true, "id": "EVT-1"});
    let rsvp = |who: &str, id: &str, kind: i64, ms: i64| json!({"eventResponseMessageKey": {"remoteJid": GROUP, "participant": who, "id": id}, "senderTimestampMs": ms, "response": {"response": kind, "timestampMs": ms}});
    let alice_new = rsvp(ALICE, "R2", 2, 2_000);
    // The time of a received response is protobufjs's Long.
    let alice_old = json!({"eventResponseMessageKey": {"remoteJid": GROUP, "participant": ALICE, "id": "R1"}, "senderTimestampMs": {"low": 1_000, "high": 0, "unsigned": false}, "response": {"response": 1}});
    let bob = rsvp(BOB, "R3", 1, 1_500);
    let update = |r: &Value| {
        (
            "messages.update",
            json!([{"key": key, "update": {"eventResponses": [r]}}]),
        )
    };
    let batches = run(vec![
        (
            "messages.upsert",
            json!({"messages": [{"key": key, "message": {"eventMessage": {"name": "Lunch"}}}], "type": "notify"}),
        ),
        update(&alice_new),
        update(&alice_old),
        update(&bob),
    ]);
    let upsert = &batches[0].events["messages.upsert"];
    assert_eq!(
        upsert["messages"][0]["eventResponses"],
        json!([alice_new, bob])
    );
}

/// The votes that reached a held placeholder go on the recovered copy per voter.
#[test]
fn votes_absorbed_by_a_placeholder_go_on_its_recovered_copy() {
    let key = json!({"remoteJid": GROUP, "fromMe": true, "id": "POLL-1"});
    let mut buffer = Buffer::new();
    buffer.buffer(Duration::ZERO);
    buffer
        .emit(
            "messages.upsert",
            json!({"messages": [{"key": key, "messageStubType": 2}], "type": "notify"}),
        )
        .unwrap();
    for v in [vote(ALICE, "V2", 2, 2_000), vote(ALICE, "V1", 1, 1_000)] {
        let (event, payload) = poll_update(v);
        buffer.emit(event, payload).unwrap();
    }
    let out = buffer
        .emit(
            "messages.upsert",
            json!({"messages": [{"key": key, "message": {"pollCreationMessage": {"name": "Q"}}}], "type": "notify", "requestId": "R"}),
        )
        .unwrap();
    assert_eq!(
        out[0].events["messages.upsert"]["messages"][0]["pollUpdates"],
        json!([vote(ALICE, "V2", 2, 2_000)])
    );
}

/// Votes on a held poll go on it per voter, also when an older one comes last,
/// and a newer response whose time is protobufjs's Long replaces an older one.
#[test]
fn votes_and_long_timed_responses_on_held_messages() {
    let key = json!({"remoteJid": GROUP, "fromMe": true, "id": "POLL-1"});
    let batches = run(vec![
        (
            "messages.upsert",
            json!({"messages": [{"key": key, "message": {"pollCreationMessage": {"name": "Q"}}}], "type": "notify"}),
        ),
        poll_update(vote(ALICE, "V2", 2, 2_000)),
        poll_update(vote(ALICE, "V1", 1, 1_000)),
    ]);
    assert_eq!(
        batches[0].events["messages.upsert"]["messages"][0]["pollUpdates"],
        json!([vote(ALICE, "V2", 2, 2_000)])
    );

    let key = json!({"remoteJid": GROUP, "fromMe": true, "id": "EVT-1"});
    let old = json!({"eventResponseMessageKey": {"remoteJid": GROUP, "participant": ALICE, "id": "R1"}, "senderTimestampMs": 1_000, "response": {"response": 1}});
    let new = json!({"eventResponseMessageKey": {"remoteJid": GROUP, "participant": ALICE, "id": "R2"}, "senderTimestampMs": {"low": 2_000, "high": 0, "unsigned": false}, "response": {"response": 2}});
    let update = |r: &Value| {
        (
            "messages.update",
            json!([{"key": key, "update": {"eventResponses": [r]}}]),
        )
    };
    let batches = run(vec![
        (
            "messages.upsert",
            json!({"messages": [{"key": key, "message": {"eventMessage": {"name": "Lunch"}}}], "type": "notify"}),
        ),
        update(&old),
        update(&new),
    ]);
    assert_eq!(
        batches[0].events["messages.upsert"]["messages"][0]["eventResponses"],
        json!([new])
    );
}

/// A recovered copy that already carries votes keeps the other voters' votes
/// when the ones that reached its placeholder are put on it.
#[test]
fn a_recovered_copy_keeps_its_own_votes_of_other_voters() {
    let key = json!({"remoteJid": GROUP, "fromMe": true, "id": "POLL-1"});
    let mut buffer = Buffer::new();
    buffer.buffer(Duration::ZERO);
    buffer
        .emit(
            "messages.upsert",
            json!({"messages": [{"key": key, "messageStubType": 2}], "type": "notify"}),
        )
        .unwrap();
    let (event, payload) = poll_update(vote(ALICE, "V2", 2, 2_000));
    buffer.emit(event, payload).unwrap();
    let out = buffer
        .emit(
            "messages.upsert",
            json!({"messages": [{"key": key, "message": {"pollCreationMessage": {"name": "Q"}}, "pollUpdates": [vote(BOB, "V3", 3, 1_500)]}], "type": "notify", "requestId": "R"}),
        )
        .unwrap();
    assert_eq!(
        out[0].events["messages.upsert"]["messages"][0]["pollUpdates"],
        json!([vote(BOB, "V3", 3, 1_500), vote(ALICE, "V2", 2, 2_000)])
    );
}

/// A real sender time as `long_words` writes it (a negative `low`, a non-zero
/// `high`) compares as its number.
#[test]
fn a_long_time_like_the_socket_writes_compares_as_its_number() {
    let key = json!({"remoteJid": GROUP, "fromMe": true, "id": "EVT-1"});
    let ms = 1_735_000_000_123i64;
    let long = json!({"low": ms as i32, "high": (ms >> 32) as i32, "unsigned": false});
    assert!(long["low"].as_i64().unwrap() < 0 && long["high"].as_i64().unwrap() > 0);
    let older = json!({"eventResponseMessageKey": {"remoteJid": GROUP, "participant": ALICE, "id": "R1"}, "senderTimestampMs": ms - 1, "response": {"response": 1}});
    let newer = json!({"eventResponseMessageKey": {"remoteJid": GROUP, "participant": ALICE, "id": "R2"}, "senderTimestampMs": long, "response": {"response": 2}});
    let update = |r: &Value| {
        (
            "messages.update",
            json!([{"key": key, "update": {"eventResponses": [r]}}]),
        )
    };
    let upsert = (
        "messages.upsert",
        json!({"messages": [{"key": key, "message": {"eventMessage": {"name": "Lunch"}}}], "type": "notify"}),
    );
    for (first, second, kept) in [(&older, &newer, &newer), (&newer, &older, &newer)] {
        let batches = run(vec![upsert.clone(), update(first), update(second)]);
        assert_eq!(
            batches[0].events["messages.upsert"]["messages"][0]["eventResponses"],
            json!([kept])
        );
    }
}
