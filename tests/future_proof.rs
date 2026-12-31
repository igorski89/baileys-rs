//! Upstream master #3309 (003ebd41): future-proof wrappers, content types and
//! view-once checks, against upstream's own functions
//! (scripts/generate-future-proof-fixtures.mjs).
use baileys_rs::{
    messages::{generation, status},
    proto, relay, scheduled,
};
use prost::Message as _;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/future_proof.json")).unwrap()
}
fn unhex(value: &str) -> Vec<u8> {
    (0..value.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&value[i..i + 2], 16).unwrap())
        .collect()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn decode(hex_value: &str) -> proto::Message {
    proto::Message::decode(unhex(hex_value).as_slice()).unwrap()
}
fn opt_str(v: &Value) -> Option<&str> {
    v.as_str()
}

#[test]
fn future_proof_cases_match_upstream() {
    let fixture = fixture();
    let cases = fixture["cases"].as_array().unwrap();
    assert!(cases.len() > 800);
    let mut failures = vec![];
    for case in cases {
        let label = case["label"].as_str().unwrap();
        let message = decode(case["message"].as_str().unwrap());
        let normalized = relay::normalize(Some(&message));
        let got = normalized.map(|m| hex(&m.encode_to_vec()));
        if got.as_deref() != opt_str(&case["normalized"]) {
            failures.push(format!("{label}: normalized {got:?}"));
        }
        let content_type = generation::content_type(Some(&message));
        if content_type != opt_str(&case["contentType"]) {
            failures.push(format!("{label}: contentType {content_type:?}"));
        }
        let inner_type = normalized.and_then(|m| generation::content_type(Some(m)));
        if inner_type != opt_str(&case["normalizedContentType"]) {
            failures.push(format!("{label}: normalizedContentType {inner_type:?}"));
        }
        let view_once = relay::is_view_once_content(Some(&message));
        if Some(view_once) != case["viewOnce"].as_bool() {
            failures.push(format!("{label}: viewOnce {view_once}"));
        }
        let reason = scheduled::unschedulable_reason(Some(&message));
        if reason != opt_str(&case["unschedulable"]) {
            failures.push(format!("{label}: unschedulable {reason:?}"));
        }
        let addon = status::is_group_status_addon(&message);
        if Some(addon) != case["groupStatusAddon"].as_bool() {
            failures.push(format!("{label}: groupStatusAddon {addon}"));
        }
    }
    assert!(
        failures.is_empty(),
        "{} failures:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// The mutable unwrap reaches the same content as the shared one.
#[test]
fn normalize_mut_matches_normalize() {
    let fixture = fixture();
    for case in fixture["cases"].as_array().unwrap() {
        let mut message = decode(case["message"].as_str().unwrap());
        let expected = relay::normalize(Some(&message)).map(|m| m.encode_to_vec());
        let got = relay::normalize_mut(&mut message).map(|m| m.encode_to_vec());
        assert_eq!(got, expected, "{}", case["label"]);
    }
}
