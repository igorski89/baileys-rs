use baileys_rs::{auth::Credentials, binary, retry::request};
// This shared fixture module also includes receipt-only helpers.
#[allow(dead_code)]
#[path = "support/receipt_helpers.rs"]
mod support;
#[test]
fn retry_receipt_keys_and_attributes_match_original_sequences() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/retry_requests.json")).unwrap();
    let credentials: Credentials = serde_json::from_value(fixture["credentials"].clone()).unwrap();
    for case in fixture["cases"].as_array().unwrap() {
        let node = support::node(&case["node"]);
        for step in case["steps"].as_array().unwrap() {
            let Some(wire) = step["wire"].as_str() else {
                continue;
            };
            let expected = binary::decode(&support::hex(wire)).unwrap();
            let count = expected.child("retry").unwrap().attrs["count"]
                .parse()
                .unwrap();
            let prekey = expected.child("keys").map(|k| {
                let id = k.child("key").unwrap().child_buffer("id").unwrap();
                (
                    u32::from_be_bytes([0, id[0], id[1], id[2]]),
                    &credentials.noise_key,
                )
            });
            assert_eq!(
                binary::encode(
                    &request::receipt(&node, &node.attrs["id"], count, &credentials, prekey, None)
                        .unwrap()
                )
                .unwrap(),
                support::hex(wire)
            );
        }
    }
}
/// Since round D (row 16) registration ids reach 16380; every place that sends
/// one writes all four bytes, so an id above 255 is not cut short.
#[test]
fn a_registration_id_above_one_byte_is_sent_whole() {
    use baileys_rs::{
        connection::{PayloadConfig, registration_payload},
        signal::wire::pre_key_upload,
    };
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/retry_requests.json")).unwrap();
    let mut credentials: Credentials =
        serde_json::from_value(fixture["credentials"].clone()).unwrap();
    credentials.registration_id = 16380;
    let whole = 16380u32.to_be_bytes().to_vec();
    let node = support::node(&fixture["cases"][0]["node"]);
    let receipt = request::receipt(&node, &node.attrs["id"], 1, &credentials, None, None).unwrap();
    assert_eq!(receipt.child_buffer("registration"), Some(&whole[..]));
    let payload = registration_payload(&credentials, &PayloadConfig::default()).unwrap();
    assert_eq!(
        payload.device_pairing_data.unwrap().e_regid,
        Some(whole.clone())
    );
    let upload = pre_key_upload(
        u32::from(credentials.registration_id),
        &credentials.signed_identity_key.public,
        [],
        &credentials.signed_pre_key,
    );
    assert_eq!(upload.child_buffer("registration"), Some(&whole[..]));
}
