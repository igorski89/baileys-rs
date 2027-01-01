//! Upstream v7.4.0 (03a5a0a97c, GHSA-fx4p-8mp6-vxg4): base64 in a bytes
//! field is read as protococktail reads it. Expected values come from
//! upstream's own `fromObject`, by `scripts/generate-bytes-fixtures.mjs`.
use baileys_rs::proto;

#[test]
fn bytes_fields_read_base64_like_upstream() {
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("fixtures/proto_bytes.json")).unwrap();
    assert!(cases.len() > 100);
    for case in cases {
        let text = case["text"].as_str().unwrap();
        let read = baileys_rs::proto_json::parse::<proto::message::ImageMessage>(
            &serde_json::json!({ "mediaKey": text }),
        );
        match case.get("bytes") {
            Some(bytes) => {
                let expected: Vec<u8> = serde_json::from_value(bytes.clone()).unwrap();
                assert_eq!(
                    read.unwrap_or_else(|e| panic!("{text:?}: {e:?}")).media_key,
                    Some(expected),
                    "{text:?}"
                );
            }
            None => assert!(read.is_err(), "{text:?} is refused upstream"),
        }
    }
}
