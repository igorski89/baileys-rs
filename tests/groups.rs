use baileys_rs::{binary, groups};
use serde_json::Value;
#[path = "support/json_numbers.rs"]
mod json_numbers;
fn hex(text: &str) -> Vec<u8> {
    text.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| u8::from_str_radix(std::str::from_utf8(c).unwrap(), 16).unwrap())
        .collect()
}
/// Upstream v7.4.0's own `extractGroupMetadata` (#3395), over the inputs of
/// `groups.json` and the fields #3395 added
/// (`scripts/generate-group-metadata-fixtures-74.mjs`).
#[test]
fn metadata_matches_original_parser_including_errors_and_missing_numbers() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/group_metadata_74.json")).unwrap();
    assert_eq!(fixture["metadata"].as_array().unwrap().len(), 27);
    for case in fixture["metadata"].as_array().unwrap() {
        let node = binary::decode(&hex(case["wire"].as_str().unwrap())).unwrap();
        match groups::extract_metadata(&node) {
            Ok(metadata) => {
                assert!(case["error"].is_null());
                let serialized = serde_json::to_value(&metadata).unwrap();
                assert_eq!(
                    json_numbers::canonical(&serialized),
                    json_numbers::canonical(&case["expected"])
                );
                assert_eq!(
                    serde_json::to_value(
                        serde_json::from_value::<groups::Metadata>(serialized.clone()).unwrap()
                    )
                    .unwrap(),
                    serialized
                );
            }
            Err(error) => {
                assert_eq!(
                    u64::from(error.status_code()),
                    case["error"]["status"].as_u64().unwrap()
                );
                assert_eq!(
                    error.to_string(),
                    case["error"]["message"].as_str().unwrap()
                );
            }
        }
    }
}

fn node(value: &Value) -> binary::BinaryNode {
    let mut built = binary::BinaryNode::new(value["tag"].as_str().unwrap());
    for (key, v) in value["attrs"].as_object().unwrap() {
        built.attrs.insert(key.clone(), v.as_str().unwrap().into());
    }
    if let Some(children) = value.get("content").and_then(Value::as_array) {
        built.content = Some(binary::NodeContent::Children(
            children.iter().map(node).collect(),
        ));
    }
    built
}

/// `extractGroupAdminReports` and `allowAdminReports` (upstream 7.3.0,
/// 9a48f2a4) against 7.3.1's own functions
/// (`scripts/generate-small-batch-fixtures.mjs`): reports without a
/// `message_id` and reporters without a `jid` are skipped, a timestamp is
/// JavaScript's `Number(t) || 0`, and whole numbers are written as integers.
#[test]
fn admin_reports_match_upstream_7_3_1() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/small_batch.json")).unwrap();
    let cases = fixture["reports"].as_array().unwrap();
    assert_eq!(cases.len(), 5);
    for (i, case) in cases.iter().enumerate() {
        let reports = groups::extract_admin_reports(&node(&case["node"]));
        assert_eq!(
            serde_json::to_value(&reports).unwrap(),
            case["reports"],
            "case {i}"
        );
    }
    for (i, case) in fixture["metadata"].as_array().unwrap().iter().enumerate() {
        let metadata = groups::extract_metadata(&node(&case["node"])).unwrap();
        assert_eq!(
            serde_json::json!(metadata.allow_admin_reports),
            case["allowAdminReports"],
            "case {i}"
        );
    }
}
