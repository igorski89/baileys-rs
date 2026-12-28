//! One page of a collection, against upstream 7.2.2's `applyAppStatePage` with
//! its real core (`scripts/generate-app-state-page-fixtures.mjs`).
use baileys_rs::{
    app_state::{BlobDownloader, CollectionResponse, Error, KeyProvider, Verification, apply_page},
    auth::{LtHashState, ValueMac},
    proto,
};
use prost::Message as _;
use serde_json::{Value, json};

fn hex(value: &Value) -> Vec<u8> {
    let text = value.as_str().unwrap().as_bytes();
    text.chunks(2)
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn text(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn state(value: &Value) -> LtHashState {
    LtHashState {
        version: value["version"].as_u64().unwrap(),
        hash: hex(&value["hash"]),
        index_value_map: value["macs"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), ValueMac { value_mac: hex(v) }))
            .collect(),
        chat_assignments: None,
    }
}
/// Our error for each of upstream's messages.
fn kind(error: &Error) -> &'static str {
    match error {
        Error::MissingKey(_) => "app-state sync key is missing",
        Error::Lookup(_) => "key lookup failed",
        Error::PatchVersion { .. } => "patch version mismatch",
        Error::Mac("content") => "mismatching content MAC",
        Error::Mac("index") => "mismatching index MAC",
        Error::Mac("patch") => "patch MAC mismatch",
        Error::Mac("snapshot") => "LTHash verification failed",
        Error::Input("snapshot MAC") => "snapshot MAC missing",
        Error::Input("record value") => "missing value blob in record",
        Error::Input("record value length") => "value blob too short",
        Error::Input("record index") => "missing index MAC in record",
        Error::Input("record key id" | "patch key id") => "missing key ID in record",
        Error::Input("patch operation") => "unsupported syncd operation",
        Error::Input("patch: an index is repeated") => "duplicate index within a single patch",
        Error::Input("external") => "external patch unavailable",
        other => panic!("unexpected error {other:?}"),
    }
}
#[tokio::test]
async fn pages_match_upstream() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/app_state_pages.json")).unwrap();
    let secrets = fixture["keys"].as_object().unwrap().clone();
    let second = secrets.keys().nth(1).unwrap().clone();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 192);
    let mut skipped = 0;
    for case in cases {
        let label = format!("{} (validate: {})", case["name"], case["validate"]);
        let validate = case["validate"].as_bool().unwrap();
        let mode = case["keys"].as_str().unwrap().to_owned();
        let (secrets, second) = (secrets.clone(), second.clone());
        let provider = KeyProvider::new(move |id| {
            let found = match mode.as_str() {
                "error" => Err(Error::Lookup("key lookup failed".into())),
                "missing" => Ok(None),
                "second missing" if id == second => Ok(None),
                "empty" => Ok(Some(vec![])),
                _ => Ok(secrets.get(&id).map(hex)),
            };
            async move {
                Ok(found?.map(|secret| proto::message::AppStateSyncKeyData {
                    key_data: Some(secret),
                    ..Default::default()
                }))
            }
        });
        let external = case["external"].as_str().map(|_| hex(&case["external"]));
        let downloader = BlobDownloader::new(move |_| {
            let external = external.clone();
            async move { external.ok_or(Error::Input("external")) }
        });
        let page = CollectionResponse {
            snapshot: case["snapshot"]
                .as_str()
                .map(|_| proto::SyncdSnapshot::decode(hex(&case["snapshot"]).as_slice()).unwrap()),
            patches: case["patches"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| proto::SyncdPatch::decode(hex(p).as_slice()).unwrap())
                .collect(),
            has_more_patches: false,
        };
        let result = apply_page(
            fixture["collection"].as_str().unwrap(),
            page,
            &state(&case["initial"]),
            &provider,
            &downloader,
            Verification {
                snapshot: validate,
                patch: validate,
            },
            case["minimum"].as_u64().unwrap(),
        )
        .await;
        let message = case["error"]["message"].as_str();
        // Ours on purpose: a record that cannot be read does not fail the page.
        if matches!(
            message,
            Some("decryption failed" | "failed to decode protobuf")
        ) {
            let page = result.unwrap_or_else(|error| panic!("{label}: {error}"));
            assert!(page.state.version > state(&case["initial"]).version);
            skipped += 1;
            continue;
        }
        match (result, message) {
            (Ok(page), None) => {
                let expected = &case["expected"];
                let macs: serde_json::Map<_, _> = page
                    .state
                    .index_value_map
                    .iter()
                    .map(|(index, mac)| (index.clone(), json!(text(&mac.value_mac))))
                    .collect();
                let state = json!({
                    "version": page.state.version,
                    "hash": text(&page.state.hash),
                    "macs": macs,
                });
                assert_eq!(state, expected["state"], "{label}");
                let actual: serde_json::Map<_, _> = page
                    .mutations
                    .iter()
                    .map(|(key, m)| {
                        let value = m.sync_action.value.as_ref();
                        let value = value.map(|v| text(&v.encode_to_vec()));
                        (key.clone(), json!({"index": m.index, "value": value}))
                    })
                    .collect();
                assert_eq!(Value::Object(actual), expected["mutations"], "{label}");
            }
            (Err(error), Some(message)) => {
                assert!(
                    message.starts_with(kind(&error)),
                    "{label}: {error} instead of {message}"
                );
                assert_eq!(
                    json!(error.is_missing_key()),
                    case["error"]["missingKey"],
                    "{label}"
                );
            }
            (Ok(_), Some(message)) => panic!("{label}: accepted, upstream says {message}"),
            (Err(error), None) => panic!("{label}: {error}, upstream accepts it"),
        }
    }
    assert_eq!(skipped, 12);
}
