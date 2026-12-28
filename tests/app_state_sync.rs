//! Whole collection syncs, against upstream 7.2.2's own `resyncAppState` and
//! `syncAppStateCollection` on scripted replies
//! (`scripts/generate-app-state-sync-fixtures.mjs`).
use baileys_rs::{
    app_state::*,
    auth::{self, KeyCategory, KeyMutation, KeyStore, KeyValue, LtHashState, ValueMac},
    proto,
};
use indexmap::IndexMap;
use prost::Message as _;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

fn unhex(value: &Value) -> Vec<u8> {
    let text = value.as_str().unwrap().as_bytes();
    text.chunks(2)
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn state(value: &Value) -> LtHashState {
    LtHashState {
        version: value["version"].as_u64().unwrap(),
        hash: unhex(&value["hash"]),
        index_value_map: value["macs"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    ValueMac {
                        value_mac: unhex(v),
                    },
                )
            })
            .collect(),
        chat_assignments: None,
    }
}
fn state_json(state: &LtHashState) -> Value {
    let macs: serde_json::Map<_, _> = state
        .index_value_map
        .iter()
        .map(|(index, mac)| (index.clone(), json!(hex(&mac.value_mac))))
        .collect();
    json!({"version": state.version, "hash": hex(&state.hash), "macs": macs})
}

/// Collection states in memory, every write recorded.
#[derive(Default)]
struct States {
    saved: Mutex<HashMap<String, LtHashState>>,
    writes: Mutex<Vec<(String, u64)>>,
}
impl KeyStore for States {
    fn get(
        &self,
        category: KeyCategory,
        ids: &[String],
    ) -> Result<BTreeMap<String, KeyValue>, auth::Error> {
        assert_eq!(category, KeyCategory::AppStateSyncVersion);
        let saved = self.saved.lock().unwrap();
        Ok(ids
            .iter()
            .filter_map(|id| {
                let state = saved.get(id)?.clone();
                Some((id.clone(), KeyValue::AppStateSyncVersion(state)))
            })
            .collect())
    }
    fn set(&self, mutations: &[KeyMutation]) -> Result<(), auth::Error> {
        for mutation in mutations {
            let Some(KeyValue::AppStateSyncVersion(state)) = &mutation.value else {
                panic!("unexpected write {mutation:?}");
            };
            self.writes
                .lock()
                .unwrap()
                .push((mutation.id.clone(), state.version));
            self.saved
                .lock()
                .unwrap()
                .insert(mutation.id.clone(), state.clone());
        }
        Ok(())
    }
    fn clear(&self) -> Result<(), auth::Error> {
        unreachable!()
    }
}

fn collection(value: &Value) -> CollectionResponse {
    CollectionResponse {
        snapshot: value["snapshot"]
            .as_str()
            .map(|_| proto::SyncdSnapshot::decode(unhex(&value["snapshot"]).as_slice()).unwrap()),
        patches: value["patches"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| proto::SyncdPatch::decode(unhex(p).as_slice()).unwrap())
            .collect(),
        has_more_patches: value["more"].as_bool().unwrap(),
    }
}

struct Run {
    sent: Vec<Value>,
    writes: Vec<(String, u64)>,
    result: SyncResult,
    store: HashMap<String, LtHashState>,
    blocked: Vec<String>,
    unused: usize,
}
async fn run(case: &Value, secrets: &serde_json::Map<String, Value>) -> Run {
    let states = Arc::new(States::default());
    for (name, saved) in case["states"].as_object().unwrap() {
        states
            .saved
            .lock()
            .unwrap()
            .insert(name.clone(), state(saved));
    }
    let known: Vec<String> = serde_json::from_value(case["keys"].clone()).unwrap();
    let secrets = secrets.clone();
    let keys = KeyProvider::new(move |id| {
        let found = known
            .contains(&id)
            .then(|| proto::message::AppStateSyncKeyData {
                key_data: Some(unhex(&secrets[&id])),
                ..Default::default()
            });
        async move { Ok(found) }
    });
    let external: HashMap<String, Vec<u8>> = case["external"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(path, value)| (path.clone(), unhex(value)))
        .collect();
    let downloader = BlobDownloader::new(move |reference| {
        let found = reference
            .direct_path
            .and_then(|path| external.get(&path).cloned());
        async move { found.ok_or(Error::Input("external")) }
    });
    let replies = Arc::new(Mutex::new(case["replies"].as_array().unwrap().clone()));
    let sent = Arc::new(Mutex::new(Vec::new()));
    let closed = Arc::new(AtomicBool::new(false));
    let transport = {
        let (replies, sent, closed) = (replies.clone(), sent.clone(), closed.clone());
        CollectionTransport::new(move |requests| {
            assert_eq!(requests.len(), 1, "one collection per IQ");
            let iq = collection_query(&requests);
            let attrs = &iq
                .child("sync")
                .unwrap()
                .children("collection")
                .next()
                .unwrap()
                .attrs;
            sent.lock().unwrap().push(json!({
                "name": attrs["name"],
                "version": attrs["version"],
                "returnSnapshot": attrs["return_snapshot"],
            }));
            let reply = {
                let mut replies = replies.lock().unwrap();
                (!replies.is_empty()).then(|| replies.remove(0))
            };
            if reply.as_ref().is_some_and(|r| r["close"] == true) {
                closed.store(true, Ordering::SeqCst);
            }
            async move {
                let reply = reply.ok_or(Error::Input("no scripted reply"))?;
                // What the socket's `app_state_query` does with these.
                if reply["throw"] == true || reply["type"] == "error" {
                    return Err(Error::Transport {
                        message: "query failed".into(),
                        status_code: Some(500),
                    });
                }
                Ok(reply["collections"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(name, c)| (name.clone(), collection(c)))
                    .collect::<IndexMap<_, _>>())
            }
        })
    };
    let blocked: Vec<String> = serde_json::from_value(case["blocked"].clone()).unwrap();
    let sync = Synchronizer::new(states.clone(), keys, downloader, transport);
    let names: Vec<String> = serde_json::from_value(case["names"].clone()).unwrap();
    let validate = case["validate"].as_bool().unwrap();
    let options = SyncOptions {
        verify_snapshot: validate,
        verify_patch: validate,
    };
    let active = {
        let closed = closed.clone();
        move || !closed.load(Ordering::SeqCst)
    };
    sync.block_collections(&blocked).await;
    let result = sync.resync(&names, &options, &active).await.unwrap();
    let unused = replies.lock().unwrap().len();
    let blocked = sync.blocked_collections().await;
    Run {
        sent: sent.lock().unwrap().clone(),
        writes: states.writes.lock().unwrap().clone(),
        store: states.saved.lock().unwrap().clone(),
        blocked,
        result,
        unused,
    }
}

#[tokio::test]
async fn syncs_match_upstream() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/app_state_sync.json")).unwrap();
    let secrets = fixture["keys"].as_object().unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 72);
    for case in cases {
        let label = format!("{} (validate: {})", case["name"], case["validate"]);
        let expected = &case["expected"];
        let run = run(case, secrets).await;
        assert_eq!(
            Value::Array(run.sent),
            expected["sent"],
            "{label}: requests"
        );
        assert_eq!(json!(run.writes), expected["writes"], "{label}: writes");
        let store: serde_json::Map<_, _> = run
            .store
            .iter()
            .map(|(name, state)| (name.clone(), state_json(state)))
            .collect();
        assert_eq!(Value::Object(store), expected["store"], "{label}: store");
        // Upstream's result per collection it ran: its final version, or none.
        let results: Vec<Value> = run
            .result
            .outcomes
            .keys()
            .map(|name| json!([name, run.result.states.get(name).map(|s| s.version)]))
            .collect();
        assert_eq!(
            Value::Array(results),
            expected["results"],
            "{label}: results"
        );
        let mutations: Vec<Value> = run
            .result
            .mutations
            .values()
            .map(|m| {
                let value = m.sync_action.value.as_ref();
                json!({"index": m.index, "value": value.map(|v| hex(&v.encode_to_vec()))})
            })
            .collect();
        assert_eq!(
            Value::Array(mutations),
            expected["mutations"],
            "{label}: mutations"
        );
        assert_eq!(json!(run.blocked), expected["blocked"], "{label}: blocked");
        assert_eq!(
            json!(run.unused),
            expected["unused"],
            "{label}: replies left"
        );
    }
}
