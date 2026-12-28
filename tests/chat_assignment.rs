//! WhatsApp Business chat assignment against upstream 7.3.1
//! (`scripts/generate-chat-assignment-fixtures.mjs`): the helpers of
//! `Utils/chat-assignment.ts`, the event buffer, processSyncAction's branch,
//! and the scenarios of upstream's own test that need a store or lookup fault
//! or an external snapshot, replayed on the synchronizer. The other scenarios
//! run through a socket in `socket_chat_assignment.rs`.
use baileys_rs::{
    app_state::*,
    auth::{
        self, ChatAssignments, Contact, KeyCategory, KeyMutation, KeyStore, KeyValue, LtHashState,
        SqliteAuthStore, StoredAgent, ValueMac,
    },
    binary::{BinaryNode, NodeContent},
    event_buffer::Buffer,
    proto,
};
use futures_util::future::BoxFuture;
use prost::Message as _;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

fn fixture() -> &'static Value {
    static FIXTURE: std::sync::OnceLock<Value> = std::sync::OnceLock::new();
    FIXTURE.get_or_init(|| {
        serde_json::from_str(include_str!("fixtures/chat_assignment.json")).unwrap()
    })
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn unhex(text: &str) -> Vec<u8> {
    text.as_bytes()
        .chunks(2)
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn me(value: &Value) -> Option<Contact> {
    (!value.is_null()).then(|| serde_json::from_value(value.clone()).unwrap())
}
fn mutation(index: &Value, action: &Value, operation: &Value) -> ChatMutation {
    ChatMutation {
        index: index.clone(),
        operation: operation.as_i64().unwrap() as i32,
        sync_action: proto::SyncActionData {
            value: action
                .as_str()
                .map(|a| proto::SyncActionValue::decode(unhex(a).as_slice()).unwrap()),
            ..Default::default()
        },
    }
}
fn update_json(update: &AssignmentUpdate) -> Value {
    match update {
        AssignmentUpdate::Agent(update) => json!(update),
        AssignmentUpdate::Chat(update) => json!(update),
    }
}
fn directory(value: &Value) -> Option<ChatAssignments> {
    (!value.is_null()).then(|| serde_json::from_value(value.clone()).unwrap())
}

/// The LID store as a fixture describes it: `lids` PN→LID, `pns` LID→PN, and
/// a `fail` of `pn` (LID lookups fail) or `lid` (both fail).
#[derive(Default)]
struct Lookup {
    lids: HashMap<String, String>,
    pns: HashMap<String, String>,
    fail: Mutex<Option<String>>,
    known: AtomicBool,
    me: Option<Contact>,
}
impl Lookup {
    fn from_fixture(value: &Value) -> Self {
        let map = |field: &str| {
            value[field]
                .as_object()
                .map(|m| {
                    m.iter()
                        .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
                        .collect()
                })
                .unwrap_or_default()
        };
        Self {
            lids: map("lids"),
            pns: map("pns"),
            fail: Mutex::new(value["fail"].as_str().map(str::to_owned)),
            known: AtomicBool::new(true),
            me: None,
        }
    }
    fn fail(&self, which: &[&str]) -> bool {
        self.fail
            .lock()
            .unwrap()
            .as_deref()
            .is_some_and(|f| which.contains(&f))
    }
}
impl AssignmentSource for Lookup {
    fn lid_for_pn<'a>(&'a self, pn: &'a str) -> BoxFuture<'a, Result<Option<String>, Error>> {
        Box::pin(async move {
            if self.fail(&["lid"]) {
                return Err(Error::Lookup("store offline".into()));
            }
            Ok(self
                .known
                .load(Ordering::SeqCst)
                .then(|| self.lids.get(pn).cloned())
                .flatten())
        })
    }
    fn pn_for_lid<'a>(&'a self, lid: &'a str) -> BoxFuture<'a, Result<Option<String>, Error>> {
        Box::pin(async move {
            if self.fail(&["lid", "pn"]) {
                return Err(Error::Lookup("store offline".into()));
            }
            Ok(self
                .known
                .load(Ordering::SeqCst)
                .then(|| self.pns.get(lid).cloned())
                .flatten())
        })
    }
    fn me(&self) -> BoxFuture<'_, Result<Option<Contact>, Error>> {
        Box::pin(async move { Ok(self.me.clone()) })
    }
}

#[test]
fn chat_jids_and_agent_ids_are_checked_as_upstream() {
    let units = &fixture()["units"];
    for case in units["chatJid"].as_array().unwrap() {
        let jid = case["jid"].as_str().unwrap();
        assert_eq!(json!(chat_jid(jid)), case["result"], "{jid:?}");
    }
    for case in units["agentIdOf"].as_array().unwrap() {
        let id = case["id"].as_str().unwrap();
        match agent_id_of(id) {
            Ok(id) => assert_eq!(json!(id), case["result"], "{id:?}"),
            Err(error) => {
                assert_eq!(error.to_string(), case["error"].as_str().unwrap());
                assert_eq!(case["status"], 400);
                let socket_error: baileys_rs::socket::Error = error.into();
                assert_eq!(socket_error.status_code(), Some(400));
            }
        }
    }
    assert!(units["agentIdOf"].as_array().unwrap().len() >= 8);
}

#[test]
fn assignment_patches_are_built_as_upstream() {
    let cases = fixture()["units"]["patch"].as_array().unwrap();
    for case in cases {
        let patch = chat_modification_patch(
            ChatModification::ChatAssignment {
                agent_id: case["agentId"].as_str().unwrap().into(),
            },
            case["jid"].as_str().unwrap(),
            fixture()["world"]["now"].as_i64().unwrap(),
        )
        .unwrap();
        assert_eq!(
            json!({"type": patch.name, "index": patch.index, "apiVersion": patch.api_version, "operation": patch.operation, "action": hex(&patch.sync_action.encode_to_vec())}),
            json!({"type": case["type"], "index": case["index"], "apiVersion": case["apiVersion"], "operation": case["operation"], "action": case["action"]}),
            "{case}"
        );
    }
    assert_eq!(cases.len(), 12);
}

/// Upstream's `lastDirectory`: a store that drops the directory gets back the
/// one last saved, but only while the stored version and hash are the ones
/// saved with it.
#[tokio::test]
async fn the_last_directory_is_reused_only_for_the_state_it_was_saved_with() {
    let inner = SqliteAuthStore::in_memory().unwrap();
    let store = Arc::new(ScenarioStore {
        inner: inner.clone(),
        strip: true,
        fail_after: None,
        saves: AtomicUsize::new(0),
    });
    let sync = Synchronizer::new(
        store,
        KeyProvider::from_store(inner.clone()),
        BlobDownloader::new(|_| async { unreachable!() }),
        CollectionTransport::new(|_| async { unreachable!() }),
    );
    let mut state = new_lthash_state();
    state.version = 5;
    state.hash = vec![1; 128];
    state.chat_assignments = Some(ChatAssignments {
        complete: true,
        agents: vec![],
        chats: [("800@lid".to_owned(), "a".to_owned())]
            .into_iter()
            .collect(),
    });
    for name in ["regular", "regular_low"] {
        sync.save_state(name, &state).await.unwrap();
    }
    assert_eq!(
        sync.read_state("regular").await.unwrap().chat_assignments,
        state.chat_assignments
    );
    // Only `regular` keeps one.
    assert_eq!(
        sync.read_state("regular_low")
            .await
            .unwrap()
            .chat_assignments,
        None
    );
    for (version, hash) in [(5, vec![2; 128]), (6, vec![1; 128])] {
        let mut other = state.clone();
        other.version = version;
        other.hash = hash;
        other.chat_assignments = None;
        inner
            .set(&[KeyMutation::put(
                "regular",
                KeyValue::AppStateSyncVersion(other),
            )])
            .unwrap();
        assert_eq!(
            sync.read_state("regular").await.unwrap().chat_assignments,
            None
        );
    }
}

#[test]
fn agents_are_described_as_upstream() {
    let cases = fixture()["units"]["describeAgent"].as_array().unwrap();
    for case in cases {
        let agent: StoredAgent = serde_json::from_value(case["agent"].clone()).unwrap();
        let described = describe_agent(&agent, me(&case["me"]).as_ref());
        assert_eq!(json!(described), case["result"], "{case}");
    }
    assert_eq!(cases.len(), 36);
}

#[test]
fn assignment_actions_parse_as_upstream() {
    let cases = fixture()["units"]["parseAssignment"].as_array().unwrap();
    let mut parsed = 0;
    for case in cases {
        let mutation = mutation(&case["index"], &case["action"], &case["operation"]);
        let result = parse_assignment(&mutation, me(&case["me"]).as_ref());
        parsed += usize::from(result.is_some());
        assert_eq!(
            result.as_ref().map(update_json).unwrap_or(Value::Null),
            case["result"],
            "{case}"
        );
    }
    assert!(parsed > 50 && parsed < cases.len() / 2, "{parsed}");
}

#[tokio::test]
async fn lookups_follow_the_latest_entry_of_either_address() {
    let cases = fixture()["units"]["lookups"].as_array().unwrap();
    for case in cases {
        let lookup = Lookup::from_fixture(&case["mapping"]);
        let chats = case["chats"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| {
                (
                    p[0].as_str().unwrap().to_owned(),
                    p[1].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        for (jid, expected) in case["agent"].as_object().unwrap() {
            match assigned_agent(&chats, jid, &lookup).await {
                Ok(agent) => assert_eq!(json!(agent), *expected, "{case} {jid}"),
                Err(_) => assert!(expected.get("error").is_some(), "{case} {jid}"),
            }
        }
        for (id, expected) in case["chatsOf"].as_object().unwrap() {
            match assigned_chats(&chats, id, &lookup).await {
                Ok(found) => assert_eq!(json!(found), *expected, "{case} {id}"),
                Err(_) => assert!(expected.get("error").is_some(), "{case} {id}"),
            }
        }
    }
    assert_eq!(cases.len(), 63);
}

#[tokio::test]
async fn directories_change_and_report_as_upstream() {
    let cases = fixture()["units"]["apply"].as_array().unwrap();
    let mut updates = 0;
    let mut failures = 0;
    for case in cases {
        let lookup = Lookup::from_fixture(&case["mapping"]);
        let previous = directory(&case["previous"]);
        let mutations: Vec<_> = case["mutations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| mutation(&m["index"], &m["action"], &m["operation"]))
            .collect();
        let result = apply_assignments(
            previous.as_ref(),
            &mutations,
            &lookup,
            me(&case["me"]).as_ref(),
            case["historical"].as_u64().unwrap() as usize,
        )
        .await;
        let expected = &case["result"];
        match result {
            Ok(applied) => {
                updates += applied.updates.len();
                let chats: Vec<_> = applied.chats.iter().map(|(k, v)| json!([k, v])).collect();
                assert_eq!(
                    json!({"agents": applied.agents, "chats": chats, "updates": applied.updates.iter().map(update_json).collect::<Vec<_>>()}),
                    *expected,
                    "{case}"
                );
            }
            Err(_) => {
                failures += 1;
                assert!(expected.get("error").is_some(), "{case}");
            }
        }
    }
    assert!(updates > 300, "{updates}");
    assert_eq!(failures, 0);
}

#[tokio::test]
async fn snapshot_losses_are_reported_as_upstream() {
    let cases = fixture()["units"]["missing"].as_array().unwrap();
    let mut reported = 0;
    for case in cases {
        let lookup = Lookup::from_fixture(&case["mapping"]);
        let updates: Vec<_> = case["updates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|u| match u.get("jid") {
                Some(_) => AssignmentUpdate::Chat(serde_json::from_value(u.clone()).unwrap()),
                None => AssignmentUpdate::Agent(serde_json::from_value(u.clone()).unwrap()),
            })
            .collect();
        let missing = missing_after_snapshot(
            directory(&case["previous"]).as_ref(),
            directory(&case["next"]).as_ref(),
            &updates,
            &lookup,
            me(&case["me"]).as_ref(),
        )
        .await;
        reported += missing.len();
        assert_eq!(
            json!(missing.iter().map(update_json).collect::<Vec<_>>()),
            case["result"],
            "{case}"
        );
    }
    assert!(reported > 100, "{reported}");
}

#[test]
fn standalone_actions_report_assignments_and_agent_removals() {
    let world = &fixture()["world"];
    let me = me(&world["me"]);
    for case in fixture()["units"]["processSyncAction"].as_array().unwrap() {
        let mutation = mutation(&case["index"], &case["action"], &case["operation"]);
        let events = process_action(
            &mutation,
            &mut ActionContext {
                me: me.as_ref(),
                initial_sync: false,
                account_settings: None,
            },
        )
        .unwrap();
        let events: Vec<_> = events
            .iter()
            .map(|event| match event {
                ActionEvent::Assignment(AssignmentUpdate::Agent(u)) => {
                    json!({"event": "agent.update", "data": u})
                }
                ActionEvent::Assignment(AssignmentUpdate::Chat(u)) => {
                    json!({"event": "chat-assignment.update", "data": u})
                }
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(json!(events), case["events"], "{case}");
    }
}

#[test]
fn buffered_assignment_events_follow_the_flush_in_order() {
    for (number, steps) in fixture()["buffer"].as_array().unwrap().iter().enumerate() {
        let mut buffer = Buffer::new();
        for step in steps.as_array().unwrap() {
            let (result, batches) = match step["op"].as_str().unwrap() {
                "buffer" => {
                    buffer.buffer(std::time::Duration::ZERO);
                    (Value::Null, vec![])
                }
                "flush" => {
                    let (flushed, batches) = buffer.flush();
                    (json!(flushed), batches)
                }
                "destroy" => {
                    buffer.destroy();
                    (Value::Null, vec![])
                }
                // Upstream's destroy drops the listeners; nothing to do here.
                "listen" => (Value::Null, vec![]),
                "emit" => (
                    Value::Null,
                    buffer
                        .emit(step["event"].as_str().unwrap(), step["data"].clone())
                        .unwrap(),
                ),
                other => panic!("{other}"),
            };
            assert_eq!(result, step["result"], "case {number} {step}");
            let emitted: Vec<Value> = batches
                .into_iter()
                .map(|batch| Value::Object(batch.events.into_iter().collect()))
                .collect();
            assert_eq!(json!(emitted), step["emitted"], "case {number} {step}");
        }
    }
}

/// The scenario store: app-state writes can be stripped of the directory (a
/// store that keeps only the original three fields) or fail after a count.
struct ScenarioStore {
    inner: SqliteAuthStore,
    strip: bool,
    fail_after: Option<usize>,
    saves: AtomicUsize,
}
impl KeyStore for ScenarioStore {
    fn get(
        &self,
        category: KeyCategory,
        ids: &[String],
    ) -> Result<BTreeMap<String, KeyValue>, auth::Error> {
        self.inner.get(category, ids)
    }
    fn set(&self, mutations: &[KeyMutation]) -> Result<(), auth::Error> {
        assert!(
            mutations
                .iter()
                .all(|m| m.category == KeyCategory::AppStateSyncVersion)
        );
        if self
            .fail_after
            .is_some_and(|after| self.saves.fetch_add(1, Ordering::SeqCst) >= after)
        {
            return Err(auth::Error::Poisoned);
        }
        let mut mutations = mutations.to_vec();
        if self.strip {
            for mutation in &mut mutations {
                if let Some(KeyValue::AppStateSyncVersion(state)) = &mut mutation.value {
                    state.chat_assignments = None;
                }
            }
        }
        self.inner.set(&mutations)
    }
    fn clear(&self) -> Result<(), auth::Error> {
        self.inner.clear()
    }
}
pub fn fixture_state(value: &Value) -> LtHashState {
    LtHashState {
        version: value["version"].as_u64().unwrap(),
        hash: unhex(value["hash"].as_str().unwrap()),
        index_value_map: value["macs"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    ValueMac {
                        value_mac: unhex(v.as_str().unwrap()),
                    },
                )
            })
            .collect(),
        chat_assignments: directory(&value["chatAssignments"]),
    }
}
fn response(request: &Value) -> BinaryNode {
    let page = &request["response"];
    let mut content = vec![];
    if let Some(snapshot) = page["snapshot"].as_str() {
        content.push(BinaryNode::new("snapshot").with_content(NodeContent::Bytes(unhex(snapshot))));
    }
    for patch in page["patches"].as_array().into_iter().flatten() {
        content.push(
            BinaryNode::new("patch")
                .with_content(NodeContent::Bytes(unhex(patch.as_str().unwrap()))),
        );
    }
    BinaryNode::new("iq").with_content(NodeContent::Children(vec![
        BinaryNode::new("sync").with_content(NodeContent::Children(vec![
            BinaryNode::new("collection")
                .attr("name", "regular")
                .attr(
                    "has_more_patches",
                    page["more"].as_bool().unwrap_or(false).to_string(),
                )
                .with_content(NodeContent::Children(content)),
        ])),
    ]))
}
fn result_json(result: Result<Value, Error>) -> Value {
    match result {
        Ok(value) => json!({"ok": value}),
        Err(error) => {
            let status = baileys_rs::socket::Error::from(error);
            json!({"error": status.to_string(), "status": status.status_code()})
        }
    }
}

#[tokio::test]
async fn faults_and_snapshots_below_the_socket_match_upstream() {
    let world = &fixture()["world"];
    let scenarios: Vec<_> = fixture()["scenarios"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|s| s["level"] == "sync")
        .collect();
    assert_eq!(scenarios.len(), 8);
    for scenario in scenarios {
        let name = scenario["name"].as_str().unwrap();
        eprintln!("scenario: {name}");
        let options = &scenario["options"];
        let inner = SqliteAuthStore::in_memory().unwrap();
        let key_id = world["keyId"].as_str().unwrap();
        inner
            .set(&[
                KeyMutation::put(
                    key_id,
                    KeyValue::AppStateSyncKey(proto::message::AppStateSyncKeyData {
                        key_data: Some(unhex(world["keyData"].as_str().unwrap())),
                        ..Default::default()
                    }),
                ),
                KeyMutation::put(
                    "regular",
                    KeyValue::AppStateSyncVersion(if options["legacy"].is_object() {
                        fixture_state(&options["legacy"])
                    } else {
                        new_lthash_state()
                    }),
                ),
            ])
            .unwrap();
        let store = Arc::new(ScenarioStore {
            inner: inner.clone(),
            strip: options["strip"].as_bool().unwrap(),
            fail_after: options["failAfter"].as_u64().map(|n| n as usize),
            saves: AtomicUsize::new(0),
        });
        let lookup = Arc::new(Lookup {
            lids: HashMap::from([(
                world["pn"].as_str().unwrap().to_owned(),
                world["lid"].as_str().unwrap().to_owned(),
            )]),
            pns: HashMap::from([(
                world["lid"].as_str().unwrap().to_owned(),
                world["pnDevice"].as_str().unwrap().to_owned(),
            )]),
            known: AtomicBool::new(options["known"].as_bool().unwrap()),
            me: me(&world["me"]),
            ..Default::default()
        });
        let snapshots: HashMap<String, Vec<u8>> = scenario["snapshots"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(path, plain)| (path.clone(), unhex(plain.as_str().unwrap())))
            .collect();
        let downloader = BlobDownloader::new(move |reference: proto::ExternalBlobReference| {
            let plain = snapshots
                .get(reference.direct_path.as_deref().unwrap())
                .cloned();
            async move { plain.ok_or(Error::Lookup("no snapshot".into())) }
        });
        // Every request in order, with the page served for it.
        let script: Vec<Value> = scenario["steps"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|s| s["requests"].as_array().cloned().unwrap_or_default())
            .collect();
        assert!(script.iter().all(|r| r["kind"] == "sync"), "{name}");
        let served = Arc::new(Mutex::new((script, vec![])));
        let transport = {
            let served = served.clone();
            let downloader = downloader.clone();
            CollectionTransport::new(move |requests: Vec<CollectionRequest>| {
                let served = served.clone();
                let downloader = downloader.clone();
                async move {
                    assert_eq!(requests.len(), 1);
                    let request = &requests[0];
                    let node = {
                        let mut served = served.lock().unwrap();
                        let index = served.1.len();
                        let expected = served.0.get(index).cloned().expect("an extra request");
                        // As the IQ carries it.
                        let query = collection_query(&requests);
                        let attrs = &query
                            .child("sync")
                            .unwrap()
                            .child("collection")
                            .unwrap()
                            .attrs;
                        assert_eq!(attrs["name"], request.name);
                        served.1.push(json!({"name": attrs["name"], "version": attrs["version"], "return_snapshot": attrs["return_snapshot"]}));
                        response(&expected)
                    };
                    extract_collections(&node, &downloader).await
                }
            })
        };
        let sync = Synchronizer::new(
            store.clone(),
            KeyProvider::from_store(inner.clone()),
            downloader,
            transport,
        )
        .with_assignment_source(lookup.clone());
        let options = SyncOptions::default();
        let active = || true;
        let me = lookup.me.clone();
        for step in scenario["steps"].as_array().unwrap() {
            let op = step["op"].as_str().unwrap();
            let before = served.lock().unwrap().1.len();
            let mut events = vec![];
            let result = match op {
                "mapping" => {
                    lookup
                        .known
                        .store(step["known"].as_bool().unwrap(), Ordering::SeqCst);
                    continue;
                }
                "mappingFails" => {
                    *lookup.fail.lock().unwrap() =
                        step["fails"].as_bool().unwrap().then(|| "pn".to_owned());
                    continue;
                }
                "resync" => {
                    let result = sync
                        .resync(&["regular".to_owned()], &options, &active)
                        .await
                        .unwrap();
                    events.extend(result.assignment_updates);
                    Ok(Value::Null)
                }
                _ => {
                    let (found, rebuilt) = sync.read_assignments(&options, &active).await.unwrap();
                    if let Some(rebuilt) = rebuilt {
                        assert!(rebuilt.mutations.is_empty());
                        events.extend(rebuilt.assignment_updates);
                    }
                    match found {
                        None => Err(Error::AssignmentsNotSynchronized),
                        Some(found) => Ok(match op {
                            "getAgents" => json!(
                                found
                                    .agents
                                    .iter()
                                    .map(|a| describe_agent(a, me.as_ref()))
                                    .collect::<Vec<_>>()
                            ),
                            "getChatAssignment" => {
                                let jid = chat_jid(step["jid"].as_str().unwrap()).unwrap();
                                let id = assigned_agent(&found.chats, &jid, lookup.as_ref())
                                    .await
                                    .unwrap();
                                json!(
                                    found
                                        .agents
                                        .iter()
                                        .find(|a| Some(&a.id) == id.as_ref())
                                        .map(|a| describe_agent(a, me.as_ref()))
                                )
                            }
                            "getAssignedChats" => {
                                let id = step["agent"].as_str().unwrap();
                                json!(
                                    assigned_chats(&found.chats, id, lookup.as_ref())
                                        .await
                                        .unwrap()
                                )
                            }
                            other => panic!("{other}"),
                        }),
                    }
                }
            };
            assert_eq!(result_json(result), step["result"], "{name}: {step}");
            let requests: Vec<Value> = served.lock().unwrap().1[before..].to_vec();
            let expected: Vec<Value> = step["requests"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r["attrs"].clone())
                .collect();
            assert_eq!(json!(requests), json!(expected), "{name}: {op}");
            let expected_events: Vec<Value> = step["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["data"].clone())
                .collect();
            assert_eq!(
                json!(events.iter().map(update_json).collect::<Vec<_>>()),
                json!(expected_events),
                "{name}: {op}"
            );
            // What the store itself holds.
            let Some(KeyValue::AppStateSyncVersion(stored)) = inner
                .get(KeyCategory::AppStateSyncVersion, &["regular".into()])
                .unwrap()
                .remove("regular")
            else {
                panic!("{name}: regular is gone")
            };
            assert_eq!(
                json!({"version": stored.version, "chatAssignments": stored.chat_assignments}),
                step["stored"],
                "{name}: {op}"
            );
        }
        let served = served.lock().unwrap();
        assert_eq!(served.0.len(), served.1.len(), "{name}: unused pages");
    }
}

/// The directory lives in the `regular` row of the key table, so it is sealed
/// with an encrypted store and goes through export and import; chats keep the
/// order they were written in, which decides which address is current.
#[test]
fn the_directory_keeps_its_order_sealed_exported_and_imported() {
    let folder = std::env::temp_dir().join(format!(
        "baileys-chat-assignment-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&folder).unwrap();
    let mut state = new_lthash_state();
    state.version = 7;
    state.chat_assignments = Some(ChatAssignments {
        complete: true,
        agents: vec![
            StoredAgent {
                id: "z".into(),
                name: "Zed".into(),
                device_id: -1,
                deleted: true,
            },
            StoredAgent {
                id: "a".into(),
                name: "".into(),
                device_id: 0,
                deleted: false,
            },
        ],
        chats: [
            ("900@lid", "z"),
            ("5511999000001@s.whatsapp.net", ""),
            ("120363000000000001@g.us", "a"),
            ("800@lid", "a"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect(),
    });
    let read = |store: &SqliteAuthStore| match store
        .get(KeyCategory::AppStateSyncVersion, &["regular".into()])
        .unwrap()
        .remove("regular")
    {
        Some(KeyValue::AppStateSyncVersion(state)) => state,
        _ => panic!("regular is gone"),
    };
    let key = [9u8; 32];
    let path = folder.join("auth.sqlite3");
    {
        let store = SqliteAuthStore::open_file_with_key(&path, &key).unwrap();
        store
            .set(&[KeyMutation::put(
                "regular",
                KeyValue::AppStateSyncVersion(state.clone()),
            )])
            .unwrap();
    }
    let raw = std::fs::read(&path).unwrap();
    assert!(
        !raw.windows(7).any(|w| w == b"900@lid"),
        "stored in the clear"
    );
    let store = SqliteAuthStore::open_file_with_key(&path, &key).unwrap();
    let reopened = read(&store);
    assert_eq!(reopened.chat_assignments, state.chat_assignments);
    assert_eq!(
        reopened
            .chat_assignments
            .as_ref()
            .unwrap()
            .chats
            .keys()
            .collect::<Vec<_>>(),
        [
            "900@lid",
            "5511999000001@s.whatsapp.net",
            "120363000000000001@g.us",
            "800@lid"
        ]
    );
    let export = folder.join("export");
    store.export_baileys_folder(&export).unwrap();
    let file: Value = serde_json::from_slice(
        &std::fs::read(export.join("app-state-sync-version-regular.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        file["chatAssignments"],
        json!({"complete": true, "agents": [{"id": "z", "name": "Zed", "deviceId": -1, "deleted": true}, {"id": "a", "name": "", "deviceId": 0, "deleted": false}], "chats": {"900@lid": "z", "5511999000001@s.whatsapp.net": "", "120363000000000001@g.us": "a", "800@lid": "a"}})
    );
    assert_eq!(
        file["chatAssignments"]["chats"]
            .as_object()
            .unwrap()
            .keys()
            .next()
            .unwrap(),
        "900@lid"
    );
    let imported = SqliteAuthStore::in_memory().unwrap();
    imported
        .import_baileys_folder(&export, &BTreeMap::new())
        .unwrap();
    assert_eq!(read(&imported).chat_assignments, state.chat_assignments);
    // A store written before the directory existed reads as having none, and
    // a state without one writes none.
    let mut old = file.clone();
    old.as_object_mut().unwrap().remove("chatAssignments");
    let value = KeyValue::from_baileys_json(KeyCategory::AppStateSyncVersion, old).unwrap();
    let KeyValue::AppStateSyncVersion(old) = value else {
        panic!()
    };
    assert!(old.chat_assignments.is_none());
    assert!(
        KeyValue::AppStateSyncVersion(old)
            .to_baileys_json()
            .unwrap()
            .get("chatAssignments")
            .is_none()
    );
    // Clearing the store drops it with everything else.
    store.clear().unwrap();
    assert!(
        store
            .get(KeyCategory::AppStateSyncVersion, &["regular".into()])
            .unwrap()
            .is_empty()
    );
    std::fs::remove_dir_all(&folder).unwrap();
}

/// Upstream's lookups after an upgrade run together (`Promise.all`) and share
/// one rebuild through the collection's lock: the same two pages as one lookup.
#[tokio::test]
async fn concurrent_lookups_share_one_rebuild() {
    let world = &fixture()["world"];
    let scenario = fixture()["scenarios"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "rebuilds an already synced store once (strip: false)")
        .unwrap();
    let first = &scenario["steps"][0];
    let script: Vec<Value> = first["requests"].as_array().unwrap().clone();
    assert_eq!(script.len(), 2);
    let inner = SqliteAuthStore::in_memory().unwrap();
    inner
        .set(&[
            KeyMutation::put(
                world["keyId"].as_str().unwrap(),
                KeyValue::AppStateSyncKey(proto::message::AppStateSyncKeyData {
                    key_data: Some(unhex(world["keyData"].as_str().unwrap())),
                    ..Default::default()
                }),
            ),
            KeyMutation::put(
                "regular",
                KeyValue::AppStateSyncVersion(fixture_state(&scenario["options"]["legacy"])),
            ),
        ])
        .unwrap();
    let served = Arc::new(AtomicUsize::new(0));
    let downloader = BlobDownloader::new(|_| async { unreachable!() });
    let transport = {
        let served = served.clone();
        let downloader = downloader.clone();
        CollectionTransport::new(move |_requests: Vec<CollectionRequest>| {
            let index = served.fetch_add(1, Ordering::SeqCst);
            let node = response(script.get(index).expect("an extra request"));
            let downloader = downloader.clone();
            async move {
                // Give the other lookups time to start.
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                extract_collections(&node, &downloader).await
            }
        })
    };
    let sync = Synchronizer::new(
        Arc::new(inner.clone()),
        KeyProvider::from_store(inner.clone()),
        downloader,
        transport,
    );
    let options = SyncOptions::default();
    let active = || true;
    let (a, b, c) = tokio::join!(
        sync.read_assignments(&options, &active),
        sync.read_assignments(&options, &active),
        sync.read_assignments(&options, &active)
    );
    let results = [a.unwrap(), b.unwrap(), c.unwrap()];
    assert_eq!(served.load(Ordering::SeqCst), 2);
    assert_eq!(
        results
            .iter()
            .filter(|(_, rebuilt)| rebuilt.is_some())
            .count(),
        1
    );
    for (directory, _) in &results {
        assert_eq!(
            json!(directory),
            first["stored"]["chatAssignments"],
            "every lookup sees the rebuilt directory"
        );
    }
}
