//! WhatsApp Business chat assignment through a socket, against upstream
//! 7.3.1's own `makeChatsSocket` on the same scripted pages
//! (`scripts/generate-chat-assignment-fixtures.mjs`): every IQ, the patches
//! uploaded, each call's result or error, the `agent.update` and
//! `chat-assignment.update` events after each flush, and the stored
//! directory. Scenarios that need a store fault or an external snapshot run
//! on the synchronizer in `chat_assignment.rs`.
#[path = "support/socket_peer.rs"]
#[allow(dead_code)]
mod socket_peer;
use baileys_rs::{
    app_state::{self, KeyProvider, Record},
    auth::{KeyCategory, KeyMutation, KeyStore, KeyValue, LtHashState, SqliteAuthStore, ValueMac},
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    proto,
    signal::mapping::Mapping,
    socket::{Config, Event, Socket},
};
use prost::Message as _;
use serde_json::{Value, json};
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/chat_assignment.json")).unwrap()
}
fn unhex(text: &str) -> Vec<u8> {
    text.as_bytes()
        .chunks(2)
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn fixture_state(value: &Value) -> LtHashState {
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
        chat_assignments: (!value["chatAssignments"].is_null())
            .then(|| serde_json::from_value(value["chatAssignments"].clone()).unwrap()),
    }
}
fn page(request: &BinaryNode, served: &Value) -> BinaryNode {
    let collection = &request
        .child("sync")
        .unwrap()
        .child("collection")
        .unwrap()
        .attrs["name"];
    let mut content = vec![];
    let mut more = false;
    if !served.is_null() {
        more = served["more"].as_bool().unwrap();
        if let Some(snapshot) = served["snapshot"].as_str() {
            content.push(
                BinaryNode::new("snapshot").with_content(NodeContent::Bytes(unhex(snapshot))),
            );
        }
        for patch in served["patches"].as_array().unwrap() {
            content.push(
                BinaryNode::new("patch")
                    .with_content(NodeContent::Bytes(unhex(patch.as_str().unwrap()))),
            );
        }
    }
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                BinaryNode::new("collection")
                    .attr("name", collection)
                    .attr("has_more_patches", more.to_string())
                    .with_content(NodeContent::Children(content)),
            ])),
        ]))
}
/// An uploaded patch as the fixture records it, its records decoded with the
/// MAC checks on; the action's timestamp is the clock's, so it is left out.
async fn uploaded(patch: &proto::SyncdPatch, keys: &KeyProvider) -> Value {
    let mut decoded = vec![];
    let records: Vec<_> = patch.mutations.iter().map(Record::Mutation).collect();
    app_state::decode_mutations(
        &records,
        &app_state::new_lthash_state(),
        keys,
        &mut |mutation: app_state::ChatMutation| {
            decoded.push(mutation);
            Ok(())
        },
        true,
    )
    .await
    .unwrap();
    let decoded: Vec<_> = decoded
        .into_iter()
        .map(|m| {
            let mut value = m.sync_action.value.clone().unwrap_or_default();
            assert!(value.timestamp.is_some());
            value.timestamp = None;
            json!({
                "index": m.index,
                "operation": m.operation,
                "version": m.sync_action.version,
                "action": hex(&value.encode_to_vec()),
                "hasAgentId": value.chat_assignment.as_ref().is_some_and(|a| a.device_agent_id.is_some()),
            })
        })
        .collect();
    json!({
        "patch": {
            "version": patch.version.as_ref().and_then(|v| v.version).unwrap_or(0),
            "keyId": hex(patch.key_id.as_ref().and_then(|k| k.id.as_deref()).unwrap_or_default()),
            "mutations": patch.mutations.len(),
        },
        "decoded": decoded,
    })
}
/// The fixture's uploaded patch, with the timestamp taken out of each action.
fn expected_upload(request: &Value) -> Value {
    let mut decoded = request["decoded"].clone();
    for mutation in decoded.as_array_mut().unwrap() {
        let mut value =
            proto::SyncActionValue::decode(unhex(mutation["action"].as_str().unwrap()).as_slice())
                .unwrap();
        assert_eq!(value.timestamp, Some(1700000000000));
        value.timestamp = None;
        mutation["action"] = json!(hex(&value.encode_to_vec()));
    }
    json!({"patch": request["patch"], "decoded": decoded})
}
fn result_json<T: serde::Serialize>(result: Result<T, baileys_rs::socket::Error>) -> Value {
    match result {
        Ok(value) => json!({"ok": value}),
        Err(error) => json!({"error": error.to_string(), "status": error.status_code()}),
    }
}

#[tokio::test]
async fn assignments_through_a_socket_match_upstream() {
    let fixture = fixture();
    let world = &fixture["world"];
    let scenarios: Vec<_> = fixture["scenarios"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|s| s["level"] == "socket")
        .cloned()
        .collect();
    assert_eq!(scenarios.len(), 24);
    let mut uploads = 0;
    for scenario in scenarios {
        let name = scenario["name"].as_str().unwrap().to_owned();
        timeout(Duration::from_secs(20), async {
            uploads += run(world, &scenario).await;
        })
        .await
        .unwrap_or_else(|_| panic!("{name}: timed out"));
    }
    assert_eq!(uploads, 17);
}

async fn run(world: &Value, scenario: &Value) -> usize {
    let name = scenario["name"].as_str().unwrap().to_owned();
    let options = &scenario["options"];
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(serde_json::from_value(world["me"].clone()).unwrap());
    let key_id = world["keyId"].as_str().unwrap().to_owned();
    creds.my_app_state_key_id = Some(key_id.clone());
    store.save_credentials(&creds).unwrap();
    store
        .set(&[
            KeyMutation::put(
                &key_id,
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
                    app_state::new_lthash_state()
                }),
            ),
        ])
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        initialize_session: false,
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        query_timeout: Duration::from_secs(3),
        emit_own_events: options["emitOwn"].as_bool().unwrap(),
        ..Default::default()
    };
    // Every request in order, with what was served for it.
    let script: Vec<Value> = scenario["steps"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|s| s["requests"].as_array().cloned().unwrap_or_default())
        .collect();
    let uploads = script.iter().filter(|r| r["kind"] == "patch").count();
    let keys = KeyProvider::from_store(store.clone());
    let server_name = name.clone();
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        for expected in script {
            let request = loop {
                let node = peer.read().await;
                if node.tag == "iq" {
                    break node;
                }
            };
            assert_eq!(request.attrs["xmlns"], "w:sync:app:state", "{server_name}");
            assert_eq!(request.attrs["type"], "set", "{server_name}");
            let collections: Vec<_> = request
                .child("sync")
                .unwrap()
                .children("collection")
                .collect();
            assert_eq!(collections.len(), 1, "{server_name}");
            let collection = collections[0];
            let attrs = json!({"name": collection.attrs["name"], "version": collection.attrs["version"], "return_snapshot": collection.attrs["return_snapshot"]});
            assert_eq!(attrs, expected["attrs"], "{server_name}: {expected}");
            match (
                collection.child("patch"),
                expected["kind"].as_str().unwrap(),
            ) {
                (Some(patch), "patch") => {
                    let Some(NodeContent::Bytes(bytes)) = &patch.content else {
                        panic!("{server_name}: patch without bytes")
                    };
                    let patch = proto::SyncdPatch::decode(bytes.as_slice()).unwrap();
                    assert_eq!(
                        uploaded(&patch, &keys).await,
                        expected_upload(&expected),
                        "{server_name}"
                    );
                    peer.send(page(&request, &Value::Null)).await;
                }
                (None, "sync") => peer.send(page(&request, &expected["response"])).await,
                (found, kind) => panic!("{server_name}: {kind} expected, got {found:?}"),
            }
        }
        peer.closed().await;
    });
    let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
    let link = || {
        socket
            .lid_mapping()
            .store_mappings(&[Mapping {
                lid: world["lid"].as_str().unwrap().into(),
                pn: world["pn"].as_str().unwrap().into(),
            }])
            .unwrap()
    };
    if options["known"].as_bool().unwrap() {
        link();
    }
    while events.try_recv().is_ok() {}
    for step in scenario["steps"].as_array().unwrap() {
        let op = step["op"].as_str().unwrap();
        let text = |field: &str| step[field].as_str().unwrap().to_owned();
        let result = match op {
            "mapping" => {
                assert_eq!(step["known"], true);
                link();
                continue;
            }
            "resync" => result_json(
                socket
                    .resync_app_state(
                        &[step["collection"].as_str().unwrap_or("regular").into()],
                        false,
                    )
                    .await
                    .map(|_| Value::Null),
            ),
            "getAgents" => result_json(socket.get_agents().await),
            "getChatAssignment" => result_json(socket.get_chat_assignment(&text("jid")).await),
            "getAssignedChats" => result_json(socket.get_assigned_chats(&text("agent")).await),
            "assignChat" => result_json(
                socket
                    .assign_chat(&text("jid"), &text("agent"))
                    .await
                    .map(|()| Value::Null),
            ),
            "unassignChat" => result_json(
                socket
                    .unassign_chat(&text("jid"))
                    .await
                    .map(|()| Value::Null),
            ),
            "addLabel" => {
                let label = &step["label"];
                result_json(
                    socket
                        .add_label(
                            &text("jid"),
                            app_state::LabelBody {
                                id: label["id"].as_str().unwrap().into(),
                                name: label["name"].as_str().map(str::to_owned),
                                color: label["color"].as_i64().map(|c| c as i32),
                                predefined_id: None,
                                deleted: label["deleted"].as_bool(),
                            },
                        )
                        .await
                        .map(|()| Value::Null),
                )
            }
            other => panic!("{other}"),
        };
        assert_eq!(result, step["result"], "{name}: {step}");
        socket.flush_events().unwrap();
        let mut seen = vec![];
        while let Ok(event) = events.try_recv() {
            match event {
                Event::AgentUpdated(update) => {
                    assert_eq!(
                        Event::AgentUpdated(update.clone()).upstream().unwrap(),
                        vec![("agent.update", json!(update))]
                    );
                    seen.push(json!({"event": "agent.update", "data": update}));
                }
                Event::ChatAssignmentUpdated(update) => {
                    seen.push(json!({"event": "chat-assignment.update", "data": update}))
                }
                _ => {}
            }
        }
        assert_eq!(json!(seen), step["events"], "{name}: {op}");
        let Some(KeyValue::AppStateSyncVersion(stored)) = store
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
    socket.close().await.unwrap();
    server.await.unwrap();
    uploads
}
