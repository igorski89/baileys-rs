#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::{Contact, SavedServerProps, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    socket::{Config, Event, ServerProps, Socket, startup},
};
use serde_json::{Value, json};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::time::Duration;
use tokio::{net::TcpListener, time::timeout};
fn node(value: &Value) -> BinaryNode {
    let mut result = BinaryNode::new(value["tag"].as_str().unwrap());
    result.attrs = serde_json::from_value(value["attrs"].clone()).unwrap();
    if let Some(content) = value["content"].as_array() {
        result.content = Some(NodeContent::Children(content.iter().map(node).collect()));
    }
    result
}
fn value(node: &BinaryNode) -> Value {
    let mut result = json!({"tag":node.tag,"attrs":node.attrs});
    if let Some(NodeContent::Children(children)) = &node.content {
        result["content"] = json!(children.iter().map(value).collect::<Vec<_>>());
    }
    result
}
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/startup.json")).unwrap()
}
fn props_value(props: &startup::Properties) -> Value {
    json!(
        props
            .iter()
            .filter_map(|(k, v)| v.as_ref().map(|v| (k.clone(), v.clone())))
            .collect::<indexmap::IndexMap<_, _>>()
    )
}
fn flags(props: ServerProps) -> Value {
    json!({"privacyTokenOn1to1":props.privacy_token_on_1_to_1,"profilePicPrivacyToken":props.profile_pic_privacy_token,"lidTrustedTokenIssueToLid":props.lid_trusted_token_issue_to_lid,"nctTokenSendEnabled":props.nct_token_send_enabled,"privacyTokenOnGroupCreate":props.privacy_token_on_group_create,"privacyTokenOnGroupAdd":props.privacy_token_on_group_add,"privacyTokenOnLookup":props.privacy_token_on_lookup})
}
/// The flags of a fixture's props that [`ServerProps`] has: upstream's
/// `usernameContactDisplay` (4746) gates username display, which isn't here.
fn expected_flags(value: &Value) -> Value {
    let mut value = value.clone();
    value
        .as_object_mut()
        .unwrap()
        .remove("usernameContactDisplay");
    value
}
#[test]
fn startup_iqs_dictionaries_and_flag_precedence_match_original_helpers() {
    for case in fixture()["cases"].as_array().unwrap() {
        let response = node(&case["response"]);
        if case["kind"] == "props" {
            assert_eq!(
                value(&startup::props_query(case["lastHash"].as_str())),
                case["expected"]["requests"][0]
            );
            let props = startup::extract_props(&response);
            assert_eq!(props_value(&props), case["expected"]["result"]);
            let mut state = ServerProps::default();
            state.apply(
                &props
                    .iter()
                    .filter_map(|(k, v)| v.as_ref().map(|v| (k.clone(), v.clone())))
                    .collect(),
            );
            // This 7.x fixture knows three flags; the others stay at their defaults.
            let mut actual = flags(state);
            actual
                .as_object_mut()
                .unwrap()
                .retain(|k, _| case["expected"]["serverProps"].get(k).is_some());
            assert_eq!(actual, case["expected"]["serverProps"]);
        } else {
            assert_eq!(
                value(&startup::blocklist_query()),
                case["expected"]["requests"][0]
            );
            let blocklist = startup::extract_blocklist(&response);
            assert_eq!(json!(blocklist), case["expected"]["result"]);
            assert_eq!(
                json!([{"name": "blocklist.set", "data": {
                    "blocklist": startup::blocklist_set(&blocklist)}}]),
                case["expected"]["events"]
            );
        }
    }
}
fn store() -> SqliteAuthStore {
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: "100@s.whatsapp.net".into(),
        ..Default::default()
    });
    creds.last_prop_hash = Some("old".into());
    creds.server_props = Some(SavedServerProps {
        hash: "old".into(),
        values: startup::SERVER_PROP_CODES
            .iter()
            .map(|(_, code)| ((*code).to_owned(), None))
            .collect(),
    });
    store.save_credentials(&creds).unwrap();
    store
}
async fn setup(enabled: bool) -> (TcpListener, Config) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        url: format!("ws://{}", listener.local_addr().unwrap()),
        initialize_session: false,
        fire_init_queries: enabled,
        query_timeout: Duration::from_secs(2),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        ..Default::default()
    };
    (listener, config)
}
fn props_fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/startup_props.json")).unwrap()
}
fn saved(value: &Value) -> Option<SavedServerProps> {
    (!value.is_null()).then(|| serde_json::from_value(value.clone()).unwrap())
}
fn with_saved(creds: &mut baileys_rs::auth::Credentials, case: &Value) {
    creds.last_prop_hash = case["creds"]["lastPropHash"].as_str().map(str::to_owned);
    creds.server_props = saved(&case["creds"]["serverProps"]);
}
/// Upstream master's `makeServerProps` (b3c2d0c5): the saved settings apply
/// before any fetch while their hash is `lastPropHash`, even with some
/// settings missing, as a store saved with R21's nine.
#[test]
fn saved_settings_apply_at_start_while_current() {
    for case in props_fixture()["cases"].as_array().unwrap() {
        let mut creds = SqliteAuthStore::in_memory()
            .unwrap()
            .load_credentials()
            .unwrap();
        with_saved(&mut creds, case);
        let mut props = ServerProps::default();
        if let Some(saved) = startup::current_server_props(&creds) {
            props.apply_saved(&saved.values);
        }
        assert_eq!(
            flags(props),
            expected_flags(&case["expected"]["startProps"]),
            "{}",
            case["label"]
        );
    }
}
/// Upstream master #3646: the query carries the saved hash only while the
/// saved settings are usable; the answer is merged onto them and saved, with
/// one `CredentialsUpdated`, only when its hash differs from theirs.
#[tokio::test]
async fn fetched_settings_are_merged_saved_and_sent_again_only_when_usable() {
    timeout(Duration::from_secs(30), async {
        let cases = props_fixture()["cases"].as_array().unwrap().clone();
        let blocklist: Vec<Value> = fixture()["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["kind"] == "blocklist")
            .cloned()
            .collect();
        let responses: Vec<(Value, Value)> = cases
            .iter()
            .map(|c| (c["response"].clone(), c["expected"]["requests"][0].clone()))
            .chain(
                blocklist
                    .iter()
                    .map(|c| (c["response"].clone(), c["expected"]["requests"][0].clone())),
            )
            .collect();
        let auth = store();
        let (listener, config) = setup(false).await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            for (response, request) in responses {
                let mut received = peer.read().await;
                let id = received.attrs.shift_remove("id").unwrap();
                assert_eq!(value(&received), request);
                peer.send(node(&response).attr("id", id).attr("type", "result"))
                    .await;
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
        for case in &cases {
            let label = &case["label"];
            let mut creds = auth.load_credentials().unwrap();
            with_saved(&mut creds, case);
            auth.save_credentials(&creds).unwrap();
            let start = &case["expected"]["startProps"];
            socket
                .apply_server_props(&indexmap::IndexMap::from(
                    [
                        ("10518", "privacyTokenOn1to1"),
                        ("9666", "profilePicPrivacyToken"),
                        ("14303", "lidTrustedTokenIssueToLid"),
                        ("24941", "nctTokenSendEnabled"),
                        ("11261", "privacyTokenOnGroupCreate"),
                        ("11262", "privacyTokenOnGroupAdd"),
                        ("40287", "privacyTokenOnLookup"),
                    ]
                    .map(|(code, name)| (code.to_owned(), start[name].to_string())),
                ))
                .unwrap();
            while events.try_recv().is_ok() {}
            socket.fetch_props().await.unwrap();
            assert_eq!(
                flags(socket.server_props().unwrap()),
                expected_flags(&case["expected"]["serverProps"]),
                "{label}"
            );
            let creds = auth.load_credentials().unwrap();
            assert_eq!(
                json!(creds.last_prop_hash),
                case["expected"]["lastPropHash"],
                "{label}"
            );
            assert_eq!(
                creds.server_props,
                saved(&case["expected"]["saved"]),
                "{label}"
            );
            let updates = std::iter::from_fn(|| events.try_recv().ok())
                .filter(|e| matches!(e, Event::CredentialsUpdated))
                .count();
            assert_eq!(
                updates,
                case["expected"]["events"].as_array().unwrap().len(),
                "{label}"
            );
        }
        for case in blocklist {
            while events.try_recv().is_ok() {}
            assert_eq!(
                json!(socket.fetch_blocklist().await.unwrap()),
                case["expected"]["result"]
            );
            let emitted = std::iter::from_fn(|| events.try_recv().ok())
                .filter(|e| matches!(e, Event::BlocklistSet(_)))
                .map(|e| {
                    let (name, data) = e.upstream().unwrap().remove(0);
                    json!({"name": name, "data": data})
                })
                .collect::<Vec<_>>();
            assert_eq!(json!(emitted), case["expected"]["events"]);
        }
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// Upstream master #3646: a new socket starts from the saved settings, as
/// the server won't send them again while they are unchanged.
#[tokio::test]
async fn a_new_socket_starts_from_the_saved_settings() {
    let auth = store();
    let mut creds = auth.load_credentials().unwrap();
    creds.server_props = Some(SavedServerProps {
        hash: "old".into(),
        values: startup::SERVER_PROP_CODES
            .iter()
            .map(|(_, code)| ((*code).to_owned(), None))
            .chain([
                ("10518".to_owned(), Some("false".to_owned())),
                ("14303".to_owned(), Some("1".to_owned())),
            ])
            .collect(),
    });
    auth.save_credentials(&creds).unwrap();
    let (_listener, config) = setup(false).await;
    let (socket, _events) = Socket::new(config, auth.clone()).unwrap();
    let expected = ServerProps {
        privacy_token_on_1_to_1: false,
        lid_trusted_token_issue_to_lid: true,
        ..ServerProps::default()
    };
    assert_eq!(socket.server_props().unwrap(), expected);
    // Upstream master's `makeServerProps`: settings saved before some were
    // added (R21's nine) still apply at the start.
    let saved = creds.server_props.as_mut().unwrap();
    for code in ["24941", "11261", "11262", "40287"] {
        saved.values.remove(code);
    }
    saved.values.insert("24941".into(), Some("true".into()));
    auth.save_credentials(&creds).unwrap();
    let (_listener, config) = setup(false).await;
    let (socket, _events) = Socket::new(config, auth.clone()).unwrap();
    assert_eq!(
        socket.server_props().unwrap(),
        ServerProps {
            nct_token_send_enabled: true,
            ..expected
        }
    );
    // Another hash than lastPropHash: the defaults.
    creds.last_prop_hash = Some("newer".into());
    auth.save_credentials(&creds).unwrap();
    let (_listener, config) = setup(false).await;
    let (socket, _events) = Socket::new(config, auth).unwrap();
    assert_eq!(
        flags(socket.server_props().unwrap()),
        flags(ServerProps::default())
    );
}
#[tokio::test]
async fn startup_queries_run_on_open_and_survive_one_query_failure() {
    timeout(Duration::from_secs(12),async {
        for automatic in [true,false] {
            let auth=store();let(listener,config)=setup(automatic).await;
            let(server_ready,ready)=tokio::sync::oneshot::channel();
            let(release,wait)=tokio::sync::oneshot::channel();
            let server=tokio::spawn(async move {
                let mut peer=Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success")).await;assert_eq!(peer.read().await.tag,"ib");
                // Upstream 7.3.0 (4e6b2ba4): the connect-time presence goes out without a push name too,
                // an available one with its unified-session marker.
                let mut requests=vec![];let mut presence=false;while requests.len()<3 {let n=peer.read().await;if n.tag=="presence"{assert!(!n.attrs.contains_key("name"),"{n:?}");presence=true;}else if n.tag!="ib"{requests.push(n);}}
                let names:std::collections::BTreeSet<_>=requests.iter().map(|n|n.attrs["xmlns"].as_str()).collect();assert_eq!(names,std::collections::BTreeSet::from(["abt","blocklist","privacy"]));
                let props=requests.iter().find(|r|r.attrs["xmlns"]=="abt").unwrap();assert_eq!(props.child("props").unwrap().attrs["hash"],"old");
                server_ready.send(()).unwrap();
                if !automatic {peer.send(BinaryNode::new("iq").attr("type","error").attr("id",props.attrs["id"].clone()).with_content(NodeContent::Children(vec![BinaryNode::new("error").attr("code","500")]))).await;}
                wait.await.unwrap();
                for request in requests {
                    let content=match request.attrs["xmlns"].as_str() {
                        "abt" if automatic=>BinaryNode::new("props").attr("hash","new").with_content(NodeContent::Children(vec![BinaryNode::new("prop").attr("name","10518").attr("value","false")])),
                        "abt"=>continue,
                        "privacy"=>BinaryNode::new("privacy").with_content(NodeContent::Children(vec![BinaryNode::new("category").attr("name","readreceipts").attr("value","none")])),
                        _=>BinaryNode::new("list"),
                    };
                    peer.send(BinaryNode::new("iq").attr("type","result").attr("id",request.attrs["id"].clone()).with_content(NodeContent::Children(vec![content]))).await;
                }
                let mut probe=peer.read().await;if probe.tag=="presence"{presence=true;probe=peer.read().await;}assert!(presence);assert_eq!(probe.attrs["xmlns"],"probe");peer.result(&probe).await;peer.closed().await;
            });
            let(socket,mut events)=Socket::connect(config,auth.clone()).await.unwrap();socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            if automatic {ready.await.unwrap();release.send(()).unwrap();
                loop {if matches!(events.recv().await.unwrap(),Event::CredentialsUpdated)&&auth.load_credentials().unwrap().last_prop_hash.as_deref()==Some("new"){break;}}
                while socket.server_props().unwrap().privacy_token_on_1_to_1 { tokio::task::yield_now().await; }
            }else {let mut operation=Box::pin(socket.execute_init_queries());tokio::select!{biased;result=ready=>result.unwrap(),_=&mut operation=>panic!("queries completed before all requests arrived")};assert!(operation.await.is_err());release.send(()).unwrap();}
            socket.query(BinaryNode::new("iq").attr("type","get").attr("xmlns","probe"),None).await.unwrap();tokio::task::yield_now().await;
            assert_eq!(socket.fetch_privacy_settings(false).await.unwrap().get("readreceipts"),Some(&Some("none".into())));
            socket.close().await.unwrap();server.await.unwrap();
        }
    }).await.unwrap();
}

/// Upstream master #3595 (7002ec6a): a login saves our LID, and emits
/// `CredentialsUpdated` for it, only when the server gives a different one.
#[tokio::test]
async fn a_login_saves_our_lid_only_when_it_changed() {
    timeout(Duration::from_secs(15), async {
        let auth = store();
        let mut creds = auth.load_credentials().unwrap();
        creds.me.as_mut().unwrap().lid = Some("12345@lid".into());
        auth.save_credentials(&creds).unwrap();
        let mut counts = vec![];
        for lid in ["12345@lid", "99999@lid"] {
            let (listener, config) = setup(false).await;
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success").attr("lid", lid)).await;
                let probe = loop {
                    let node = peer.read().await;
                    if node.child("probe").is_some() {
                        break node;
                    }
                };
                peer.result(&probe).await;
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            socket
                .query(
                    BinaryNode::new("iq")
                        .attr("type", "get")
                        .with_content(NodeContent::Children(vec![BinaryNode::new("probe")])),
                    None,
                )
                .await
                .unwrap();
            counts.push(
                std::iter::from_fn(|| events.try_recv().ok())
                    .filter(|e| matches!(e, Event::CredentialsUpdated))
                    .count(),
            );
            let saved = auth.load_credentials().unwrap();
            assert_eq!(saved.me.as_ref().unwrap().lid.as_deref(), Some(lid));
            socket.close().await.unwrap();
            server.await.unwrap();
        }
        assert_eq!(counts[1], counts[0] + 1, "{counts:?}");
    })
    .await
    .unwrap();
}

/// Upstream master #2438's `ensureNctSalt`, started by `fetch_props`: only
/// while prop 24941 is on, after the first sync and without a salt. The
/// lookup reads `regular_high` from a snapshot; an account without a salt
/// gets an empty one, which ends the lookups, and a salt learned while it
/// ran is kept. What the read itself does is in `nct_salt.rs`.
#[tokio::test]
async fn the_salt_is_looked_up_once_while_the_server_asks_for_cstokens() {
    fn props_reply(id: String, on: bool) -> BinaryNode {
        BinaryNode::new("iq")
            .attr("id", id)
            .attr("type", "result")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("props")
                    .attr("hash", "new")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("prop")
                            .attr("name", "24941")
                            .attr("value", if on { "true" } else { "false" }),
                    ])),
            ]))
    }
    fn empty_collection(id: String) -> BinaryNode {
        BinaryNode::new("iq")
            .attr("id", id)
            .attr("type", "result")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                    BinaryNode::new("collection")
                        .attr("name", "regular_high")
                        .attr("has_more_patches", "false"),
                ])),
            ]))
    }
    fn is_sync(node: &BinaryNode) -> bool {
        node.attrs
            .get("xmlns")
            .is_some_and(|x| x == "w:sync:app:state")
    }
    // (counter, salt before, prop on, whether a salt arrives during the read)
    let cases: [(u32, Option<Vec<u8>>, bool, bool); 6] = [
        (1, None, false, false),
        (0, None, true, false),
        (1, Some(vec![3; 32]), true, false),
        (1, Some(vec![]), true, false),
        (1, None, true, false),
        (1, None, true, true),
    ];
    for (counter, before, on, meanwhile) in cases {
        let label = format!(
            "counter {counter}, salt {:?}, prop {on}, meanwhile {meanwhile}",
            before.as_ref().map(Vec::len)
        );
        let auth = store();
        let mut creds = auth.load_credentials().unwrap();
        creds.account_sync_counter = counter;
        creds.nct_salt = before.clone();
        auth.save_credentials(&creds).unwrap();
        let (listener, config) = setup(false).await;
        let (seen_tx, mut seen) = tokio::sync::mpsc::unbounded_channel::<BinaryNode>();
        let (go_tx, go) = tokio::sync::oneshot::channel::<()>();
        let expect_lookup = on && counter > 0 && before.is_none();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            let mut go = Some(go);
            // props, then the lookup and the second props; then anything else
            // within a moment.
            let known = if expect_lookup { 3 } else { 1 };
            for n in 0.. {
                let received = if n < known {
                    peer.read().await
                } else {
                    match timeout(Duration::from_millis(1000), peer.read()).await {
                        Ok(node) => node,
                        Err(_) => break,
                    }
                };
                let id = received.attrs.get("id").cloned().unwrap_or_default();
                let sync = is_sync(&received);
                let props = received.child("props").is_some();
                seen_tx.send(received).unwrap();
                if props {
                    peer.send(props_reply(id, on)).await;
                } else if sync {
                    if let Some(go) = go.take() {
                        let _ = go.await;
                    }
                    peer.send(empty_collection(id)).await;
                }
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
        // The app-state client is made once; made here, a lookup started by
        // mistake can't miss the moment below by waiting for it.
        socket.retry_blocked_app_state().await.unwrap();
        socket.fetch_props().await.unwrap();
        // The props IQ, then the lookup's IQ if any.
        assert!(
            seen.recv().await.unwrap().child("props").is_some(),
            "{label}"
        );
        if expect_lookup {
            let iq = timeout(Duration::from_secs(20), seen.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(is_sync(&iq), "{label}");
            let collection = iq.child("sync").unwrap().child("collection").unwrap();
            assert_eq!(collection.attrs["name"], "regular_high", "{label}");
            assert_eq!(collection.attrs["version"], "0", "{label}");
            assert_eq!(collection.attrs["return_snapshot"], "true", "{label}");
            if meanwhile {
                let mutation = baileys_rs::app_state::ChatMutation {
                    sync_action: baileys_rs::proto::SyncActionData {
                        value: Some(baileys_rs::proto::SyncActionValue {
                            nct_salt_sync_action: Some(Box::new(
                                baileys_rs::proto::sync_action_value::NctSaltSyncAction {
                                    salt: Some(vec![8; 32]),
                                },
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    index: json!(["nct_salt_sync"]),
                    operation: baileys_rs::proto::syncd_mutation::SyncdOperation::Set as i32,
                };
                socket
                    .apply_app_state_mutations(
                        &indexmap::IndexMap::from([("[\"nct_salt_sync\"]".to_owned(), mutation)]),
                        false,
                    )
                    .await
                    .unwrap();
            }
            let _ = go_tx.send(());
            // The save, with one `CredentialsUpdated`.
            let want = if meanwhile { vec![8; 32] } else { vec![] };
            timeout(Duration::from_secs(20), async {
                while auth.load_credentials().unwrap().nct_salt.as_ref() != Some(&want) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{label}: no salt saved"));
            // Learned once: the next fetch asks nothing more.
            socket.fetch_props().await.unwrap();
        } else {
            let _ = go_tx.send(());
        }
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let rest: Vec<BinaryNode> = std::iter::from_fn(|| seen.try_recv().ok()).collect();
        assert!(!rest.iter().any(is_sync), "{label}: {rest:?}");
        assert_eq!(
            auth.load_credentials()
                .unwrap()
                .nct_salt
                .as_ref()
                .map(Vec::len),
            if expect_lookup {
                Some(32).filter(|_| meanwhile).or(Some(0))
            } else {
                before.as_ref().map(Vec::len)
            },
            "{label}"
        );
        while events.try_recv().is_ok() {}
        socket.close().await.unwrap();
        server.await.unwrap();
    }
}
