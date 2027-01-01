#[path = "support/socket_peer.rs"]
mod socket_peer;
// Shared parsing helpers also contain receipt-only fixtures.
#[allow(dead_code)]
#[path = "support/receipt_helpers.rs"]
mod support;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    jid, messages, proto, relay,
    signal::direct,
    socket::{Config, Event, Socket},
};
use prost::Message as _;
use socket_peer::{Peer, ROOT_PRIVATE};
use support::{hex, node};
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};
fn store(temp: &tempfile::TempDir) -> SqliteAuthStore {
    let store = SqliteAuthStore::open(temp.path()).unwrap();
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/auth.json")).unwrap();
    let mut creds: Credentials = serde_json::from_value(fixture["empty"].clone()).unwrap();
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/connection.json")).unwrap();
    let node =
        baileys_rs::binary::decode(&hex(fixture["pair"][0]["stanza"].as_str().unwrap())).unwrap();
    baileys_rs::connection::configure_successful_pairing(&node, &creds)
        .unwrap()
        .apply(&mut creds);
    store.save_credentials(&creds).unwrap();
    store
}
async fn listener() -> (TcpListener, Config) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        initialize_session: false,
        query_timeout: Duration::from_secs(2),
        ..Default::default()
    };
    (listener, config)
}
/// A case's buffered events as upstream master ad4b9dd9 has them for group
/// and status receipts: a sender receipt has no receipt update, a played one
/// is `playedTimestamp` (7.3.1 said `readTimestamp`), and one without a whole
/// positive time has none.
fn master_events(case: &serde_json::Value) -> Vec<serde_json::Value> {
    let attrs = &case["node"]["attrs"];
    let from = attrs["from"].as_str().unwrap_or("");
    let kind = attrs["type"].as_str();
    let mut events = case["bufferedEvents"].as_array().unwrap().clone();
    if !(from.ends_with("@g.us") || from == "status@broadcast") {
        return events;
    }
    for event in &mut events {
        if event["name"] != "message-receipt.update" {
            continue;
        }
        let data = event["data"].as_array_mut().unwrap();
        data.retain(|u| {
            kind != Some("sender")
                && u["receipt"].as_object().unwrap().iter().any(|(k, v)| {
                    k != "userJid" && v.as_f64().is_some_and(|t| t > 0.0 && t.fract() == 0.0)
                })
        });
        if kind == Some("played") {
            for u in data.iter_mut() {
                let time = u["receipt"]
                    .as_object_mut()
                    .unwrap()
                    .remove("readTimestamp")
                    .unwrap();
                u["receipt"]["playedTimestamp"] = time;
            }
        }
    }
    events.retain(|e| {
        e["name"] != "message-receipt.update" || !e["data"].as_array().unwrap().is_empty()
    });
    events
}
/// The 7.3.1 fixture with upstream master's group and status receipt fields.
#[tokio::test]
async fn incoming_receipts_automatically_emit_status_and_user_updates_then_ack() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let creds = store.load_credentials().unwrap();
        let user = jid::Jid::parse(creds.me_id().unwrap()).unwrap().user;
        let routing = creds.routing_info.clone();
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("fixtures/incoming_receipts.json")).unwrap();
        let cases: Vec<_> = fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["node"]["attrs"]["type"] != "retry")
            .cloned()
            .collect();
        let expected: Vec<_> = cases.iter().flat_map(master_events).collect();
        let (listener, config) = listener().await;
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            assert_eq!(peer.payload.device, Some(7));
            assert_eq!(peer.routing, routing);
            peer.send(BinaryNode::new("success").attr("lid", "900:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            for case in cases {
                let mut incoming = node(&case["node"]);
                if incoming.attrs["from"].starts_with("100:") {
                    incoming
                        .attrs
                        .insert("from".into(), format!("{user}:2@s.whatsapp.net"));
                }
                peer.send(incoming.clone()).await;
                assert_eq!(
                    peer.read().await,
                    baileys_rs::receipts::acknowledgement(&incoming, None, None)
                );
            }
            done_tx.send(()).unwrap();
            let probe = peer.read().await;
            assert!(probe.child("probe").is_some());
            peer.result(&probe).await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        for expected in expected {
            loop {
                match events.recv().await.unwrap() {
                    Event::MessagesUpdated(updates) => {
                        assert_eq!(expected["name"], "messages.update");
                        let data = expected["data"].as_array().unwrap();
                        assert_eq!(updates.len(), data.len());
                        for (actual, expected) in updates.iter().zip(data) {
                            assert_eq!(actual.key.id.as_deref(), expected["key"]["id"].as_str());
                            assert_eq!(
                                actual.key.remote_jid.as_deref(),
                                expected["key"]["remoteJid"].as_str()
                            );
                            assert_eq!(
                                actual.status as i64,
                                expected["update"]["status"].as_i64().unwrap()
                            );
                        }
                        break;
                    }
                    // Online receipts are buffered and arrive as consolidated batches.
                    Event::MessageUpdates(updates) => {
                        assert_eq!(expected["name"], "messages.update");
                        let data = expected["data"].as_array().unwrap();
                        assert_eq!(updates.len(), data.len());
                        for (actual, expected) in updates.iter().zip(data) {
                            assert_eq!(actual.key.id.as_deref(), expected["key"]["id"].as_str());
                            assert_eq!(
                                actual.key.remote_jid.as_deref(),
                                expected["key"]["remoteJid"].as_str()
                            );
                            let update = actual.update_value();
                            assert_eq!(update["status"], expected["update"]["status"]);
                            assert!(update.get("messageTimestamp").is_none());
                        }
                        break;
                    }
                    Event::MessageReceiptsUpdated(updates) => {
                        assert_eq!(expected["name"], "message-receipt.update");
                        let data = expected["data"].as_array().unwrap();
                        assert_eq!(updates.len(), data.len());
                        for (actual, expected) in updates.iter().zip(data) {
                            let receipt = &expected["receipt"];
                            assert_eq!(actual.key.id.as_deref(), expected["key"]["id"].as_str());
                            if !receipt["userJid"].as_str().unwrap().starts_with("100@") {
                                assert_eq!(actual.user_jid, receipt["userJid"].as_str().unwrap());
                            }
                            for (time, name) in [
                                (actual.receipt_timestamp, "receiptTimestamp"),
                                (actual.read_timestamp, "readTimestamp"),
                                (actual.played_timestamp, "playedTimestamp"),
                            ] {
                                assert_eq!(
                                    time.filter(|t| t.is_finite()),
                                    receipt[name].as_f64(),
                                    "{name} {expected}"
                                );
                            }
                        }
                        break;
                    }
                    _ => {}
                }
            }
        }
        done_rx.await.unwrap();
        socket
            .query(
                BinaryNode::new("iq")
                    .attr("type", "get")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("probe")])),
                None,
            )
            .await
            .unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
fn encrypted_message(repo: &direct::Repository, me: &str, enc: &BinaryNode) -> proto::Message {
    let kind = if enc.attrs["type"] == "pkmsg" {
        direct::MessageType::PreKey
    } else {
        direct::MessageType::Signal
    };
    let Some(NodeContent::Bytes(ciphertext)) = &enc.content else {
        panic!()
    };
    let bytes = repo.decrypt(me, kind, ciphertext).unwrap();
    proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap()
}
#[tokio::test]
async fn automatic_retry_receipts_use_cached_and_async_messages_and_charge_each_id_once() {
    use std::sync::{Arc, Mutex};
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let creds = store.load_credentials().unwrap();
        let me = creds.me_id().unwrap().to_owned();
        let routing = creds.routing_info.clone();
        let bob_store = SqliteAuthStore::in_memory().unwrap();
        let bob = direct::Repository::new(bob_store.clone());
        let mut bob_creds = bob_store.load_credentials().unwrap();
        bob_creds.account = Some(Default::default());
        let (listener, mut config) = listener().await;
        let slot = Arc::new(Mutex::new(None::<Socket>));
        let lookup_slot = slot.clone();
        let lookups = Arc::new(Mutex::new(vec![]));
        let observed = lookups.clone();
        config.get_message = relay::MessageLookup::new(move |key| {
            let socket = lookup_slot.lock().unwrap().as_ref().unwrap().clone();
            let observed = observed.clone();
            async move {
                let id = key.id.clone().unwrap();
                observed.lock().unwrap().push(id.clone());
                socket
                    .query(
                        BinaryNode::new("iq").attr("type", "get").with_content(
                            NodeContent::Children(vec![
                                BinaryNode::new("lookup").attr("message", &id),
                            ]),
                        ),
                        None,
                    )
                    .await
                    .map_err(|e| relay::Error::Patch(e.to_string()))?;
                Ok(Some(proto::Message {
                    conversation: Some(format!("lookup {id}")),
                    ..Default::default()
                }))
            }
        });
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            assert_eq!(peer.payload.device, Some(7));
            assert_eq!(peer.routing, routing);
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let ready = peer.read().await;
            assert!(ready.child("ready").is_some());
            peer.result(&ready).await;
            // Upstream 7.2.1 (#3084): each id is charged once per receipt
            // against its own budget (5 by default). Upstream master (#3301,
            // 6543fed8): the count is about A alone, which is no longer resent
            // once it reaches WhatsApp Web's limit of 5, while B is resent until
            // its own budget is used up; D, listed behind the exhausted A, is
            // still resent. The listed ids carry a count of 1.
            for (attempt, (count, listed)) in [
                (2u64, "B"),
                (3, "B"),
                (4, "B"),
                (5, "B"),
                (6, "B"),
                (7, "B"),
                (7, "D"),
            ]
            .into_iter()
            .enumerate()
            {
                let key = KeyPair::generate().unwrap();
                let id = attempt as u32 + 1;
                bob_store
                    .set(&[KeyMutation::put(
                        id.to_string(),
                        KeyValue::PreKey(key.clone()),
                    )])
                    .unwrap();
                let incoming = BinaryNode::new("message")
                    .attr("id", "A")
                    .attr("from", "800@lid")
                    .attr("participant", "800:1@lid")
                    .attr("t", "1700000000");
                let mut receipt = baileys_rs::retry::request::receipt(
                    &incoming,
                    "A",
                    count,
                    &bob_creds,
                    Some((id, &key)),
                    None,
                )
                .unwrap();
                let from = receipt.attrs.shift_remove("to").unwrap();
                receipt.attrs.insert("from".into(), from);
                let Some(NodeContent::Children(children)) = &mut receipt.content else {
                    panic!()
                };
                children.insert(
                    0,
                    BinaryNode::new("list").with_content(NodeContent::Children(vec![
                        BinaryNode::new("item").attr("id", listed),
                    ])),
                );
                let ack = baileys_rs::receipts::acknowledgement(&receipt, None, None);
                peer.send(receipt).await;
                let resent = match attempt {
                    0..=2 => vec!["A", "B"],
                    3 | 4 => vec!["B"],
                    5 => vec![],
                    _ => vec!["D"],
                };
                // Upstream master #3651: the cached A stays cached after a
                // resend, for the other devices, so it is never looked up.
                for id in resent.iter().filter(|id| **id != "A") {
                    let query = peer.read().await;
                    assert_eq!(query.child("lookup").unwrap().attrs["message"], *id);
                    peer.result(&query).await;
                }
                for id in resent {
                    let sent = peer.read().await;
                    assert_eq!(sent.attrs["id"], id);
                    assert_eq!(sent.attrs["to"], "800:1@lid");
                    let expected_count = if id == "A" { count } else { 1 };
                    assert_eq!(
                        sent.child("enc").unwrap().attrs["count"],
                        expected_count.to_string()
                    );
                    let payload = encrypted_message(&bob, &me, sent.child("enc").unwrap());
                    let expected = if id == "A" {
                        "cached A".to_owned()
                    } else {
                        format!("lookup {id}")
                    };
                    assert_eq!(payload.conversation.as_deref(), Some(expected.as_str()));
                    // Upstream 7.2.1 (#3082): encrypted once, no fan-out copy.
                    assert!(sent.child("participants").is_none(), "{sent:?}");
                }
                assert_eq!(peer.read().await, ack);
            }
            done_tx.send(()).unwrap();
            let probe = peer.read().await;
            peer.result(&probe).await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        *slot.lock().unwrap() = Some(socket.clone());
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        socket
            .message_retry_manager()
            .unwrap()
            .add_recent_message(
                "800@lid",
                "A",
                proto::Message {
                    conversation: Some("cached A".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        socket
            .query(
                BinaryNode::new("iq")
                    .attr("type", "get")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("ready")])),
                None,
            )
            .await
            .unwrap();
        done_rx.await.unwrap();
        assert_eq!(
            socket
                .message_retry_manager()
                .unwrap()
                .statistics()
                .unwrap()
                .successful_retries,
            9
        );
        socket
            .query(
                BinaryNode::new("iq")
                    .attr("type", "get")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("probe")])),
                None,
            )
            .await
            .unwrap();
        assert_eq!(*lookups.lock().unwrap(), ["B", "B", "B", "B", "B", "D"]);
        assert!(
            socket
                .message_retry_manager()
                .unwrap()
                .get_recent_message("800@lid", "A")
                .unwrap()
                .is_some()
        );
        socket.close().await.unwrap();
        slot.lock().unwrap().take();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// Upstream 7.3.0 (42522182, 9cb5a16c): a retry receipt without a key bundle
/// fetches keys only when a message will be resent and no session is left,
/// and never with `reason="identity"`. A forced fetch for a message we no
/// longer have used up one of the requester's prekeys for a session that
/// never encrypts.
#[tokio::test]
async fn a_retry_receipt_without_a_key_bundle_fetches_keys_only_to_resend() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let creds = store.load_credentials().unwrap();
        let me = creds.me_id().unwrap().to_owned();
        let bob_store = SqliteAuthStore::in_memory().unwrap();
        let bob = direct::Repository::new(bob_store.clone());
        let mut bob_creds = bob_store.load_credentials().unwrap();
        bob_creds.account = Some(Default::default());
        let (listener, mut config) = listener().await;
        config.get_message = relay::MessageLookup::new(|key| async move {
            let id = key.id.unwrap();
            Ok((id != "Z").then(|| proto::Message {
                conversation: Some(format!("kept {id}")),
                ..Default::default()
            }))
        });
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let receipt = |id: &str, device: &str, count: u64, prekey: Option<(u32, &KeyPair)>| {
                let incoming = BinaryNode::new("message")
                    .attr("id", id)
                    .attr("from", "800@lid")
                    .attr("participant", device)
                    .attr("t", "1700000000");
                let mut receipt = baileys_rs::retry::request::receipt(
                    &incoming, id, count, &bob_creds, prekey, None,
                )
                .unwrap();
                let from = receipt.attrs.shift_remove("to").unwrap();
                receipt.attrs.insert("from".into(), from);
                receipt
            };
            // 1. With a key bundle: the session is built from it, no fetch.
            let key = KeyPair::generate().unwrap();
            bob_store
                .set(&[KeyMutation::put(
                    "1".to_string(),
                    KeyValue::PreKey(key.clone()),
                )])
                .unwrap();
            let first = receipt("B", "800:1@lid", 1, Some((1, &key)));
            peer.send(first.clone()).await;
            let sent = peer.read().await;
            assert_eq!(sent.tag, "message", "{sent:?}");
            assert!(sent.child("participants").is_none(), "{sent:?}");
            assert_eq!(
                encrypted_message(&bob, &me, sent.child("enc").unwrap()).conversation,
                Some("kept B".into())
            );
            assert_eq!(
                peer.read().await,
                baileys_rs::receipts::acknowledgement(&first, None, None)
            );
            // 2. Nothing to resend: no key fetch, just the ack. A second
            // retry would also recreate the session if a message were resent;
            // with none, the working session stays (step 3 needs no fetch).
            let gone = receipt("Z", "800:1@lid", 2, None);
            peer.send(gone.clone()).await;
            assert_eq!(
                peer.read().await,
                baileys_rs::receipts::acknowledgement(&gone, None, None)
            );
            // Nor for a device without a session.
            let gone = receipt("Z", "800:3@lid", 1, None);
            peer.send(gone.clone()).await;
            assert_eq!(
                peer.read().await,
                baileys_rs::receipts::acknowledgement(&gone, None, None)
            );
            // 3. A message and a session: resent at once, no forced fetch.
            let again = receipt("B", "800:1@lid", 1, None);
            peer.send(again.clone()).await;
            let sent = peer.read().await;
            assert_eq!(sent.tag, "message", "{sent:?}");
            assert_eq!(sent.attrs["id"], "B");
            assert!(sent.child("participants").is_none(), "{sent:?}");
            assert_eq!(
                peer.read().await,
                baileys_rs::receipts::acknowledgement(&again, None, None)
            );
            // 4. A message but no session for this device: one plain fetch,
            // also when another id of the receipt is gone.
            let mut other = receipt("C", "800:2@lid", 1, None);
            let Some(NodeContent::Children(children)) = &mut other.content else {
                panic!()
            };
            children.insert(
                0,
                BinaryNode::new("list").with_content(NodeContent::Children(vec![
                    BinaryNode::new("item").attr("id", "Z"),
                ])),
            );
            peer.send(other.clone()).await;
            let query = peer.read().await;
            assert_eq!(query.attrs["xmlns"], "encrypt", "{query:?}");
            let users = query.child("key").unwrap().all_children();
            assert_eq!(users.len(), 1);
            assert_eq!(users[0].attrs["jid"], "800:2@lid");
            assert!(!users[0].attrs.contains_key("reason"), "{query:?}");
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &query.attrs["id"])
                    .attr("type", "error")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("error").attr("code", "406"),
                    ])),
            )
            .await;
            assert_eq!(
                peer.read().await,
                baileys_rs::receipts::acknowledgement(&other, None, None)
            );
            // 5. A second retry that resends B (Z is gone) recreates the
            // session: one plain fetch, answered with Bob's keys, then B goes
            // out as a pre-key message.
            let mut recreate = receipt("B", "800:1@lid", 2, None);
            let Some(NodeContent::Children(children)) = &mut recreate.content else {
                panic!()
            };
            children.insert(
                0,
                BinaryNode::new("list").with_content(NodeContent::Children(vec![
                    BinaryNode::new("item").attr("id", "Z"),
                ])),
            );
            peer.send(recreate.clone()).await;
            let query = peer.read().await;
            assert_eq!(query.attrs["xmlns"], "encrypt", "{query:?}");
            let users = query.child("key").unwrap().all_children();
            assert_eq!(users.len(), 1);
            assert_eq!(users[0].attrs["jid"], "800:1@lid");
            assert!(!users[0].attrs.contains_key("reason"), "{query:?}");
            let buffer = |tag: &str, bytes: Vec<u8>| {
                BinaryNode::new(tag).with_content(NodeContent::Bytes(bytes))
            };
            let signed = &bob_creds.signed_pre_key;
            let user = BinaryNode::new("user")
                .attr("jid", "800:1@lid")
                .with_content(NodeContent::Children(vec![
                    buffer(
                        "registration",
                        u32::from(bob_creds.registration_id).to_be_bytes().to_vec(),
                    ),
                    buffer(
                        "identity",
                        baileys_rs::crypto::signal_public_key(
                            &bob_creds.signed_identity_key.public,
                        )
                        .unwrap()[1..]
                            .to_vec(),
                    ),
                    BinaryNode::new("skey").with_content(NodeContent::Children(vec![
                        buffer("id", signed.key_id.to_be_bytes()[1..].to_vec()),
                        buffer(
                            "value",
                            baileys_rs::crypto::signal_public_key(&signed.key_pair.public).unwrap()
                                [1..]
                                .to_vec(),
                        ),
                        buffer("signature", signed.signature.clone()),
                    ])),
                ]));
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &query.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("list").with_content(NodeContent::Children(vec![user])),
                    ])),
            )
            .await;
            let sent = peer.read().await;
            assert_eq!(sent.tag, "message", "{sent:?}");
            assert_eq!(sent.attrs["id"], "B");
            assert!(sent.child("participants").is_none(), "{sent:?}");
            let enc = sent.child("enc").unwrap();
            assert_eq!(enc.attrs["type"], "pkmsg");
            assert_eq!(
                encrypted_message(&bob, &me, enc).conversation,
                Some("kept B".into())
            );
            assert_eq!(
                peer.read().await,
                baileys_rs::receipts::acknowledgement(&recreate, None, None)
            );
            // 6. A primary phone's request (device 0): resent to that device
            // only, as a retry, not as a new send to every device (upstream
            // 7.3.0, 9cb5a16c). Its session is fetched first.
            let phone = receipt("B", "800@lid", 1, None);
            peer.send(phone.clone()).await;
            let query = peer.read().await;
            assert_eq!(query.attrs["xmlns"], "encrypt", "{query:?}");
            let users = query.child("key").unwrap().all_children();
            assert_eq!(users[0].attrs["jid"], "800@lid");
            peer.send(bundle_reply(&query, &bob_creds, "800@lid")).await;
            let sent = peer.read().await;
            assert_eq!(sent.tag, "message", "{sent:?}");
            assert_eq!(sent.attrs["to"], "800@lid");
            assert!(sent.child("participants").is_none(), "{sent:?}");
            let encs = sent.children("enc").collect::<Vec<_>>();
            assert_eq!(encs.len(), 1, "{sent:?}");
            assert_eq!(encs[0].attrs["count"], "1");
            assert_eq!(
                peer.read().await,
                baileys_rs::receipts::acknowledgement(&phone, None, None)
            );
            done_tx.send(()).unwrap();
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        done_rx.await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// The server's answer to a pre-key fetch, with `creds`' signed pre-key.
fn bundle_reply(query: &BinaryNode, creds: &Credentials, jid: &str) -> BinaryNode {
    let buffer =
        |tag: &str, bytes: Vec<u8>| BinaryNode::new(tag).with_content(NodeContent::Bytes(bytes));
    let signed = &creds.signed_pre_key;
    let key = |k: &[u8; 32]| baileys_rs::crypto::signal_public_key(k).unwrap()[1..].to_vec();
    let user = BinaryNode::new("user")
        .attr("jid", jid)
        .with_content(NodeContent::Children(vec![
            buffer(
                "registration",
                u32::from(creds.registration_id).to_be_bytes().to_vec(),
            ),
            buffer("identity", key(&creds.signed_identity_key.public)),
            BinaryNode::new("skey").with_content(NodeContent::Children(vec![
                buffer("id", signed.key_id.to_be_bytes()[1..].to_vec()),
                buffer("value", key(&signed.key_pair.public)),
                buffer("signature", signed.signature.clone()),
            ])),
        ]));
    BinaryNode::new("iq")
        .attr("id", &query.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("list").with_content(NodeContent::Children(vec![user])),
        ]))
}
/// Upstream 7.2.1 (#3082): a resend is encrypted once, for the device that
/// asked, after making sure it has a session (WAWebHandleRetryRequest).
#[tokio::test]
async fn a_resend_to_a_device_without_a_session_fetches_it_and_encrypts_once() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let me = store
            .load_credentials()
            .unwrap()
            .me_id()
            .unwrap()
            .to_owned();
        let bob_store = SqliteAuthStore::in_memory().unwrap();
        let bob = direct::Repository::new(bob_store.clone());
        let bob_creds = bob_store.load_credentials().unwrap();
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let query = peer.read().await;
            assert_eq!(query.attrs["xmlns"], "encrypt", "{query:?}");
            let users = query.child("key").unwrap().all_children();
            assert_eq!(users.len(), 1);
            assert_eq!(users[0].attrs["jid"], "800:5@lid");
            assert!(!users[0].attrs.contains_key("reason"), "{query:?}");
            peer.send(bundle_reply(&query, &bob_creds, "800:5@lid"))
                .await;
            let sent = peer.read().await;
            assert_eq!(sent.attrs["id"], "AGAIN");
            assert_eq!(sent.attrs["device_fanout"], "false");
            assert!(sent.child("participants").is_none(), "{sent:?}");
            let encs = sent.children("enc").collect::<Vec<_>>();
            assert_eq!(encs.len(), 1, "{sent:?}");
            assert_eq!(encs[0].attrs["type"], "pkmsg");
            assert_eq!(encs[0].attrs["count"], "3");
            assert_eq!(
                encrypted_message(&bob, &me, encs[0]).conversation,
                Some("again".into())
            );
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut options = baileys_rs::socket::RelayOptions {
            message_id: Some("AGAIN".into()),
            ..Default::default()
        };
        options.stanza.retry = Some(relay::Retry {
            jid: "800:5@lid".into(),
            count: 3,
        });
        socket
            .relay_message(
                "800@lid",
                proto::Message {
                    conversation: Some("again".into()),
                    ..Default::default()
                },
                options,
            )
            .await
            .unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// Upstream 7.3.0 (d06534ee, 39e1ebd7): a group retry forgets the sender key
/// for the requesting device only, found under its LID or phone number with
/// the same address type and device. With no mapping, the whole group gets
/// the key again.
#[tokio::test]
async fn a_group_retry_forgets_the_sender_key_for_the_requesting_device_only() {
    use std::collections::BTreeMap;
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let bob_store = SqliteAuthStore::in_memory().unwrap();
        let mut bob_creds = bob_store.load_credentials().unwrap();
        bob_creds.account = Some(Default::default());
        direct::Repository::new(store.clone())
            .lid_mapping()
            .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                pn: "555@s.whatsapp.net".into(),
                lid: "800@lid".into(),
            }])
            .unwrap();
        let memory: BTreeMap<String, bool> = [
            "800@lid",
            "800:1@lid",
            "800:2@lid",
            "800:1@s.whatsapp.net",
            "900:1@lid",
        ]
        .into_iter()
        .map(|jid| (jid.to_owned(), true))
        .collect();
        let seed = |memory: &BTreeMap<String, bool>| {
            store
                .set(&[KeyMutation::put(
                    "group@g.us",
                    KeyValue::SenderKeyMemory(memory.clone()),
                )])
                .unwrap()
        };
        let read = {
            let store = store.clone();
            move || match store
                .get(KeyCategory::SenderKeyMemory, &["group@g.us".into()])
                .unwrap()
                .remove("group@g.us")
            {
                // the devices that hold the key: since upstream v7.4.0
                // (f041281633) one that asked stays listed with `false`
                Some(KeyValue::SenderKeyMemory(memory)) => Some(
                    memory
                        .into_iter()
                        .filter(|(_, has)| *has)
                        .map(|(jid, _)| jid)
                        .collect::<Vec<_>>(),
                ),
                None => None,
                _ => panic!(),
            }
        };
        seed(&memory);
        let (listener, config) = listener().await;
        let (step_tx, mut step_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let (next_tx, mut next_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            for device in [
                "800:1@lid",
                "555:2@s.whatsapp.net",
                "777:1@lid",
                "900:3@lid",
                "800@lid",
            ] {
                let incoming = BinaryNode::new("message")
                    .attr("id", "GONE")
                    .attr("from", "group@g.us")
                    .attr("participant", device)
                    .attr("t", "1700000000");
                let mut receipt = baileys_rs::retry::request::receipt(
                    &incoming, "GONE", 1, &bob_creds, None, None,
                )
                .unwrap();
                receipt.attrs.shift_remove("to");
                receipt.attrs.insert("from".into(), "group@g.us".into());
                receipt.attrs.insert("participant".into(), device.into());
                peer.send(receipt.clone()).await;
                let ack = peer.read().await;
                assert_eq!(ack.tag, "ack", "{ack:?}");
                step_tx.send(()).unwrap();
                next_rx.recv().await.unwrap();
            }
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let expected: [Option<&[&str]>; 5] = [
            // By LID: only that device.
            Some(&["800:1@s.whatsapp.net", "800:2@lid", "800@lid", "900:1@lid"]),
            // By phone number: found under its LID (800:2), same device.
            Some(&["800:1@s.whatsapp.net", "800@lid", "900:1@lid"]),
            // No mapping and not listed: everyone gets the key again, and
            // stays listed with `false`.
            Some(&[]),
            // Mapped (after reseeding) but not listed: nothing changes.
            Some(&[
                "800:1@lid",
                "800:1@s.whatsapp.net",
                "800:2@lid",
                "800@lid",
                "900:1@lid",
            ]),
            // A primary phone is device 0.
            Some(&[
                "800:1@lid",
                "800:1@s.whatsapp.net",
                "800:2@lid",
                "900:1@lid",
            ]),
        ];
        for (step, expected) in expected.into_iter().enumerate() {
            step_rx.recv().await.unwrap();
            assert_eq!(
                read(),
                expected.map(|e| e.iter().map(|s| s.to_string()).collect::<Vec<_>>()),
                "step {step}"
            );
            if step == 2 {
                seed(&memory);
                direct::Repository::new(store.clone())
                    .lid_mapping()
                    .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                        pn: "333@s.whatsapp.net".into(),
                        lid: "900@lid".into(),
                    }])
                    .unwrap();
            }
            if step == 3 {
                seed(&memory);
            }
            next_tx.send(()).unwrap();
        }
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master #3305 (WAWebProcessRetryKeyBundle): the key bundle of an
/// offline retry receipt may be stale after a reinstall, so it is only used
/// over a session of the same registration; a session of another one is
/// deleted instead. An online receipt's bundle is used as before.
#[tokio::test]
async fn an_offline_retry_bundle_is_used_only_over_a_matching_session() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let creds = store.load_credentials().unwrap();
        let routing = creds.routing_info.clone();
        let sending = direct::Repository::new(store.clone());
        let bob_store = SqliteAuthStore::in_memory().unwrap();
        let mut bob_creds = bob_store.load_credentials().unwrap();
        bob_creds.account = Some(Default::default());
        let other = SqliteAuthStore::in_memory()
            .unwrap()
            .load_credentials()
            .unwrap();
        let bundle_of = |c: &Credentials| direct::Bundle {
            registration_id: c.registration_id.into(),
            identity: baileys_rs::crypto::signal_public_key(&c.signed_identity_key.public)
                .unwrap()
                .to_vec(),
            signed: direct::PublicPreKey {
                id: c.signed_pre_key.key_id,
                public: baileys_rs::crypto::signal_public_key(&c.signed_pre_key.key_pair.public)
                    .unwrap()
                    .to_vec(),
            },
            signature: c.signed_pre_key.signature.clone(),
            pre_key: None,
        };
        assert_ne!(other.registration_id, bob_creds.registration_id);
        let (listener, config) = listener().await;
        let (step_tx, mut step_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let (go_tx, mut go_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            assert_eq!(peer.routing, routing);
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            for (n, offline) in [true, true, false].into_iter().enumerate() {
                go_rx.recv().await.unwrap();
                let key = KeyPair::generate().unwrap();
                let incoming = BinaryNode::new("message")
                    .attr("id", format!("M{n}"))
                    .attr("from", "800@lid")
                    .attr("participant", "800:1@lid")
                    .attr("t", "1700000000");
                let mut receipt = baileys_rs::retry::request::receipt(
                    &incoming,
                    &format!("M{n}"),
                    2,
                    &bob_creds,
                    Some((n as u32 + 1, &key)),
                    None,
                )
                .unwrap();
                let from = receipt.attrs.shift_remove("to").unwrap();
                receipt.attrs.insert("from".into(), from);
                if offline {
                    receipt.attrs.insert("offline".into(), "1".into());
                }
                let ack = baileys_rs::receipts::acknowledgement(&receipt, None, None);
                peer.send(receipt).await;
                assert_eq!(peer.read().await, ack);
                step_tx.send(()).unwrap();
            }
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        // No session: the offline bundle is skipped.
        go_tx.send(()).unwrap();
        step_rx.recv().await.unwrap();
        assert!(!sending.validate_session("800:1@lid").unwrap());
        // A session of another registration: deleted, not replaced.
        sending
            .inject_session("800:1@lid", &bundle_of(&other))
            .unwrap();
        go_tx.send(()).unwrap();
        step_rx.recv().await.unwrap();
        assert!(!sending.validate_session("800:1@lid").unwrap());
        // Online: the bundle makes the session.
        go_tx.send(()).unwrap();
        step_rx.recv().await.unwrap();
        assert!(sending.validate_session("800:1@lid").unwrap());
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master #3305: without the retry manager, a third request for one
/// message that still finds the session of the second is answered with a
/// fresh session, as it is with the manager.
#[tokio::test]
async fn a_repeated_base_key_is_caught_without_the_retry_manager() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let sending = direct::Repository::new(store.clone());
        let bob_store = SqliteAuthStore::in_memory().unwrap();
        let mut bob_creds = bob_store.load_credentials().unwrap();
        bob_creds.account = Some(Default::default());
        let c = &bob_creds;
        let bundle = direct::Bundle {
            registration_id: c.registration_id.into(),
            identity: baileys_rs::crypto::signal_public_key(&c.signed_identity_key.public)
                .unwrap()
                .to_vec(),
            signed: direct::PublicPreKey {
                id: c.signed_pre_key.key_id,
                public: baileys_rs::crypto::signal_public_key(&c.signed_pre_key.key_pair.public)
                    .unwrap()
                    .to_vec(),
            },
            signature: c.signed_pre_key.signature.clone(),
            pre_key: None,
        };
        sending.inject_session("800:1@lid", &bundle).unwrap();
        let (listener, mut config) = listener().await;
        config.enable_recent_message_cache = false;
        let (step_tx, mut step_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let (go_tx, mut go_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            for count in [2, 3] {
                go_rx.recv().await.unwrap();
                let incoming = BinaryNode::new("message")
                    .attr("id", "A")
                    .attr("from", "800@lid")
                    .attr("participant", "800:1@lid")
                    .attr("t", "1700000000");
                let mut receipt = baileys_rs::retry::request::receipt(
                    &incoming, "A", count, &bob_creds, None, None,
                )
                .unwrap();
                let from = receipt.attrs.shift_remove("to").unwrap();
                receipt.attrs.insert("from".into(), from);
                let ack = baileys_rs::receipts::acknowledgement(&receipt, None, None);
                peer.send(receipt).await;
                assert_eq!(peer.read().await, ack);
                step_tx.send(()).unwrap();
            }
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        assert!(socket.message_retry_manager().is_none());
        go_tx.send(()).unwrap();
        step_rx.recv().await.unwrap();
        assert!(sending.validate_session("800:1@lid").unwrap());
        go_tx.send(()).unwrap();
        step_rx.recv().await.unwrap();
        assert!(!sending.validate_session("800:1@lid").unwrap());
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// Upstream master #3593: a first retry whose `<retry>` says the device can't
/// use its session (here `SignalErrorBadMac`) gets that device new keys at
/// once, without `reason="identity"`, and the resend goes out on the new
/// session; a second such first retry within the hour doesn't ask again.
#[tokio::test]
async fn a_first_retry_that_says_the_session_is_unusable_replaces_it_once() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let creds = store.load_credentials().unwrap();
        let me = creds.me_id().unwrap().to_owned();
        let bob_store = SqliteAuthStore::in_memory().unwrap();
        let bob = direct::Repository::new(bob_store.clone());
        let mut bob_creds = bob_store.load_credentials().unwrap();
        bob_creds.account = Some(Default::default());
        let (listener, mut config) = listener().await;
        config.get_message = relay::MessageLookup::new(|key| async move {
            Ok(Some(proto::Message {
                conversation: Some(format!("kept {}", key.id.unwrap())),
                ..Default::default()
            }))
        });
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let receipt = |id: &str,
                           prekey: Option<(u32, &KeyPair)>,
                           reason: Option<baileys_rs::retry::Reason>| {
                let incoming = BinaryNode::new("message")
                    .attr("id", id)
                    .attr("from", "800@lid")
                    .attr("participant", "800:1@lid")
                    .attr("t", "1700000000");
                let mut receipt = baileys_rs::retry::request::receipt(
                    &incoming, id, 1, &bob_creds, prekey, reason,
                )
                .unwrap();
                let from = receipt.attrs.shift_remove("to").unwrap();
                receipt.attrs.insert("from".into(), from);
                receipt
            };
            // A session with the device, from a key bundle.
            let key = KeyPair::generate().unwrap();
            bob_store
                .set(&[KeyMutation::put(
                    "1".to_string(),
                    KeyValue::PreKey(key.clone()),
                )])
                .unwrap();
            let first = receipt("A", Some((1, &key)), None);
            peer.send(first.clone()).await;
            let sent = peer.read().await;
            assert_eq!(sent.tag, "message", "{sent:?}");
            encrypted_message(&bob, &me, sent.child("enc").unwrap());
            peer.read().await;
            // A first retry saying the session is broken: new keys at once.
            let broken = receipt(
                "B",
                None,
                Some(baileys_rs::retry::Reason::SignalErrorBadMac),
            );
            peer.send(broken.clone()).await;
            let query = peer.read().await;
            assert_eq!(query.attrs["xmlns"], "encrypt", "{query:?}");
            let users = query.child("key").unwrap().all_children();
            assert_eq!(users.len(), 1);
            assert_eq!(users[0].attrs["jid"], "800:1@lid");
            assert!(!users[0].attrs.contains_key("reason"), "{query:?}");
            peer.send(bundle_reply(&query, &bob_creds, "800:1@lid"))
                .await;
            let sent = peer.read().await;
            assert_eq!(sent.tag, "message", "{sent:?}");
            assert_eq!(sent.attrs["id"], "B");
            let enc = sent.child("enc").unwrap();
            assert_eq!(enc.attrs["type"], "pkmsg");
            assert_eq!(
                encrypted_message(&bob, &me, enc).conversation,
                Some("kept B".into())
            );
            assert_eq!(
                peer.read().await,
                baileys_rs::receipts::acknowledgement(&broken, None, None)
            );
            // The same again within the hour: no new keys, resent at once.
            let again = receipt(
                "C",
                None,
                Some(baileys_rs::retry::Reason::SignalErrorBadMac),
            );
            peer.send(again.clone()).await;
            let sent = peer.read().await;
            assert_eq!(sent.tag, "message", "{sent:?}");
            assert_eq!(sent.attrs["id"], "C");
            peer.read().await;
            done_tx.send(()).unwrap();
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        done_rx.await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// Upstream master #3651: a retry receipt from a contact's hosted device
/// names that device as the chat; the resend is looked up under the plain
/// chat the message was sent to, and goes to the device that asked. The
/// message stays cached after it, for the contact's other devices; a hosted
/// device of someone else finds nothing.
#[tokio::test]
async fn a_retry_from_a_contacts_hosted_device_finds_the_message() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let creds = store.load_credentials().unwrap();
        let me = creds.me_id().unwrap().to_owned();
        let bob_store = SqliteAuthStore::in_memory().unwrap();
        let bob = direct::Repository::new(bob_store.clone());
        let mut bob_creds = bob_store.load_credentials().unwrap();
        bob_creds.account = Some(Default::default());
        let (listener, mut config) = listener().await;
        config.get_message = relay::MessageLookup::new(|_| async { Ok(None) });
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            ready_rx.await.unwrap();
            let receipt = |from: &str, pre_key: u32| {
                let key = KeyPair::generate().unwrap();
                bob_store
                    .set(&[KeyMutation::put(
                        pre_key.to_string(),
                        KeyValue::PreKey(key.clone()),
                    )])
                    .unwrap();
                let incoming = BinaryNode::new("message")
                    .attr("id", "A")
                    .attr("from", from)
                    .attr("t", "1700000000");
                let mut receipt = baileys_rs::retry::request::receipt(
                    &incoming,
                    "A",
                    1,
                    &bob_creds,
                    Some((pre_key, &key)),
                    None,
                )
                .unwrap();
                let from = receipt.attrs.shift_remove("to").unwrap();
                receipt.attrs.insert("from".into(), from);
                receipt
            };
            let asked = receipt("800:99@hosted.lid", 1);
            peer.send(asked.clone()).await;
            let sent = peer.read().await;
            assert_eq!(sent.tag, "message", "{sent:?}");
            assert_eq!(sent.attrs["id"], "A");
            assert_eq!(sent.attrs["to"], "800:99@hosted.lid");
            assert_eq!(
                encrypted_message(&bob, &me, sent.child("enc").unwrap()).conversation,
                Some("cached A".into())
            );
            assert_eq!(
                peer.read().await,
                baileys_rs::receipts::acknowledgement(&asked, None, None)
            );
            // Someone else's hosted device: nothing to resend, just the ack.
            let other = receipt("900:99@hosted.lid", 2);
            peer.send(other.clone()).await;
            assert_eq!(
                peer.read().await,
                baileys_rs::receipts::acknowledgement(&other, None, None)
            );
            done_tx.send(()).unwrap();
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        socket
            .message_retry_manager()
            .unwrap()
            .add_recent_message(
                "800@lid",
                "A",
                proto::Message {
                    conversation: Some("cached A".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        ready_tx.send(()).unwrap();
        done_rx.await.unwrap();
        assert!(
            socket
                .message_retry_manager()
                .unwrap()
                .get_recent_message("800@lid", "A")
                .unwrap()
                .is_some()
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
