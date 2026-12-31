#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    jid, messages, proto, relay,
    signal::{self, direct, group},
    socket::{Config, RelayOptions, ServerProps, Socket},
};
use prost::Message as _;
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};
fn hex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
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
fn receiver() -> (SqliteAuthStore, direct::Repository, direct::Bundle) {
    let store = SqliteAuthStore::in_memory().unwrap();
    let c = store.load_credentials().unwrap();
    let bundle = direct::Bundle {
        registration_id: c.registration_id.into(),
        identity: crypto::signal_public_key(&c.signed_identity_key.public)
            .unwrap()
            .to_vec(),
        signed: direct::PublicPreKey {
            id: c.signed_pre_key.key_id,
            public: crypto::signal_public_key(&c.signed_pre_key.key_pair.public)
                .unwrap()
                .to_vec(),
        },
        signature: c.signed_pre_key.signature.clone(),
        pre_key: None,
    };
    (store.clone(), direct::Repository::new(store), bundle)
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
        connect_timeout: Duration::from_secs(2),
        query_timeout: Duration::from_secs(2),
        initialize_session: false,
        ..Default::default()
    };
    (listener, config)
}
fn options(id: &str) -> RelayOptions {
    RelayOptions {
        message_id: Some(id.into()),
        ..Default::default()
    }
}
fn plaintext(repo: &direct::Repository, me: &str, enc: &BinaryNode) -> proto::Message {
    let kind = if enc.attrs["type"] == "pkmsg" {
        direct::MessageType::PreKey
    } else {
        direct::MessageType::Signal
    };
    let Some(NodeContent::Bytes(bytes)) = &enc.content else {
        panic!("missing bytes")
    };
    let bytes = repo.decrypt(me, kind, bytes).unwrap();
    proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap()
}
fn group_query_result(request: &BinaryNode) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("group")
                .attr("id", "group")
                .attr("subject", "Synthetic")
                .attr("addressing_mode", "lid")
                .attr("creation", "0")
                .attr("s_t", "0")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("participant").attr("jid", "800@lid"),
                    BinaryNode::new("ephemeral").attr("expiration", "60"),
                ])),
        ]))
}

#[tokio::test]
async fn relay_discovers_devices_encrypts_direct_group_status_retry_and_peer_and_issues_tokens() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let me = store
            .load_credentials()
            .unwrap()
            .me_id()
            .unwrap()
            .to_owned();
        let me_lid = "987654:7@lid";
        let (bob_store, bob, bob_bundle) = receiver();
        let (_, own, own_bundle) = receiver();
        let (_, phone, phone_bundle) = receiver();
        let sending = direct::Repository::new(store.clone());
        sending
            .lid_mapping()
            .store_mappings(&[signal::mapping::Mapping {
                pn: "200@s.whatsapp.net".into(),
                lid: "800@lid".into(),
            }])
            .unwrap();
        sending.inject_session("800:1@lid", &bob_bundle).unwrap();
        sending.inject_session("987654:2@lid", &own_bundle).unwrap();
        sending.inject_session("987654@lid", &phone_bundle).unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        store
            .set(&[KeyMutation::put(
                "800@lid",
                KeyValue::Tctoken(TcToken {
                    token: vec![5, 6],
                    timestamp: Some(now.into()),
                    ..Default::default()
                }),
            )])
            .unwrap();
        let (listener, mut config) = listener().await;
        let patch_calls = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
        let observed = patch_calls.clone();
        config.patch_message_before_sending =
            relay::MessagePatch::new(move |message, recipients| {
                observed
                    .lock()
                    .unwrap()
                    .push(recipients.map(<[String]>::to_vec));
                if recipients == Some(["800@lid".to_owned()].as_slice()) {
                    let mut reporting = message.clone();
                    reporting
                        .message_context_info
                        .get_or_insert_with(Default::default)
                        .message_secret = Some(vec![3; 32]);
                    return Ok(relay::Patch::PerRecipient(vec![relay::PatchedMessage {
                        recipient_jid: Some("800@lid".into()),
                        message: reporting,
                    }]));
                }
                Ok(relay::Patch::Shared(Box::new(message.clone())))
            });
        let content = proto::Message {
            conversation: Some("Network relay".into()),
            ..Default::default()
        };
        let expected = content.clone();
        let routing = store.load_credentials().unwrap().routing_info.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            assert_eq!(
                peer.payload.username,
                Some(jid::Jid::parse(&me).unwrap().user.parse::<u64>().unwrap())
            );
            assert_eq!(peer.payload.device, Some(7));
            assert_eq!(peer.routing, routing);
            peer.send(BinaryNode::new("success").attr("lid", me_lid))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let discovery = peer.read().await;
            let usync = discovery.child("usync").unwrap();
            assert_eq!(usync.attrs["context"], "message");
            let ids = usync
                .child("list")
                .unwrap()
                .all_children()
                .iter()
                .map(|u| u.attrs["jid"].as_str())
                .collect::<Vec<_>>();
            assert_eq!(ids, ["987654@lid", "800@lid"]);
            let devices = |jid: &str, ids: &[u16]| {
                BinaryNode::new("user")
                    .attr("jid", jid)
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("devices").with_content(NodeContent::Children(vec![
                            BinaryNode::new("device-list").with_content(NodeContent::Children(
                                ids.iter()
                                    .map(|id| {
                                        BinaryNode::new("device")
                                            .attr("id", id.to_string())
                                            .attr("key-index", "1")
                                    })
                                    .collect(),
                            )),
                        ])),
                    ]))
            };
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &discovery.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("usync").with_content(NodeContent::Children(vec![
                            BinaryNode::new("list").with_content(NodeContent::Children(vec![
                                devices("987654@lid", &[7, 2]),
                                devices("800@lid", &[1]),
                            ])),
                        ])),
                    ])),
            )
            .await;
            let direct = peer.read().await;
            assert_eq!(direct.attrs["id"], "DIRECT");
            assert_eq!(direct.attrs["to"], "800@lid");
            assert!(direct.child("reporting").is_none());
            assert_eq!(direct.child_buffer("tctoken"), Some([5, 6].as_slice()));
            let participants = direct.child("participants").unwrap().all_children();
            assert_eq!(participants.len(), 2);
            assert_eq!(participants[0].attrs["jid"], "987654:2@lid");
            assert_eq!(
                plaintext(&own, &me, participants[0].child("enc").unwrap()),
                relay::device_sent_message("800@lid", &expected)
            );
            assert_eq!(
                plaintext(&bob, &me, participants[1].child("enc").unwrap()),
                expected
            );
            let issuance = peer.read().await;
            assert_eq!(issuance.attrs["xmlns"], "privacy");
            let token = issuance.child("tokens").unwrap().child("token").unwrap();
            assert_eq!(token.attrs["jid"], "200@s.whatsapp.net");
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &issuance.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("tokens").with_content(NodeContent::Children(vec![
                            BinaryNode::new("token")
                                .attr("jid", "200@s.whatsapp.net")
                                .attr("t", &token.attrs["t"])
                                .attr("type", "trusted_contact")
                                .with_content(NodeContent::Bytes(vec![7, 8])),
                        ])),
                    ])),
            )
            .await;
            let repeat = peer.read().await;
            assert_eq!(repeat.attrs["id"], "DIRECT2");
            assert_eq!(repeat.child_buffer("tctoken"), Some([7, 8].as_slice()));
            let participants = repeat.child("participants").unwrap().all_children();
            assert_eq!(
                plaintext(&own, &me, participants[0].child("enc").unwrap()),
                relay::device_sent_message("800@lid", &expected)
            );
            assert_eq!(
                plaintext(&bob, &me, participants[1].child("enc").unwrap()),
                expected
            );
            let groups = group::Repository::new(bob_store);
            let group_sender = signal::SenderKeyName::new("group@g.us", me_lid).unwrap();
            for id in ["GROUP1", "GROUP2"] {
                let query = peer.read().await;
                assert_eq!(query.attrs["xmlns"], "w:g2");
                peer.send(group_query_result(&query)).await;
                let stanza = peer.read().await;
                assert_eq!(stanza.attrs["id"], id);
                assert_eq!(stanza.attrs["addressing_mode"], "lid");
                assert_eq!(stanza.attrs["expiration"], "60");
                assert!(stanza.child("tctoken").is_none());
                if id == "GROUP1" {
                    let distribution = plaintext(
                        &bob,
                        &me,
                        stanza.child("participants").unwrap().all_children()[0]
                            .child("enc")
                            .unwrap(),
                    )
                    .sender_key_distribution_message
                    .unwrap();
                    groups
                        .process_distribution(
                            &group_sender,
                            distribution
                                .axolotl_sender_key_distribution_message
                                .as_deref()
                                .unwrap(),
                        )
                        .unwrap();
                } else {
                    assert!(stanza.child("participants").is_none());
                }
                let bytes = groups
                    .decrypt(&group_sender, stanza.child_buffer("enc").unwrap())
                    .unwrap();
                assert_eq!(
                    proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap(),
                    expected
                );
            }
            let status = peer.read().await;
            assert_eq!(status.attrs["id"], "STATUS");
            let name = signal::SenderKeyName::new(jid::STORIES_JID, me_lid).unwrap();
            let distribution = plaintext(
                &bob,
                &me,
                status.child("participants").unwrap().all_children()[0]
                    .child("enc")
                    .unwrap(),
            )
            .sender_key_distribution_message
            .unwrap();
            groups
                .process_distribution(
                    &name,
                    distribution
                        .axolotl_sender_key_distribution_message
                        .as_deref()
                        .unwrap(),
                )
                .unwrap();
            let bytes = groups
                .decrypt(&name, status.child_buffer("enc").unwrap())
                .unwrap();
            assert_eq!(
                proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap(),
                expected
            );
            let retry = peer.read().await;
            assert_eq!(retry.attrs["id"], "RETRY");
            assert_eq!(retry.attrs["to"], "group@g.us");
            assert_eq!(retry.attrs["participant"], "800:1@lid");
            assert_eq!(retry.child("enc").unwrap().attrs["count"], "2");
            let payload = plaintext(&bob, &me, retry.child("enc").unwrap());
            assert!(payload.sender_key_distribution_message.is_some());
            assert_eq!(payload.conversation, expected.conversation);
            assert!(retry.child("participants").is_none(), "{retry:?}");
            assert!(retry.child("device-identity").is_some());
            let peer_message = peer.read().await;
            assert_eq!(peer_message.attrs["category"], "peer");
            assert!(peer_message.child("participants").is_none());
            assert!(peer_message.child("tctoken").is_none());
            let payload = plaintext(&phone, &me, peer_message.child("enc").unwrap());
            // Upstream 7.3.0 (6d0b4a92): a peer message reaches the phone unwrapped.
            assert!(payload.device_sent_message.is_none(), "{payload:?}");
            assert!(payload.protocol_message.is_some());
            // A member label is an ordinary group relay with one extra stanza child.
            let query = peer.read().await;
            assert_eq!(query.attrs["xmlns"], "w:g2");
            peer.send(group_query_result(&query)).await;
            let label = peer.read().await;
            assert_eq!(label.attrs["to"], "group@g.us");
            assert_eq!(label.attrs["addressing_mode"], "lid");
            assert!(label.child("participants").is_none());
            assert_eq!(
                label.child("meta"),
                Some(
                    &BinaryNode::new("meta")
                        .attr("tag_reason", "user_update")
                        .attr("appdata", "member_tag")
                )
            );
            let bytes = groups
                .decrypt(&group_sender, label.child_buffer("enc").unwrap())
                .unwrap();
            let change = proto::Message::decode(messages::unpad(&bytes).unwrap())
                .unwrap()
                .protocol_message
                .unwrap();
            assert_eq!(
                change.r#type,
                Some(proto::message::protocol_message::Type::GroupMemberLabelChange as i32)
            );
            let member_label = change.member_label.unwrap();
            assert_eq!(member_label.label.as_deref(), Some("Team lead 💚"));
            assert!(member_label.label_timestamp.unwrap() > 1_700_000_000);
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        assert_eq!(
            socket
                .relay_message("800@lid", content.clone(), options("DIRECT"))
                .await
                .unwrap(),
            "DIRECT"
        );
        let retry_manager = socket.message_retry_manager().unwrap();
        assert_eq!(
            retry_manager
                .get_recent_message("800@lid", "DIRECT")
                .unwrap()
                .unwrap()
                .message,
            content
        );
        let privacy = baileys_rs::privacy::Repository::new(store.clone());
        timeout(Duration::from_secs(2), async {
            loop {
                if privacy.read_index().unwrap() == ["800@lid"] {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            privacy.relay_token("800@lid", now).unwrap(),
            Some(vec![7, 8])
        );
        socket
            .relay_message("800@lid", content.clone(), options("DIRECT2"))
            .await
            .unwrap();
        for id in ["GROUP1", "GROUP2"] {
            socket
                .relay_message("group@g.us", content.clone(), options(id))
                .await
                .unwrap();
        }
        let mut status = options("STATUS");
        status.status_jid_list = vec!["800@lid".into()];
        socket
            .relay_message(jid::STORIES_JID, content.clone(), status)
            .await
            .unwrap();
        let mut retry = options("RETRY");
        retry.stanza.retry = Some(relay::Retry {
            jid: "800:1@lid".into(),
            count: 2,
        });
        socket
            .relay_message("group@g.us", content, retry)
            .await
            .unwrap();
        let mut peer = options("PEER");
        peer.stanza
            .additional_attributes
            .insert("category".into(), "peer".into());
        socket
            .relay_message(
                "987654@lid",
                proto::Message {
                    protocol_message: Some(Default::default()),
                    ..Default::default()
                },
                peer,
            )
            .await
            .unwrap();
        assert!(
            retry_manager
                .get_recent_message("group@g.us", "RETRY")
                .unwrap()
                .is_none()
        );
        assert_eq!(
            retry_manager
                .get_recent_message("group@g.us", "GROUP1")
                .unwrap()
                .unwrap()
                .message
                .conversation
                .as_deref(),
            Some("Network relay")
        );
        assert!(
            retry_manager
                .get_recent_message("987654@lid", "PEER")
                .unwrap()
                .unwrap()
                .message
                .protocol_message
                .is_some()
        );
        let label_id = socket
            .update_member_label(
                "group@g.us",
                "Team lead 💚",
                relay::MemberLabelOptions::default(),
            )
            .await
            .unwrap();
        assert!(!label_id.is_empty());
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        retry_manager
            .schedule_phone_request(
                "shutdown",
                move || {
                    let _ = tx.send(());
                },
                Some(Duration::from_secs(60)),
            )
            .unwrap();
        socket.close().await.unwrap();
        assert!(timeout(Duration::from_secs(2), rx).await.unwrap().is_err());
        assert!(
            retry_manager
                .get_recent_message("800@lid", "DIRECT")
                .unwrap()
                .is_none()
        );
        assert_eq!(retry_manager.statistics().unwrap(), Default::default());
        server.await.unwrap();
        let calls = patch_calls.lock().unwrap();
        assert_eq!(calls[0], Some(vec!["800@lid".into()]));
        assert_eq!(calls[1], Some(vec!["987654:2@lid".into()]));
        assert_eq!(calls[2], Some(vec!["800:1@lid".into()]));
    })
    .await
    .unwrap();
}

#[test]
fn server_props_keep_defaults_and_prefer_numeric_keys() {
    let mut props = ServerProps::default();
    assert!(props.privacy_token_on_1_to_1);
    assert!(props.profile_pic_privacy_token);
    assert!(!props.lid_trusted_token_issue_to_lid);
    props.apply(&indexmap::IndexMap::from([
        ("10518".into(), "".into()),
        (
            "privacy_token_sending_on_all_1_on_1_messages".into(),
            "true".into(),
        ),
        ("lid_trusted_token_issue_to_lid".into(), "1".into()),
    ]));
    assert!(!props.privacy_token_on_1_to_1);
    assert!(props.profile_pic_privacy_token);
    assert!(props.lid_trusted_token_issue_to_lid);
    props.apply(&indexmap::IndexMap::from([("9666".into(), "false".into())]));
    assert!(!props.profile_pic_privacy_token);
}

#[tokio::test]
async fn relay_rolls_back_preparation_but_retains_counters_after_transport_failure() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let (_, _, bundle) = receiver();
        direct::Repository::new(store.clone())
            .inject_session("800:1@lid", &bundle)
            .unwrap();
        let snapshot = || {
            serde_json::to_value(
                store
                    .get(KeyCategory::Session, &["800_1.1".into()])
                    .unwrap(),
            )
            .unwrap()
        };
        let before = snapshot();
        assert_ne!(before, serde_json::json!({}));
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let probe = peer.read().await;
            assert_eq!(probe.child("probe").unwrap().tag, "probe");
            peer.result(&probe).await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut creds = store.load_credentials().unwrap();
        let account = creds.account.take();
        store.save_credentials(&creds).unwrap();
        let mut retry = options("FAILED");
        retry.stanza.retry = Some(relay::Retry {
            jid: "800:1@lid".into(),
            count: 2,
        });
        let message = proto::Message {
            conversation: Some("Failure boundaries".into()),
            ..Default::default()
        };
        let error = socket
            .relay_message("group@g.us", message.clone(), retry.clone())
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            baileys_rs::socket::Error::Relay(relay::Error::Identity)
        ));
        assert_eq!(snapshot(), before);
        assert!(
            socket
                .message_retry_manager()
                .unwrap()
                .get_recent_message("group@g.us", "FAILED")
                .unwrap()
                .is_none()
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
        creds.account = account;
        store.save_credentials(&creds).unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
        let error = socket
            .relay_message("group@g.us", message, retry)
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), Some(428));
        assert_ne!(snapshot(), before);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn relay_patch_hooks_cover_group_distribution_retry_newsletter_and_rollback() {
    use std::sync::{Arc, Mutex};
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let me = store
            .load_credentials()
            .unwrap()
            .me_id()
            .unwrap()
            .to_owned();
        let (bob_store, bob, bundle) = receiver();
        let (_, _carol, carol_bundle) = receiver();
        let sending = direct::Repository::new(store.clone());
        sending.inject_session("800:1@lid", &bundle).unwrap();
        sending
            .lid_mapping()
            .store_mappings(&[signal::mapping::Mapping {
                pn: "500@s.whatsapp.net".into(),
                lid: "900@lid".into(),
            }])
            .unwrap();
        sending.inject_session("900:1@lid", &carol_bundle).unwrap();
        let calls = Arc::new(Mutex::new(vec![]));
        let observed = calls.clone();
        let reject_distribution = std::sync::atomic::AtomicBool::new(false);
        let (listener, mut config) = listener().await;
        config.patch_message_before_sending =
            relay::MessagePatch::new(move |message, recipients| {
                observed.lock().unwrap().push((
                    message.conversation.clone(),
                    recipients.map(<[String]>::to_vec),
                    message.sender_key_distribution_message.is_some(),
                ));
                if recipients.is_none() {
                    reject_distribution.store(
                        message.conversation.as_deref() == Some("Reject distribution"),
                        std::sync::atomic::Ordering::SeqCst,
                    );
                    if message.conversation.as_deref() == Some("Reject group array") {
                        return Ok(relay::Patch::PerRecipient(vec![]));
                    }
                    let mut patched = message.clone();
                    patched.conversation = Some("Patched group".into());
                    return Ok(relay::Patch::Shared(Box::new(patched)));
                }
                if message.sender_key_distribution_message.is_some() {
                    if reject_distribution.swap(false, std::sync::atomic::Ordering::SeqCst) {
                        return Err(relay::Error::Patch(
                            "synthetic distribution rejection".into(),
                        ));
                    }
                    let mut patched = message.clone();
                    patched.conversation = Some("Patched distribution".into());
                    return Ok(relay::Patch::Shared(Box::new(patched)));
                }
                if recipients == Some(["800:1@lid".to_owned()].as_slice()) {
                    if message.conversation.as_deref() == Some("Reject fanout") {
                        return Err(relay::Error::Patch("synthetic rejection".into()));
                    }
                    return Ok(relay::Patch::PerRecipient(vec![relay::PatchedMessage {
                        recipient_jid: Some("500:1@s.whatsapp.net".into()),
                        message: proto::Message {
                            conversation: Some("Patched extra recipient".into()),
                            ..Default::default()
                        },
                    }]));
                }
                if message.conversation.as_deref() == Some("Array newsletter") {
                    return Ok(relay::Patch::PerRecipient(vec![]));
                }
                let mut patched = message.clone();
                patched.conversation = Some("Patched newsletter".into());
                Ok(relay::Patch::Shared(Box::new(patched)))
            });
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let stanza = peer.read().await;
            assert_eq!(stanza.attrs["id"], "PATCHGROUP");
            let distribution = plaintext(
                &bob,
                &me,
                stanza.child("participants").unwrap().all_children()[0]
                    .child("enc")
                    .unwrap(),
            );
            assert_eq!(
                distribution.conversation.as_deref(),
                Some("Patched distribution")
            );
            let distribution = distribution.sender_key_distribution_message.unwrap();
            let name = signal::SenderKeyName::new("group@g.us", "987654:7@lid").unwrap();
            let groups = group::Repository::new(bob_store);
            groups
                .process_distribution(
                    &name,
                    distribution
                        .axolotl_sender_key_distribution_message
                        .as_deref()
                        .unwrap(),
                )
                .unwrap();
            let bytes = groups
                .decrypt(&name, stanza.child_buffer("enc").unwrap())
                .unwrap();
            let payload = proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap();
            assert_eq!(payload.conversation.as_deref(), Some("Patched group"));
            let retry = peer.read().await;
            assert_eq!(retry.attrs["id"], "PATCHRETRY");
            assert_eq!(
                plaintext(&bob, &me, retry.child("enc").unwrap())
                    .conversation
                    .as_deref(),
                Some("Patched group")
            );
            assert!(retry.child("participants").is_none(), "{retry:?}");
            assert_eq!(retry.children("enc").count(), 1, "{retry:?}");
            let newsletter = peer.read().await;
            assert_eq!(newsletter.attrs["id"], "PATCHNEWS");
            assert_eq!(
                proto::Message::decode(newsletter.child_buffer("plaintext").unwrap())
                    .unwrap()
                    .conversation
                    .as_deref(),
                Some("Patched newsletter")
            );
            let array = peer.read().await;
            assert_eq!(array.attrs["id"], "ARRAYNEWS");
            assert!(array.child_buffer("plaintext").unwrap().is_empty());
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut metadata = baileys_rs::groups::extract_metadata(&group_query_result(
            &BinaryNode::new("iq").attr("id", "cached"),
        ))
        .unwrap();
        metadata.participants[0].id = Some("800:1@lid".into());
        let mut group = options("PATCHGROUP");
        group.cached_group_metadata = Some(metadata);
        let original = proto::Message {
            conversation: Some("Original".into()),
            ..Default::default()
        };
        socket
            .relay_message("group@g.us", original.clone(), group.clone())
            .await
            .unwrap();
        let rejected = proto::Message {
            conversation: Some("Reject group array".into()),
            ..Default::default()
        };
        assert!(matches!(
            socket
                .relay_message("group@g.us", rejected, group)
                .await
                .unwrap_err(),
            baileys_rs::socket::Error::Relay(relay::Error::Patch(_))
        ));
        let mut status = options("REJECTEDSTATUS");
        status.status_jid_list = vec!["800:1@lid".into()];
        let rejected = proto::Message {
            conversation: Some("Reject distribution".into()),
            ..Default::default()
        };
        let status_name = signal::SenderKeyName::new(jid::STORIES_JID, "987654:7@lid")
            .unwrap()
            .to_string();
        assert!(
            store
                .get(KeyCategory::SenderKey, std::slice::from_ref(&status_name))
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            socket
                .relay_message(jid::STORIES_JID, rejected, status)
                .await
                .unwrap_err(),
            baileys_rs::socket::Error::Relay(relay::Error::Patch(_))
        ));
        assert!(
            store
                .get(KeyCategory::SenderKey, &[status_name])
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .get(KeyCategory::SenderKeyMemory, &[jid::STORIES_JID.into()])
                .unwrap()
                .is_empty()
        );
        let mut retry = options("PATCHRETRY");
        retry.stanza.retry = Some(relay::Retry {
            jid: "800:1@lid".into(),
            count: 1,
        });
        // Upstream 7.2.1 (#3082): a resend is encrypted once, for the device
        // that asked. Upstream 7.3.0 (646df47e): it goes through the patch
        // hook like the first send, with no recipients for a sender-key send;
        // a hook that leaves out the requester fails it, and nothing is kept.
        let snapshot = || {
            (
                serde_json::to_value(
                    store
                        .get(KeyCategory::Session, &["800_1.1".into(), "900_1.1".into()])
                        .unwrap(),
                )
                .unwrap(),
                serde_json::to_value(
                    store
                        .get(
                            KeyCategory::SenderKey,
                            &[signal::SenderKeyName::new("group@g.us", "987654:7@lid")
                                .unwrap()
                                .to_string()],
                        )
                        .unwrap(),
                )
                .unwrap(),
            )
        };
        let before = snapshot();
        assert!(matches!(
            socket
                .relay_message(
                    "group@g.us",
                    proto::Message {
                        conversation: Some("Reject group array".into()),
                        ..Default::default()
                    },
                    retry.clone()
                )
                .await
                .unwrap_err(),
            baileys_rs::socket::Error::Relay(relay::Error::Patch(_))
        ));
        assert_eq!(snapshot(), before);
        socket
            .relay_message("group@g.us", original.clone(), retry)
            .await
            .unwrap();
        socket
            .relay_message("42@newsletter", original, options("PATCHNEWS"))
            .await
            .unwrap();
        socket
            .relay_message(
                "42@newsletter",
                proto::Message {
                    conversation: Some("Array newsletter".into()),
                    ..Default::default()
                },
                options("ARRAYNEWS"),
            )
            .await
            .unwrap();
        let manager = socket.message_retry_manager().unwrap();
        assert_eq!(
            manager
                .get_recent_message("group@g.us", "PATCHGROUP")
                .unwrap()
                .unwrap()
                .message
                .conversation
                .as_deref(),
            Some("Original")
        );
        assert!(
            manager
                .get_recent_message("group@g.us", "PATCHRETRY")
                .unwrap()
                .is_none()
        );
        assert!(
            manager
                .get_recent_message("42@newsletter", "PATCHNEWS")
                .unwrap()
                .is_none()
        );
        socket.close().await.unwrap();
        server.await.unwrap();
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 9);
        assert_eq!(calls[0].1, None);
        assert_eq!(calls[1].1, Some(vec!["800:1@lid".into()]));
        assert!(calls[1].2);
        assert_eq!(calls[2].1, None);
        assert_eq!(calls[3].1, None);
        assert!(calls[4].2);
        // The two resends: a group send went out with the sender key, so the
        // hook gets no recipients.
        assert_eq!(calls[5], (Some("Reject group array".into()), None, false));
        assert_eq!(calls[6], (Some("Original".into()), None, false));
        assert_eq!(calls[7].1, Some(vec![]));
        assert_eq!(calls[8].1, Some(vec![]));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn asynchronous_message_patch_is_awaited_before_relay() {
    timeout(Duration::from_secs(8), async {
        let store = SqliteAuthStore::in_memory().unwrap();
        let mut creds = store.load_credentials().unwrap();
        creds.me = Some(Contact {
            id: "100:7@s.whatsapp.net".into(),
            ..Default::default()
        });
        store.save_credentials(&creds).unwrap();
        let (listener, mut config) = listener().await;
        config.patch_message_before_sending =
            relay::MessagePatch::new_async(|message, recipients| async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                if message.conversation.as_deref() == Some("Reject") {
                    return Err(relay::Error::Patch("synthetic rejection".into()));
                }
                let mut patched = message;
                patched.conversation = Some(format!(
                    "{} patched for {:?}",
                    patched.conversation.unwrap_or_default(),
                    recipients
                ));
                Ok(relay::Patch::Shared(Box::new(patched)))
            });
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let newsletter = peer.read().await;
            assert_eq!(newsletter.attrs["id"], "ASYNCNEWS");
            assert_eq!(
                proto::Message::decode(newsletter.child_buffer("plaintext").unwrap())
                    .unwrap()
                    .conversation
                    .as_deref(),
                Some("Original patched for Some([])")
            );
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let message = |text: &str| proto::Message {
            conversation: Some(text.into()),
            ..Default::default()
        };
        let rejected = socket
            .relay_message("123@newsletter", message("Reject"), options("REJECTED"))
            .await;
        assert!(
            rejected
                .unwrap_err()
                .to_string()
                .contains("synthetic rejection"),
        );
        socket
            .relay_message("123@newsletter", message("Original"), options("ASYNCNEWS"))
            .await
            .unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[test]
fn member_label_message_truncates_like_upstream_and_carries_its_meta_node() {
    let label = |text: &str| {
        relay::member_label_message(text, 1_700_000_000, &Default::default())
            .protocol_message
            .unwrap()
    };
    let message = label("Team lead");
    assert_eq!(
        message.r#type,
        Some(proto::message::protocol_message::Type::GroupMemberLabelChange as i32)
    );
    let member = message.member_label.unwrap();
    assert_eq!(member.label.as_deref(), Some("Team lead"));
    assert_eq!(member.label_timestamp, Some(1_700_000_000));
    // Upstream master #3363: the badge only when on; off leaves it out.
    assert_eq!(member.show_admin_badge, None);
    let badge = relay::member_label_message(
        "Team lead",
        1_700_000_000,
        &relay::MemberLabelOptions {
            show_admin_badge: true,
        },
    )
    .protocol_message
    .unwrap()
    .member_label
    .unwrap();
    assert_eq!(badge.show_admin_badge, Some(true));
    assert_eq!(badge.label.as_deref(), Some("Team lead"));
    // Thirty UTF-16 units: astral characters count twice and are never split.
    let long = label(&"x".repeat(40)).member_label.unwrap().label.unwrap();
    assert_eq!(long.len(), 30);
    let astral = label(&"💚".repeat(20)).member_label.unwrap().label.unwrap();
    assert_eq!(astral.chars().count(), 15);
    let mixed = label(&format!("{}💚", "x".repeat(29)));
    assert_eq!(mixed.member_label.unwrap().label.unwrap(), "x".repeat(29));
    assert_eq!(label("").member_label.unwrap().label.as_deref(), Some(""));
    let meta = relay::member_label_meta();
    assert_eq!(meta.tag, "meta");
    assert_eq!(meta.attrs["tag_reason"], "user_update");
    assert_eq!(meta.attrs["appdata"], "member_tag");
    assert!(meta.content.is_none());
}

#[tokio::test]
async fn poll_votes_keep_their_markers_on_retries() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let (_, _, bundle) = receiver();
        direct::Repository::new(store.clone())
            .inject_session("800:1@lid", &bundle)
            .unwrap();
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let node = loop {
                let node = peer.read().await;
                if node.tag == "message" {
                    break node;
                }
                peer.result(&node).await;
            };
            assert_eq!(node.attrs["id"], "VOTE");
            assert_eq!(node.attrs["type"], "poll");
            let meta = node.child("meta").unwrap();
            assert_eq!(meta.attrs["polltype"], "vote");
            assert_eq!(meta.attrs["content_type"], "add_on");
            let enc = node.child("enc").unwrap();
            assert_eq!(enc.attrs["count"], "2");
            assert_eq!(enc.attrs["decrypt-fail"], "hide");
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let vote = proto::Message {
            poll_update_message: Some(proto::message::PollUpdateMessage {
                poll_creation_message_key: Some(proto::MessageKey {
                    remote_jid: Some("800@lid".into()),
                    from_me: Some(false),
                    id: Some("POLL".into()),
                    ..Default::default()
                }),
                vote: Some(Default::default()),
                ..Default::default()
            }),
            ..Default::default()
        };
        // A retry resend relays the stored message directly, without send_message's metadata.
        let mut retry = options("VOTE");
        retry.stanza.retry = Some(relay::Retry {
            jid: "800:1@lid".into(),
            count: 2,
        });
        socket.relay_message("800@lid", vote, retry).await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// Rust-only (lab check of 2026-12-26): a retry resend carries the device
/// identity only with a pkmsg. The server never delivers a `msg` resend that
/// has one, nor a pkmsg resend without one.
#[tokio::test]
async fn a_retry_resend_carries_the_device_identity_only_with_a_pkmsg() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let me = store
            .load_credentials()
            .unwrap()
            .me_id()
            .unwrap()
            .to_owned();
        let (_bob_store, bob, bundle) = receiver();
        let sending = direct::Repository::new(store.clone());
        sending.inject_session("800:1@lid", &bundle).unwrap();
        let (listener, config) = listener().await;
        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            for _ in 0..2 {
                let node = loop {
                    let node = peer.read().await;
                    if node.tag == "message" {
                        break node;
                    }
                    peer.result(&node).await;
                };
                sent_tx.send(node).unwrap();
            }
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let resend = |id: &str| {
            let mut options = options(id);
            options.stanza.retry = Some(relay::Retry {
                jid: "800:1@lid".into(),
                count: 1,
            });
            options
        };
        let text = |body: &str| proto::Message {
            conversation: Some(body.into()),
            ..Default::default()
        };
        // The session is new, so the resend is a pkmsg and names our device.
        socket
            .relay_message("800@lid", text("first"), resend("FIRST"))
            .await
            .unwrap();
        let first = sent_rx.recv().await.unwrap();
        assert_eq!(first.child("enc").unwrap().attrs["type"], "pkmsg");
        assert!(first.child("device-identity").is_some(), "{first:?}");
        assert_eq!(
            plaintext(&bob, &me, first.child("enc").unwrap())
                .conversation
                .as_deref(),
            Some("first")
        );
        // Bob's reply settles the session: the next resend is a plain msg.
        let reply = bob.encrypt(&me, b"ok").unwrap();
        sending
            .decrypt("800:1@lid", reply.kind, &reply.ciphertext)
            .unwrap();
        socket
            .relay_message("800@lid", text("second"), resend("SECOND"))
            .await
            .unwrap();
        let second = sent_rx.recv().await.unwrap();
        assert_eq!(second.attrs["to"], "800:1@lid");
        assert_eq!(second.child("enc").unwrap().attrs["type"], "msg");
        assert!(second.child("device-identity").is_none(), "{second:?}");
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// A device store that always answers with fixed lists.
struct FixedDevices(std::collections::HashMap<String, Vec<baileys_rs::devices::Device>>);
impl baileys_rs::devices::Store for FixedDevices {
    fn get<'a>(
        &'a self,
        user: &'a str,
    ) -> futures_util::future::BoxFuture<'a, Option<Vec<baileys_rs::devices::Device>>> {
        Box::pin(async move { self.0.get(user).cloned() })
    }
    fn set<'a>(
        &'a self,
        _: &'a str,
        _: Vec<baileys_rs::devices::Device>,
    ) -> futures_util::future::BoxFuture<'a, ()> {
        Box::pin(async {})
    }
    fn del<'a>(&'a self, _: &'a str) -> futures_util::future::BoxFuture<'a, ()> {
        Box::pin(async {})
    }
    fn flush_all(&self) -> futures_util::future::BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}
/// Upstream 7.3.0 (3e43614f): a cached device list can include this socket;
/// a group send leaves it out of the key distribution. Another account's
/// device with the same number stays.
#[tokio::test]
async fn a_group_send_leaves_this_socket_out_of_a_cached_device_list() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let (listener, mut config) = listener().await;
        let device = |jid: &str| {
            baileys_rs::devices::Device::from(baileys_rs::jid::Jid::parse(jid).unwrap())
        };
        config.devices.store = Some(baileys_rs::devices::ExternalStore::new(FixedDevices(
            [
                // Keyed by account JID since upstream 7.3.0 (c6f6e84f).
                (
                    "987654@lid".to_owned(),
                    vec![device("987654:7@lid"), device("987654:2@lid")],
                ),
                (
                    "800@lid".to_owned(),
                    vec![device("800:1@lid"), device("800:7@lid")],
                ),
            ]
            .into(),
        )));
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let query = peer.read().await;
            assert_eq!(query.attrs["xmlns"], "encrypt", "{query:?}");
            let mut asked = query
                .child("key")
                .unwrap()
                .children("user")
                .map(|u| u.attrs["jid"].clone())
                .collect::<Vec<_>>();
            asked.sort();
            assert_eq!(asked, ["800:1@lid", "800:7@lid", "987654:2@lid"]);
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &query.attrs["id"])
                    .attr("type", "error")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("error").attr("code", "500"),
                    ])),
            )
            .await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut metadata = baileys_rs::groups::extract_metadata(&group_query_result(
            &BinaryNode::new("iq").attr("id", "cached"),
        ))
        .unwrap();
        let mut own = metadata.participants[0].clone();
        own.id = Some("987654@lid".into());
        metadata.participants.push(own);
        let mut group = options("OWNCACHED");
        group.cached_group_metadata = Some(metadata);
        // Every key fetch fails, so the send fails; only the fetch matters here.
        let _ = socket
            .relay_message(
                "group@g.us",
                proto::Message {
                    conversation: Some("hello".into()),
                    ..Default::default()
                },
                group,
            )
            .await;
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master #3364: when our stored sender key for a group can't be
/// read, the send replaces it, so every member, also those the memory says
/// had the old key, gets a session for the new one before it goes out.
#[tokio::test]
async fn a_damaged_own_sender_key_asks_keys_for_every_member() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let (listener, mut config) = listener().await;
        let device = |jid: &str| {
            baileys_rs::devices::Device::from(baileys_rs::jid::Jid::parse(jid).unwrap())
        };
        config.devices.store = Some(baileys_rs::devices::ExternalStore::new(FixedDevices(
            [
                (
                    "987654@lid".to_owned(),
                    vec![device("987654:7@lid"), device("987654:2@lid")],
                ),
                (
                    "800@lid".to_owned(),
                    vec![device("800:1@lid"), device("800:7@lid")],
                ),
            ]
            .into(),
        )));
        store
            .set(&[
                KeyMutation::put(
                    "group@g.us",
                    KeyValue::SenderKeyMemory(
                        ["800:1@lid", "800:7@lid", "987654:2@lid"]
                            .into_iter()
                            .map(|jid| (jid.to_owned(), true))
                            .collect(),
                    ),
                ),
                KeyMutation::put(
                    baileys_rs::signal::SenderKeyName::new("group@g.us", "987654:7@lid")
                        .unwrap()
                        .to_string(),
                    KeyValue::SenderKey(b"not a sender key".to_vec()),
                ),
            ])
            .unwrap();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let query = peer.read().await;
            assert_eq!(
                query.attrs.get("xmlns").map(String::as_str),
                Some("encrypt"),
                "{query:?}"
            );
            let mut asked = query
                .child("key")
                .unwrap()
                .children("user")
                .map(|u| u.attrs["jid"].clone())
                .collect::<Vec<_>>();
            asked.sort();
            assert_eq!(asked, ["800:1@lid", "800:7@lid", "987654:2@lid"]);
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &query.attrs["id"])
                    .attr("type", "error")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("error").attr("code", "500"),
                    ])),
            )
            .await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut metadata = baileys_rs::groups::extract_metadata(&group_query_result(
            &BinaryNode::new("iq").attr("id", "cached"),
        ))
        .unwrap();
        let mut own = metadata.participants[0].clone();
        own.id = Some("987654@lid".into());
        metadata.participants.push(own);
        let mut group = options("DAMAGED");
        group.cached_group_metadata = Some(metadata);
        let _ = socket
            .relay_message(
                "group@g.us",
                proto::Message {
                    conversation: Some("hello".into()),
                    ..Default::default()
                },
                group,
            )
            .await;
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master #3609: when we have no stored sender key for a group
/// (its row is gone, or the group now uses our other address), the send
/// makes a new one, so the devices remembered as holding the old one get a
/// session for it too, and the memory of the old holders goes.
#[tokio::test]
async fn a_missing_own_sender_key_asks_keys_for_every_remembered_holder() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let (listener, mut config) = listener().await;
        let device = |jid: &str| {
            baileys_rs::devices::Device::from(baileys_rs::jid::Jid::parse(jid).unwrap())
        };
        config.devices.store = Some(baileys_rs::devices::ExternalStore::new(FixedDevices(
            [
                (
                    "987654@lid".to_owned(),
                    vec![device("987654:7@lid"), device("987654:2@lid")],
                ),
                (
                    "800@lid".to_owned(),
                    vec![device("800:1@lid"), device("800:7@lid")],
                ),
            ]
            .into(),
        )));
        store
            .set(&[KeyMutation::put(
                "group@g.us",
                KeyValue::SenderKeyMemory(
                    ["800:1@lid", "800:7@lid", "987654:2@lid"]
                        .into_iter()
                        .map(|jid| (jid.to_owned(), true))
                        .collect(),
                ),
            )])
            .unwrap();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let query = peer.read().await;
            assert_eq!(
                query.attrs.get("xmlns").map(String::as_str),
                Some("encrypt"),
                "{query:?}"
            );
            let mut asked = query
                .child("key")
                .unwrap()
                .children("user")
                .map(|u| u.attrs["jid"].clone())
                .collect::<Vec<_>>();
            asked.sort();
            assert_eq!(asked, ["800:1@lid", "800:7@lid", "987654:2@lid"]);
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &query.attrs["id"])
                    .attr("type", "error")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("error").attr("code", "500"),
                    ])),
            )
            .await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut metadata = baileys_rs::groups::extract_metadata(&group_query_result(
            &BinaryNode::new("iq").attr("id", "cached"),
        ))
        .unwrap();
        let mut own = metadata.participants[0].clone();
        own.id = Some("987654@lid".into());
        metadata.participants.push(own);
        let mut group = options("MISSING");
        group.cached_group_metadata = Some(metadata);
        let _ = socket
            .relay_message(
                "group@g.us",
                proto::Message {
                    conversation: Some("hello".into()),
                    ..Default::default()
                },
                group,
            )
            .await;
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream 7.2.0's `resetGroupSenderKeyMemory`: only that group's record of
/// who has its sender key is forgotten.
#[tokio::test]
async fn resetting_a_groups_sender_key_memory_forgets_only_that_group() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let memory = |devices: &[&str]| {
            KeyValue::SenderKeyMemory(devices.iter().map(|d| ((*d).to_owned(), true)).collect())
        };
        let devices = |value: &KeyValue| match value {
            KeyValue::SenderKeyMemory(memory) => memory.keys().cloned().collect::<Vec<_>>(),
            other => panic!("{other:?}"),
        };
        store
            .set(&[
                KeyMutation::put("1@g.us", memory(&["200:1@lid", "300:2@lid"])),
                KeyMutation::put("2@g.us", memory(&["200:1@lid"])),
            ])
            .unwrap();
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket
            .reset_group_sender_key_memory("1@g.us")
            .await
            .unwrap();
        // Nothing to forget is not an error.
        socket
            .reset_group_sender_key_memory("3@g.us")
            .await
            .unwrap();
        let left = store
            .get(
                KeyCategory::SenderKeyMemory,
                &["1@g.us".into(), "2@g.us".into()],
            )
            .unwrap();
        let left: Vec<_> = left
            .iter()
            .map(|(jid, v)| (jid.clone(), devices(v)))
            .collect();
        assert_eq!(left, [("2@g.us".to_owned(), vec!["200:1@lid".to_owned()])]);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream 53e1d2bc (with #3298):
/// a group resend carries our sender key only to a device listed as holding
/// the current one, so someone who left can't get it by asking for an older
/// message. With the flag off every resend carries it.
#[tokio::test]
async fn a_group_resend_carries_the_key_only_to_a_device_that_holds_it() {
    timeout(Duration::from_secs(12), async {
        for (listed, expect_key) in [(false, false), (true, true)] {
            let temp = tempfile::tempdir().unwrap();
            let store = store(&temp);
            let me = store
                .load_credentials()
                .unwrap()
                .me_id()
                .unwrap()
                .to_owned();
            let (_bob_store, bob, bundle) = receiver();
            direct::Repository::new(store.clone())
                .inject_session("800:1@lid", &bundle)
                .unwrap();
            signal::group::Repository::new(store.clone())
                .encrypt(
                    &signal::SenderKeyName::new("group@g.us", "987654:7@lid").unwrap(),
                    b"earlier",
                )
                .unwrap();
            let holders = if listed {
                vec!["800:1@lid"]
            } else {
                vec!["801:1@lid"]
            };
            store
                .set(&[KeyMutation::put(
                    "group@g.us",
                    KeyValue::SenderKeyMemory(
                        holders.into_iter().map(|j| (j.to_owned(), true)).collect(),
                    ),
                )])
                .unwrap();
            let (listener, config) = listener().await;
            let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                    .await;
                let node = loop {
                    let node = peer.read().await;
                    if node.tag == "message" {
                        break node;
                    }
                    if node.tag == "iq" {
                        peer.result(&node).await;
                    }
                };
                sent_tx.send(node).unwrap();
                peer.closed().await;
            });
            let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            let mut retry = options("RESEND");
            retry.stanza.retry = Some(relay::Retry {
                jid: "800:1@lid".into(),
                count: 1,
            });
            let mut metadata = baileys_rs::groups::extract_metadata(&group_query_result(
                &BinaryNode::new("iq").attr("id", "cached"),
            ))
            .unwrap();
            metadata.id = "group@g.us".into();
            retry.cached_group_metadata = Some(metadata);
            socket
                .relay_message(
                    "group@g.us",
                    proto::Message {
                        conversation: Some("older".into()),
                        ..Default::default()
                    },
                    retry,
                )
                .await
                .unwrap();
            let resent = sent_rx.recv().await.unwrap();
            let payload = plaintext(&bob, &me, resent.child("enc").unwrap());
            assert_eq!(payload.conversation.as_deref(), Some("older"));
            assert_eq!(
                payload.sender_key_distribution_message.is_some(),
                expect_key,
                "listed {listed}"
            );
            socket.close().await.unwrap();
            server.await.unwrap();
        }
    })
    .await
    .unwrap();
}
