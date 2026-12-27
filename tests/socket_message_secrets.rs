//! The message-secret store on the socket (upstream 7.3.1's
//! `messageSecretStore`): which sends, receives, syncs and app-state actions
//! keep or drop a message's secret.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    app_state::{ChatModification, ChatMutation, MutationMap},
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    messages::{self, secrets::Store},
    proto, relay,
    signal::direct,
    socket::{Config, Event, RelayOptions, Socket},
};
use prost::Message as _;
use socket_peer::{Peer, ROOT_PRIVATE};
use std::io::Write;
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};

const ME: &str = "100:7@s.whatsapp.net";
const CHAT: &str = "200@s.whatsapp.net";
const GROUP: &str = "123-456@g.us";

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
fn key(chat: &str, participant: Option<&str>, from_me: bool, id: &str) -> proto::MessageKey {
    proto::MessageKey {
        remote_jid: Some(chat.into()),
        from_me: Some(from_me),
        id: Some(id.into()),
        participant: participant.map(Into::into),
    }
}
fn with_secret(fill: u8) -> proto::Message {
    proto::Message {
        conversation: Some("text".into()),
        message_context_info: Some(proto::MessageContextInfo {
            message_secret: Some(vec![fill; 32]),
            ..Default::default()
        }),
        ..Default::default()
    }
}
fn poll(fill: u8) -> proto::Message {
    proto::Message {
        poll_creation_message_v3: Some(Box::new(proto::message::PollCreationMessage {
            name: Some("Lunch?".into()),
            options: vec![proto::message::poll_creation_message::Option {
                option_name: Some("Yes".into()),
                ..Default::default()
            }],
            selectable_options_count: Some(1),
            ..Default::default()
        })),
        message_context_info: Some(proto::MessageContextInfo {
            message_secret: Some(vec![fill; 32]),
            ..Default::default()
        }),
        ..Default::default()
    }
}
fn protocol(
    kind: proto::message::protocol_message::Type,
    target: proto::MessageKey,
) -> proto::Message {
    proto::Message {
        protocol_message: Some(Box::new(proto::message::ProtocolMessage {
            r#type: Some(kind as i32),
            key: Some(target),
            ..Default::default()
        })),
        ..Default::default()
    }
}
fn envelope(key: proto::MessageKey, message: proto::Message, timestamp: u64) -> messages::Envelope {
    let sender = key
        .participant
        .clone()
        .or(key.remote_jid.clone())
        .unwrap_or_default();
    messages::Envelope {
        message: proto::WebMessageInfo {
            key: Some(key),
            message: Some(message),
            message_timestamp: Some(timestamp),
            ..Default::default()
        },
        key_metadata: Default::default(),
        category: None,
        retry_count: None,
        author: sender.clone(),
        sender,
        protobuf: false,
        status: Default::default(),
    }
}
/// The stored secret's first byte and send time, through the store API.
fn stored(auth: &SqliteAuthStore, key: &proto::MessageKey) -> Option<(u8, Option<u64>)> {
    let me = auth
        .load_credentials()
        .unwrap()
        .me
        .as_ref()
        .map(|m| m.id.clone());
    Store::new(auth.clone())
        .get(key, me.as_deref(), now())
        .map(|p| (p.message_secret[0], p.timestamp_s))
}
fn config(listener: &TcpListener) -> Config {
    Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        connect_timeout: Duration::from_secs(2),
        query_timeout: Duration::from_secs(3),
        initialize_session: false,
        ..Default::default()
    }
}
fn account(app_state_key: bool) -> SqliteAuthStore {
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: ME.into(),
        lid: Some("1000:7@lid".into()),
        ..Default::default()
    });
    if app_state_key {
        creds.my_app_state_key_id = Some("AQID".into());
        store
            .set(&[KeyMutation::put(
                "AQID",
                KeyValue::AppStateSyncKey(proto::message::AppStateSyncKeyData {
                    key_data: Some(vec![7; 32]),
                    ..Default::default()
                }),
            )])
            .unwrap();
    }
    store.save_credentials(&creds).unwrap();
    store
}
/// A socket whose server only answers queries.
async fn connected(
    auth: SqliteAuthStore,
) -> (
    Socket,
    tokio::sync::broadcast::Receiver<Event>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = config(&listener);
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        peer.send(BinaryNode::new("success")).await;
        loop {
            let node = peer.read().await;
            if node.tag == "iq" {
                peer.result(&node).await;
            }
        }
    });
    let (socket, events) = Socket::connect(config, auth).await.unwrap();
    socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
    (socket, events, server)
}

fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
/// A paired account, as `tests/socket_relay.rs` has it.
fn paired(temp: &tempfile::TempDir) -> SqliteAuthStore {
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
fn bundle() -> direct::Bundle {
    let store = SqliteAuthStore::in_memory().unwrap();
    let c = store.load_credentials().unwrap();
    direct::Bundle {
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
    }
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

/// A sent poll's secret is kept before the stanza leaves, so a vote that
/// comes right after finds it; a retry resend keeps nothing new; a sent
/// revoke drops the secret once it has gone out.
#[tokio::test]
async fn sent_messages_keep_their_secret_before_the_send_and_a_sent_revoke_drops_it() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let auth = paired(&temp);
        direct::Repository::new(auth.clone())
            .inject_session("800:1@lid", &bundle())
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = config(&listener);
        let device = |jid: &str| {
            baileys_rs::devices::Device::from(baileys_rs::jid::Jid::parse(jid).unwrap())
        };
        config.devices.store = Some(baileys_rs::devices::ExternalStore::new(FixedDevices(
            [
                ("987654@lid".to_owned(), vec![device("987654:7@lid")]),
                ("800@lid".to_owned(), vec![device("800:1@lid")]),
            ]
            .into(),
        )));
        let server_auth = auth.clone();
        let (sent, mut seen) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            loop {
                let node = peer.read().await;
                match node.tag.as_str() {
                    "iq" => peer.result(&node).await,
                    "message" => {
                        let id = node.attrs["id"].clone();
                        // What a vote handled now would find.
                        let found = stored(&server_auth, &key("800@lid", None, true, &id));
                        sent.send((id, found)).unwrap();
                    }
                    _ => {}
                }
            }
        });
        let (socket, _) = Socket::connect(config, auth.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let options = |id: &str| RelayOptions {
            message_id: Some(id.into()),
            ..Default::default()
        };
        let before = now();
        socket
            .relay_message("800@lid", poll(7), options("POLL"))
            .await
            .unwrap();
        let (id, found) = seen.recv().await.unwrap();
        assert_eq!(id, "POLL");
        let (fill, ts) = found.expect("kept before the send");
        assert_eq!(fill, 7);
        assert!(ts.unwrap() >= before && ts.unwrap() <= now());
        // A retry resend relays a stored message again: nothing new is kept.
        let mut retry = options("RESENT");
        retry.stanza.retry = Some(relay::Retry {
            jid: "800:1@lid".into(),
            count: 2,
        });
        socket
            .relay_message("800@lid", poll(8), retry)
            .await
            .unwrap();
        assert_eq!(seen.recv().await.unwrap(), ("RESENT".into(), None));
        assert_eq!(stored(&auth, &key("800@lid", None, true, "RESENT")), None);
        // A revoke sent as a retry resend drops nothing.
        let mut retry = options("REVOKE0");
        retry.stanza.retry = Some(relay::Retry {
            jid: "800:1@lid".into(),
            count: 1,
        });
        let revoke = protocol(
            proto::message::protocol_message::Type::Revoke,
            key("800@lid", None, true, "POLL"),
        );
        socket
            .relay_message("800@lid", revoke.clone(), retry)
            .await
            .unwrap();
        assert_eq!(seen.recv().await.unwrap().0, "REVOKE0");
        assert!(stored(&auth, &key("800@lid", None, true, "POLL")).is_some());
        socket
            .relay_message("800@lid", revoke, options("REVOKE"))
            .await
            .unwrap();
        assert_eq!(seen.recv().await.unwrap().0, "REVOKE");
        assert_eq!(stored(&auth, &key("800@lid", None, true, "POLL")), None);
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

/// Every processed message keeps its secret at once (a vote right behind it
/// in the same batch finds it, with events still buffered); a received revoke,
/// an admin's revoke and an unschedule drop it.
#[tokio::test]
async fn received_messages_keep_their_secret_and_revokes_drop_it() {
    timeout(Duration::from_secs(10), async {
        let auth = account(false);
        let (socket, _events, server) = connected(auth.clone()).await;
        use messages::own::UpsertKind::Notify;
        use proto::message::protocol_message::Type;
        socket.buffer_events();
        socket
            .upsert_message(
                &envelope(key(CHAT, None, false, "P1"), poll(1), 1000),
                Notify,
            )
            .await
            .unwrap();
        assert_eq!(
            stored(&auth, &key(CHAT, None, false, "P1")),
            Some((1, Some(1000)))
        );
        socket
            .upsert_message(
                &envelope(key(CHAT, None, false, "P2"), with_secret(2), 1001),
                Notify,
            )
            .await
            .unwrap();
        socket.flush_events().unwrap();
        // Our own message, under our PN user.
        socket
            .upsert_message(
                &envelope(key(CHAT, None, true, "O1"), with_secret(3), 1002),
                Notify,
            )
            .await
            .unwrap();
        assert_eq!(
            auth.message_secret("200@s.whatsapp.net_100@s.whatsapp.net_O1")
                .unwrap()
                .map(|r| r.secret[0]),
            Some(3)
        );
        // The sender's revoke names its own message as fromMe.
        socket
            .upsert_message(
                &envelope(
                    key(CHAT, None, false, "R1"),
                    protocol(Type::Revoke, key(CHAT, None, true, "P1")),
                    1003,
                ),
                Notify,
            )
            .await
            .unwrap();
        assert_eq!(stored(&auth, &key(CHAT, None, false, "P1")), None);
        assert!(stored(&auth, &key(CHAT, None, false, "P2")).is_some());
        // An admin revokes another member's message.
        socket
            .upsert_message(
                &envelope(
                    key(GROUP, Some("300@s.whatsapp.net"), false, "G1"),
                    with_secret(4),
                    1004,
                ),
                Notify,
            )
            .await
            .unwrap();
        socket
            .upsert_message(
                &envelope(
                    key(GROUP, Some("300@s.whatsapp.net"), false, "G2"),
                    with_secret(5),
                    1004,
                ),
                Notify,
            )
            .await
            .unwrap();
        assert!(stored(&auth, &key(GROUP, Some("300@s.whatsapp.net"), false, "G1")).is_some());
        socket
            .upsert_message(
                &envelope(
                    key(GROUP, Some("500@s.whatsapp.net"), false, "R2"),
                    protocol(
                        Type::Revoke,
                        key(GROUP, Some("300@s.whatsapp.net"), false, "G1"),
                    ),
                    1005,
                ),
                Notify,
            )
            .await
            .unwrap();
        assert_eq!(
            stored(&auth, &key(GROUP, Some("300@s.whatsapp.net"), false, "G1")),
            None
        );
        assert!(stored(&auth, &key(GROUP, Some("300@s.whatsapp.net"), false, "G2")).is_some());
        // An unscheduled message goes like a revoked one.
        socket
            .upsert_message(
                &envelope(
                    key(CHAT, None, false, "U1"),
                    protocol(Type::MessageUnschedule, key(CHAT, None, true, "P2")),
                    1006,
                ),
                Notify,
            )
            .await
            .unwrap();
        assert_eq!(stored(&auth, &key(CHAT, None, false, "P2")), None);
        // An edit is no revoke: the edited message keeps its secret.
        socket
            .upsert_message(
                &envelope(key(CHAT, None, false, "P3"), with_secret(6), 1007),
                Notify,
            )
            .await
            .unwrap();
        socket
            .upsert_message(
                &envelope(
                    key(CHAT, None, false, "E1"),
                    protocol(Type::MessageEdit, key(CHAT, None, true, "P3")),
                    1008,
                ),
                Notify,
            )
            .await
            .unwrap();
        assert!(stored(&auth, &key(CHAT, None, false, "P3")).is_some());
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

fn mutation(
    index: &[&str],
    operation: proto::syncd_mutation::SyncdOperation,
    value: proto::SyncActionValue,
) -> ChatMutation {
    ChatMutation {
        sync_action: proto::SyncActionData {
            value: Some(value),
            ..Default::default()
        },
        index: serde_json::json!(index),
        operation: operation as i32,
    }
}

/// Delete for me, clearing a chat up to a time and deleting it drop the
/// secrets of the messages they delete; a REMOVE, which retracts a mutation,
/// drops nothing.
#[tokio::test]
async fn app_state_actions_drop_the_secrets_of_the_messages_they_delete() {
    timeout(Duration::from_secs(10), async {
        let auth = account(false);
        let (socket, _events, server) = connected(auth.clone()).await;
        let store = Store::new(auth.clone());
        for (id, ts) in [("C1", 1000), ("C2", 1000), ("C3", 2000)] {
            store.remember(
                &key(CHAT, None, false, id),
                Some(&with_secret(1)),
                Some(ts),
                None,
                Some(ME),
            );
        }
        use proto::syncd_mutation::SyncdOperation::{Remove, Set};
        let apply = |mutations: Vec<ChatMutation>| {
            let map: MutationMap = mutations
                .into_iter()
                .enumerate()
                .map(|(i, m)| (i.to_string(), m))
                .collect();
            let socket = socket.clone();
            async move { socket.apply_app_state_mutations(&map, false).await.unwrap() }
        };
        let delete_for_me = proto::SyncActionValue {
            delete_message_for_me_action: Some(
                proto::sync_action_value::DeleteMessageForMeAction {
                    delete_media: Some(false),
                    message_timestamp: Some(1000),
                },
            ),
            ..Default::default()
        };
        apply(vec![mutation(
            &["deleteMessageForMe", CHAT, "C1", "0", "0"],
            Remove,
            delete_for_me.clone(),
        )])
        .await;
        assert!(stored(&auth, &key(CHAT, None, false, "C1")).is_some());
        apply(vec![mutation(
            &["deleteMessageForMe", CHAT, "C1", "0", "0"],
            Set,
            delete_for_me,
        )])
        .await;
        assert_eq!(stored(&auth, &key(CHAT, None, false, "C1")), None);
        let range = |ts: i64| proto::sync_action_value::SyncActionMessageRange {
            last_message_timestamp: Some(ts),
            ..Default::default()
        };
        apply(vec![mutation(
            &["clearChat", CHAT, "1", "0"],
            Set,
            proto::SyncActionValue {
                clear_chat_action: Some(proto::sync_action_value::ClearChatAction {
                    message_range: Some(range(1500)),
                }),
                ..Default::default()
            },
        )])
        .await;
        assert_eq!(stored(&auth, &key(CHAT, None, false, "C2")), None);
        assert!(stored(&auth, &key(CHAT, None, false, "C3")).is_some());
        apply(vec![mutation(
            &["deleteChat", CHAT, "1"],
            Set,
            proto::SyncActionValue {
                delete_chat_action: Some(proto::sync_action_value::DeleteChatAction {
                    message_range: None,
                }),
                ..Default::default()
            },
        )])
        .await;
        assert_eq!(stored(&auth, &key(CHAT, None, false, "C3")), None);
        // Either the index or the action names a delete: each alone is enough.
        let remember = |chat: &str, id: &str, ts: Option<u64>| {
            store.remember(
                &key(chat, Some("300@s.whatsapp.net"), false, id),
                Some(&with_secret(1)),
                ts,
                None,
                Some(ME),
            )
        };
        let found = |chat: &str, id: &str| {
            stored(&auth, &key(chat, Some("300@s.whatsapp.net"), false, id)).is_some()
        };
        for (chat, id, ts) in [
            (GROUP, "D1", Some(1000)),
            (GROUP, "D2", Some(1000)),
            ("g3@g.us", "E1", Some(1000)),
            ("g3@g.us", "E2", None),
            ("g4@g.us", "F1", Some(1000)),
            ("g5@g.us", "F2", Some(1000)),
        ] {
            remember(chat, id, ts);
        }
        let other = proto::SyncActionValue {
            timestamp: Some(1),
            ..Default::default()
        };
        let index_only = |index: &[&str]| mutation(index, Set, other.clone());
        let action_only =
            |index: &[&str], value: proto::SyncActionValue| mutation(index, Set, value);
        apply(vec![index_only(&[
            "deleteMessageForMe",
            GROUP,
            "D1",
            "0",
            "300@s.whatsapp.net",
        ])])
        .await;
        assert!(!found(GROUP, "D1") && found(GROUP, "D2"));
        apply(vec![action_only(
            &["x", GROUP, "D2", "0", "300@s.whatsapp.net"],
            proto::SyncActionValue {
                delete_message_for_me_action: Some(Default::default()),
                ..Default::default()
            },
        )])
        .await;
        assert!(!found(GROUP, "D2"));
        // A negative bound covers only messages without a send time.
        apply(vec![action_only(
            &["x", "g3@g.us", "1", "0"],
            proto::SyncActionValue {
                clear_chat_action: Some(proto::sync_action_value::ClearChatAction {
                    message_range: Some(range(-1)),
                }),
                ..Default::default()
            },
        )])
        .await;
        assert!(found("g3@g.us", "E1") && !found("g3@g.us", "E2"));
        apply(vec![index_only(&["clearChat", "g3@g.us", "1", "0"])]).await;
        assert!(!found("g3@g.us", "E1"));
        apply(vec![index_only(&["deleteChat", "g4@g.us", "1"])]).await;
        assert!(!found("g4@g.us", "F1") && found("g5@g.us", "F2"));
        apply(vec![action_only(
            &["x", "g5@g.us"],
            proto::SyncActionValue {
                delete_chat_action: Some(proto::sync_action_value::DeleteChatAction {
                    message_range: None,
                }),
                ..Default::default()
            },
        )])
        .await;
        assert!(!found("g5@g.us", "F2"));
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

fn collection(request: &BinaryNode) -> &BinaryNode {
    request.child("sync").unwrap().child("collection").unwrap()
}
/// Our own delete-for-me patch drops the secret also when own events are off.
#[tokio::test]
async fn our_own_patch_drops_the_secret_with_own_events_off() {
    timeout(Duration::from_secs(10), async {
        let auth = account(true);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = config(&listener);
        config.emit_own_events = false;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            loop {
                let node = peer.read().await;
                if node.tag != "iq" {
                    continue;
                }
                if node.child("sync").is_some() && collection(&node).child("patch").is_none() {
                    let name = collection(&node).attrs["name"].clone();
                    peer.send(
                        BinaryNode::new("iq")
                            .attr("id", &node.attrs["id"])
                            .attr("type", "result")
                            .with_content(NodeContent::Children(vec![
                                BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                                    BinaryNode::new("collection").attr("name", name),
                                ])),
                            ])),
                    )
                    .await;
                } else {
                    peer.result(&node).await;
                }
            }
        });
        let (socket, _events) = Socket::connect(config, auth.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let target = key(CHAT, None, false, "C1");
        Store::new(auth.clone()).remember(
            &target,
            Some(&with_secret(1)),
            Some(1000),
            None,
            Some(ME),
        );
        socket
            .chat_modify(
                ChatModification::DeleteForMe {
                    delete_media: false,
                    key: target.clone(),
                    timestamp: 1000,
                },
                CHAT,
            )
            .await
            .unwrap();
        assert_eq!(stored(&auth, &target), None);
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

/// The secrets of synced history messages and of placeholder resends.
#[tokio::test]
async fn history_and_placeholder_resends_keep_their_secrets() {
    timeout(Duration::from_secs(10), async {
        let auth = account(false);
        let (socket, mut events, server) = connected(auth.clone()).await;
        use messages::own::UpsertKind::Notify;
        use proto::message::protocol_message::Type;
        let history = proto::HistorySync {
            sync_type: 3,
            conversations: vec![proto::Conversation {
                id: CHAT.into(),
                messages: vec![proto::HistorySyncMsg {
                    message: Some(proto::WebMessageInfo {
                        key: Some(key(CHAT, None, false, "H1")),
                        message: Some(with_secret(1)),
                        message_timestamp: Some(15),
                        ..Default::default()
                    }),
                    msg_order_id: None,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut zlib = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        zlib.write_all(&history.encode_to_vec()).unwrap();
        let notification = proto::Message {
            protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                r#type: Some(Type::HistorySyncNotification as i32),
                history_sync_notification: Some(proto::message::HistorySyncNotification {
                    sync_type: Some(3),
                    initial_hist_bootstrap_inline_payload: Some(zlib.finish().unwrap()),
                    chunk_order: Some(0),
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        socket
            .upsert_message(
                &envelope(key(ME, None, true, "HISTORY"), notification, 1000),
                Notify,
            )
            .await
            .unwrap();
        loop {
            if let Event::MessagingHistorySet(set) = events.recv().await.unwrap() {
                assert_eq!(set.data.messages.len(), 1);
                break;
            }
        }
        assert_eq!(
            stored(&auth, &key(CHAT, None, false, "H1")),
            Some((1, Some(15)))
        );

        use proto::message::peer_data_operation_request_response_message::{
            PeerDataOperationResult, peer_data_operation_result::PlaceholderMessageResendResponse,
        };
        let resent = proto::WebMessageInfo {
            key: Some(key(CHAT, None, false, "PH1")),
            message: Some(with_secret(2)),
            message_timestamp: Some(20),
            ..Default::default()
        };
        let response = proto::Message {
            protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                r#type: Some(Type::PeerDataOperationRequestResponseMessage as i32),
                peer_data_operation_request_response_message: Some(
                    proto::message::PeerDataOperationRequestResponseMessage {
                        stanza_id: Some("REQ".into()),
                        peer_data_operation_result: vec![PeerDataOperationResult {
                            placeholder_message_resend_response: Some(
                                PlaceholderMessageResendResponse {
                                    web_message_info_bytes: Some(resent.encode_to_vec()),
                                },
                            ),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                ),
                ..Default::default()
            })),
            ..Default::default()
        };
        socket
            .upsert_message(
                &envelope(key(ME, None, true, "PDO"), response, 1001),
                Notify,
            )
            .await
            .unwrap();
        assert_eq!(
            stored(&auth, &key(CHAT, None, false, "PH1")),
            Some((2, Some(20)))
        );
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}
