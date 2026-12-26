//! Scheduled messages through the socket (upstream 7.2.4, #3163), the scenarios of
//! upstream's `__tests__/Socket/scheduled-messages.test.ts`.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    proto, scheduled,
    signal::{direct, mapping::Mapping},
    socket::{Config, Event, Socket},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use prost::Message as _;
use serde_json::json;
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    sync::broadcast::Receiver,
    time::{Duration, timeout},
};

const SENDER: &str = "100000000000002@lid";
const SENDER_PN: &str = "15550000002@s.whatsapp.net";
const OTHER: &str = "100000000000003@lid";
const SCHEDULED_AT: u64 = 1_900_000_000;

struct Scheduled {
    reveal_key: [u8; 32],
    outer: proto::Message,
    outer_secret: Vec<u8>,
}
fn make_scheduled(text: &str, reveal_key_id: &str, seed: u8) -> Scheduled {
    let reveal_key = [seed; 32];
    let iv = [seed.wrapping_add(1); 12];
    let inner = proto::Message {
        conversation: Some(text.into()),
        ..Default::default()
    };
    let payload = crypto::aes_encrypt_gcm(&inner.encode_to_vec(), &reveal_key, &iv, &[]).unwrap();
    let outer_secret = vec![seed.wrapping_add(2); 32];
    let outer = proto::Message {
        conditional_reveal_message: Some(Box::new(proto::message::ConditionalRevealMessage {
            enc_iv: Some(iv.to_vec()),
            enc_payload: Some(payload),
            reveal_key_id: Some(reveal_key_id.into()),
            conditional_reveal_message_type: Some(
                proto::message::conditional_reveal_message::ConditionalRevealMessageType::ScheduledMessage
                    as i32,
            ),
        })),
        message_context_info: Some(proto::MessageContextInfo {
            message_secret: Some(outer_secret.clone()),
            ..Default::default()
        }),
        ..Default::default()
    };
    Scheduled {
        reveal_key,
        outer,
        outer_secret,
    }
}
fn url_safe(key: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key)
}
fn stanza(id: &str, from: &str, message: &proto::Message) -> BinaryNode {
    BinaryNode::new("message")
        .attr("id", id)
        .attr("from", from)
        .attr("type", "text")
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("plaintext").with_content(NodeContent::Bytes(message.encode_to_vec())),
        ]))
}
fn with_child(node: BinaryNode, child: BinaryNode) -> BinaryNode {
    let mut children = node.all_children().to_vec();
    children.push(child);
    node.with_content(NodeContent::Children(children))
}
fn mex(op_name: &str, data: serde_json::Value) -> BinaryNode {
    BinaryNode::new("notification")
        .attr("from", "s.whatsapp.net")
        .attr("type", "mex")
        .attr("id", format!("n-{op_name}"))
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("update")
                .attr("op_name", op_name)
                .with_content(NodeContent::Bytes(
                    serde_json::json!({ "data": data }).to_string().into_bytes(),
                )),
        ]))
}
fn reveal(chat: &str, key: &[u8], rkid: &str, st: Option<&str>) -> BinaryNode {
    let mut payload = serde_json::json!({"chat_jid": chat, "rk": url_safe(key), "rkid": rkid});
    if let Some(st) = st {
        payload["st"] = st.into();
    }
    mex(
        "NotificationScheduledMessageReveal",
        serde_json::json!({ "xwa2_notify_scheduled_message_reveal": payload }),
    )
}
fn post(rkid: &str, status: &str) -> BinaryNode {
    mex(
        "NotificationScheduledMessagePost",
        serde_json::json!({"xwa2_notify_scheduled_message_post": {"rkid": rkid, "status": status}}),
    )
}

struct Harness {
    socket: Socket,
    events: Receiver<Event>,
    server: tokio::task::JoinHandle<()>,
    auth: SqliteAuthStore,
    _temp: tempfile::TempDir,
    upserts: Vec<proto::WebMessageInfo>,
    statuses: Vec<(proto::MessageKey, proto::web_message_info::Status)>,
    revoked: Vec<proto::MessageKey>,
    /// The events as upstream's JSON, as the connector publishes them.
    json: Vec<(&'static str, serde_json::Value)>,
    notices: Vec<scheduled::Notice>,
}
impl Harness {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let auth = SqliteAuthStore::open(temp.path()).unwrap();
        let mut creds = auth.load_credentials().unwrap();
        creds.me = Some(Contact {
            id: "15550000001:1@s.whatsapp.net".into(),
            lid: Some("100000000000001:1@lid".into()),
            name: Some("Test User".into()),
            ..Default::default()
        });
        auth.save_credentials(&creds).unwrap();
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
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "100000000000001:1@lid"))
                .await;
            peer.closed().await;
        });
        let (socket, events) = Socket::connect(config, auth.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        Self {
            socket,
            events,
            server,
            auth,
            _temp: temp,
            upserts: vec![],
            statuses: vec![],
            revoked: vec![],
            json: vec![],
            notices: vec![],
        }
    }
    fn collect(&mut self) {
        while let Ok(event) = self.events.try_recv() {
            self.json.extend(event.upstream().unwrap());
            match event {
                Event::MessagesUpserted(upsert) => self.upserts.extend(upsert.messages),
                Event::ScheduledMessage(notice) => self.notices.push(notice),
                Event::MessagesUpdated(updates) => self
                    .statuses
                    .extend(updates.into_iter().map(|u| (u.key, u.status))),
                // A revoke: `message: null` with the REVOKE stub.
                Event::MessageUpdates(updates) => {
                    for update in updates {
                        let value = update.update_value();
                        // Buffered status updates are flushed as message updates.
                        if let Some(status) = value["status"].as_i64() {
                            self.statuses.push((
                                update.key.clone(),
                                proto::web_message_info::Status::try_from(status as i32).unwrap(),
                            ));
                        }
                        if value["messageStubType"]
                            == proto::web_message_info::StubType::Revoke as i32
                            && value["message"].is_null()
                        {
                            self.revoked.push(update.key.clone());
                        }
                    }
                }
                _ => {}
            }
        }
    }
    async fn receive(&mut self, node: BinaryNode) {
        self.socket.forget_processed_messages();
        self.socket.buffer_events();
        self.socket.handle_message(&node).await.unwrap();
        self.socket.flush_events().unwrap();
        self.collect();
    }
    async fn notify(&mut self, node: BinaryNode) {
        self.socket.buffer_events();
        self.socket.handle_notification(&node).await.unwrap();
        self.socket.flush_events().unwrap();
        self.collect();
    }
    async fn end(self) {
        self.socket.close().await.unwrap();
        self.server.await.unwrap();
    }
}
fn text(message: &proto::WebMessageInfo) -> Option<&str> {
    message.message.as_ref()?.conversation.as_deref()
}

#[tokio::test]
async fn a_scheduled_message_is_revealed_when_its_key_arrives() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new().await;
        let s = make_scheduled("see you at 9", "rkid-1", 1);
        t.receive(stanza("sched-1", SENDER, &s.outer)).await;
        assert_eq!(t.upserts.len(), 1);
        let held = t.upserts[0].message.as_ref().unwrap();
        assert_eq!(
            held.conditional_reveal_message
                .as_ref()
                .unwrap()
                .reveal_key_id
                .as_deref(),
            Some("rkid-1")
        );
        let st = SCHEDULED_AT.to_string();
        t.notify(reveal(SENDER, &s.reveal_key, "rkid-1", Some(&st)))
            .await;
        assert_eq!(t.upserts.len(), 2);
        let revealed = &t.upserts[1];
        let key = revealed.key.as_ref().unwrap();
        assert_eq!(key.id.as_deref(), Some("sched-1"));
        assert_eq!(key.remote_jid.as_deref(), Some(SENDER));
        assert_eq!(text(revealed), Some("see you at 9"));
        assert_eq!(
            revealed
                .message
                .as_ref()
                .unwrap()
                .message_context_info
                .as_ref()
                .unwrap()
                .message_secret,
            Some(s.outer_secret.clone())
        );
        assert_eq!(revealed.message_timestamp, Some(SCHEDULED_AT));
        // Upstream fills the secret into a plain object: a Buffer in JSON, where
        // the placeholder's decoded message has base64.
        let buffer = json!({"type":"Buffer","data":s.outer_secret});
        let upserts: Vec<_> = t
            .json
            .iter()
            .filter(|(name, _)| *name == "messages.upsert")
            .map(|(_, v)| &v["messages"][0]["message"])
            .collect();
        assert_eq!(upserts.len(), 2);
        assert_eq!(
            upserts[0]["messageContextInfo"]["messageSecret"],
            json!(BASE64.encode(&s.outer_secret))
        );
        assert_eq!(upserts[1]["messageContextInfo"]["messageSecret"], buffer);
        assert_eq!(upserts[1]["conversation"], "see you at 9");
        let chat = t
            .json
            .iter()
            .rev()
            .find(|(name, v)| *name == "chats.update" && v[0].get("messages").is_some())
            .map(|(_, v)| &v[0]["messages"][0]["message"])
            .unwrap();
        assert_eq!(
            chat["message"]["messageContextInfo"]["messageSecret"],
            buffer
        );
        assert_eq!(chat["key"]["id"], "sched-1");
        // A second reveal finds nothing to show.
        t.notify(reveal(SENDER, &s.reveal_key, "rkid-1", Some(&st)))
            .await;
        assert_eq!(t.upserts.len(), 2);
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_key_that_came_first_reveals_the_message_at_once() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new().await;
        let s = make_scheduled("early key", "rkid-2", 2);
        t.notify(reveal(SENDER, &s.reveal_key, "rkid-2", None))
            .await;
        t.receive(stanza("sched-2", SENDER, &s.outer)).await;
        assert_eq!(t.upserts.len(), 1);
        assert_eq!(
            t.upserts[0].key.as_ref().unwrap().id.as_deref(),
            Some("sched-2")
        );
        assert_eq!(text(&t.upserts[0]), Some("early key"));
        assert!(
            t.upserts[0]
                .message
                .as_ref()
                .unwrap()
                .conditional_reveal_message
                .is_none()
        );
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn the_chat_is_matched_by_lid_when_the_reveal_names_the_phone_number() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new().await;
        direct::Repository::new(t.auth.clone())
            .lid_mapping()
            .store_mappings(&[Mapping {
                lid: SENDER.into(),
                pn: SENDER_PN.into(),
            }])
            .unwrap();
        let s = make_scheduled("pn chat", "rkid-3", 3);
        t.receive(stanza("sched-3", SENDER, &s.outer)).await;
        t.notify(reveal(SENDER_PN, &s.reveal_key, "rkid-3", None))
            .await;
        assert_eq!(
            t.upserts.iter().map(text).collect::<Vec<_>>(),
            vec![None, Some("pn chat")]
        );
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_reveal_for_another_chat_is_ignored() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new().await;
        let s = make_scheduled("wrong chat", "rkid-4", 4);
        t.receive(stanza("sched-4", SENDER, &s.outer)).await;
        t.notify(reveal(OTHER, &s.reveal_key, "rkid-4", None)).await;
        assert_eq!(t.upserts.len(), 1);
        // The message still waits for a reveal in its own chat.
        t.notify(reveal(SENDER, &s.reveal_key, "rkid-4", None))
            .await;
        assert_eq!(text(&t.upserts[1]), Some("wrong chat"));
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn your_own_scheduled_message_is_shown_once_posted_and_a_failed_one_is_marked() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new().await;
        let own_stanza = |id: &str, rkid: &str, s: &Scheduled| {
            let node = stanza(
                id,
                "100000000000001:2@lid",
                &proto::Message {
                    device_sent_message: Some(Box::new(proto::message::DeviceSentMessage {
                        destination_jid: Some(SENDER.into()),
                        message: Some(Box::new(s.outer.clone())),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
            )
            .attr("recipient", SENDER);
            with_child(
                node,
                BinaryNode::new("meta")
                    .attr("type", "scheduled_message")
                    .attr("st", SCHEDULED_AT.to_string())
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("key")
                            .attr("rkid", rkid)
                            .with_content(NodeContent::Bytes(s.reveal_key.to_vec())),
                    ])),
            )
        };
        let own = make_scheduled("from my phone", "rkid-5", 5);
        t.receive(own_stanza("sched-5", "rkid-5", &own)).await;
        assert_eq!(t.upserts.len(), 1);
        // Not upstream: the key goes out at once, for a caller that outlives this socket.
        assert_eq!(
            t.notices,
            vec![scheduled::Notice::Key {
                chat: Some(SENDER.into()),
                reveal_key_id: "rkid-5".into(),
                reveal_key: scheduled::RevealKey(own.reveal_key),
                timestamp: SCHEDULED_AT,
                own: true,
            }]
        );
        assert_eq!(t.upserts[0].key.as_ref().unwrap().from_me, Some(true));
        // The reveal notification is for recipients; your own message waits for the post.
        t.notify(reveal(SENDER, &own.reveal_key, "rkid-5", None))
            .await;
        assert_eq!(t.upserts.len(), 1);
        t.notify(post("rkid-5", "SUCCESS")).await;
        assert_eq!(t.upserts.len(), 2);
        let key = t.upserts[1].key.as_ref().unwrap();
        assert_eq!(key.id.as_deref(), Some("sched-5"));
        assert_eq!(key.from_me, Some(true));
        assert_eq!(key.remote_jid.as_deref(), Some(SENDER));
        assert_eq!(text(&t.upserts[1]), Some("from my phone"));
        assert_eq!(t.upserts[1].message_timestamp, Some(SCHEDULED_AT));

        let failed = make_scheduled("never sent", "rkid-6", 6);
        t.receive(own_stanza("sched-6", "rkid-6", &failed)).await;
        t.notify(post("rkid-6", "FAILED")).await;
        assert_eq!(t.upserts.len(), 3);
        assert!(t.statuses.iter().any(|(key, status)| {
            key.id.as_deref() == Some("sched-6")
                && *status == proto::web_message_info::Status::Error
        }));
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn an_unscheduled_message_is_removed_and_never_revealed() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new().await;
        let s = make_scheduled("cancelled", "rkid-7", 7);
        t.receive(stanza("sched-7", SENDER, &s.outer)).await;
        let unschedule = stanza(
            "unsched-7",
            SENDER,
            &proto::Message {
                protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                    key: Some(proto::MessageKey {
                        remote_jid: Some(SENDER.into()),
                        from_me: Some(true),
                        id: Some("sched-7".into()),
                        participant: None,
                    }),
                    r#type: Some(proto::message::protocol_message::Type::MessageUnschedule as i32),
                    ..Default::default()
                })),
                ..Default::default()
            },
        )
        .attr("edit", "7");
        let unschedule = with_child(
            unschedule,
            BinaryNode::new("meta")
                .attr("type", "scheduled_message")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("key").attr("rkid", "rkid-7"),
                ])),
        );
        t.receive(unschedule).await;
        assert!(
            t.revoked
                .iter()
                .any(|key| key.id.as_deref() == Some("sched-7"))
        );
        t.notify(reveal(SENDER, &s.reveal_key, "rkid-7", None))
            .await;
        assert!(t.upserts.iter().all(|m| text(m) != Some("cancelled")));
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn after_a_restart_the_key_is_emitted_and_reveals_the_kept_placeholder() {
    timeout(Duration::from_secs(10), async {
        let st = SCHEDULED_AT.to_string();
        let s = make_scheduled("kept by the caller", "rkid-8", 8);
        // Without a restart the socket reveals it and emits no notice.
        let mut t = Harness::new().await;
        t.receive(stanza("sched-8", SENDER, &s.outer)).await;
        t.notify(reveal(SENDER, &s.reveal_key, "rkid-8", Some(&st)))
            .await;
        assert_eq!(t.upserts.len(), 2);
        assert!(t.notices.is_empty());
        let placeholder = t.upserts[0].clone();
        let by_socket = t.upserts[1].clone();
        t.end().await;
        // A caller revealing the placeholder it kept gets the socket's message.
        let revealed = scheduled::reveal(&placeholder, &s.reveal_key, SCHEDULED_AT).unwrap();
        assert_eq!(revealed.message, by_socket);
        assert!(revealed.plain_context_info);
        assert_eq!(
            scheduled::reveal(&by_socket, &s.reveal_key, SCHEDULED_AT),
            Err(scheduled::RevealError::NotScheduled)
        );

        // After a restart the socket has nothing waiting: the key and the post go to the caller.
        let mut t = Harness::new().await;
        t.notify(reveal(SENDER, &s.reveal_key, "rkid-8", Some(&st)))
            .await;
        t.notify(post("rkid-9", "SUCCESS")).await;
        assert!(t.upserts.is_empty());
        assert_eq!(
            t.notices,
            vec![
                scheduled::Notice::Key {
                    chat: Some(SENDER.into()),
                    reveal_key_id: "rkid-8".into(),
                    reveal_key: scheduled::RevealKey(s.reveal_key),
                    timestamp: SCHEDULED_AT,
                    own: false,
                },
                scheduled::Notice::Posted {
                    reveal_key_id: "rkid-9".into(),
                    status: "SUCCESS".into(),
                },
            ]
        );
        let key = t
            .json
            .iter()
            .find(|(name, _)| *name == "scheduled-message.key")
            .unwrap();
        assert_eq!(
            key.1,
            json!({
                "revealKeyId": "rkid-8",
                "revealKey": BASE64.encode(s.reveal_key),
                "timestamp": SCHEDULED_AT,
                "own": false,
                "chat": SENDER,
            })
        );
        let posted = t
            .json
            .iter()
            .find(|(name, _)| *name == "scheduled-message.post")
            .unwrap();
        assert_eq!(
            posted.1,
            json!({"revealKeyId": "rkid-9", "status": "SUCCESS"})
        );
        // The key is never printed.
        assert!(format!("{:?}", t.notices).contains("RevealKey(<redacted>)"));
        t.end().await;
    })
    .await
    .unwrap();
}

/// Upstream 7.3.1: the revealed message's secret is kept, with the time it
/// was scheduled for; the placeholder's was kept with its arrival time.
#[tokio::test]
async fn a_revealed_message_keeps_its_secret_at_the_scheduled_time() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new().await;
        let s = make_scheduled("later", "rkid-secret", 4);
        let key = proto::MessageKey {
            remote_jid: Some(SENDER.into()),
            from_me: Some(false),
            id: Some("sched-secret".into()),
            participant: None,
        };
        let stored = |auth: &SqliteAuthStore| {
            baileys_rs::messages::secrets::Store::new(auth.clone())
                .get(&key, Some("15550000001:1@s.whatsapp.net"), 1)
                .map(|p| (p.message_secret.clone(), p.timestamp_s))
        };
        t.receive(stanza("sched-secret", SENDER, &s.outer)).await;
        assert_eq!(
            stored(&t.auth),
            Some((s.outer_secret.clone(), Some(1_700_000_000)))
        );
        let st = SCHEDULED_AT.to_string();
        t.notify(reveal(SENDER, &s.reveal_key, "rkid-secret", Some(&st)))
            .await;
        assert_eq!(t.upserts.len(), 2);
        assert_eq!(
            stored(&t.auth),
            Some((s.outer_secret.clone(), Some(SCHEDULED_AT)))
        );
        t.end().await;
    })
    .await
    .unwrap();
}
