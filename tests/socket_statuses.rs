//! Statuses on the socket (upstream 7.3.1, #2904, #3032): status-scoped
//! sessions (`Config::status_session_mode`), the receipts and keys of
//! `Config::status_stanzas`, `statusKind` and `isGroupStatus` in the JSON
//! either way, and received status reactions.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
#[allow(dead_code)]
#[path = "support/receipt_helpers.rs"]
mod support;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    messages::{self, status::StatusSessionMode},
    proto,
    signal::direct,
    socket::{Config, Event, Socket},
};
use prost::Message as _;
use serde_json::{Value, json};
use socket_peer::{Peer, ROOT_PRIVATE};
use support::hex;
use tokio::{
    net::TcpListener,
    sync::mpsc,
    time::{Duration, timeout},
};

const GROUP: &str = "120363000000000001@g.us";
const CONTACT: &str = "200:1@s.whatsapp.net";

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
/// A linked account (it has a device identity, which retry receipts need).
fn account() -> SqliteAuthStore {
    let store = SqliteAuthStore::in_memory().unwrap();
    let fixture: Value = serde_json::from_str(include_str!("fixtures/auth.json")).unwrap();
    let mut creds: Credentials = serde_json::from_value(fixture["empty"].clone()).unwrap();
    let fixture: Value = serde_json::from_str(include_str!("fixtures/connection.json")).unwrap();
    let node =
        baileys_rs::binary::decode(&hex(fixture["pair"][0]["stanza"].as_str().unwrap())).unwrap();
    baileys_rs::connection::configure_successful_pairing(&node, &creds)
        .unwrap()
        .apply(&mut creds);
    store.save_credentials(&creds).unwrap();
    store
}
/// A sender with its own session to us; two of them with the same identity
/// are a peer's chat and status ratchets.
fn sender(creds: &Credentials, identity: &Credentials) -> direct::Repository {
    let auth = SqliteAuthStore::in_memory().unwrap();
    auth.save_credentials(identity).unwrap();
    let repository = direct::Repository::new(auth);
    repository
        .inject_session(
            creds.me_id().unwrap(),
            &direct::Bundle {
                registration_id: creds.registration_id.into(),
                identity: baileys_rs::crypto::signal_public_key(&creds.signed_identity_key.public)
                    .unwrap()
                    .to_vec(),
                signed: direct::PublicPreKey {
                    id: creds.signed_pre_key.key_id,
                    public: baileys_rs::crypto::signal_public_key(
                        &creds.signed_pre_key.key_pair.public,
                    )
                    .unwrap()
                    .to_vec(),
                },
                signature: creds.signed_pre_key.signature.clone(),
                pre_key: None,
            },
        )
        .unwrap();
    repository
}
fn enc(repository: &direct::Repository, to: &str, text: &str) -> BinaryNode {
    let content = proto::Message {
        conversation: Some(text.into()),
        ..Default::default()
    };
    let encrypted = repository
        .encrypt(to, &messages::encode(&content).unwrap())
        .unwrap();
    BinaryNode::new("enc")
        .attr("v", "2")
        .attr(
            "type",
            if encrypted.kind == direct::MessageType::PreKey {
                "pkmsg"
            } else {
                "msg"
            },
        )
        .with_content(NodeContent::Bytes(encrypted.ciphertext))
}
fn plaintext(content: &proto::Message) -> BinaryNode {
    BinaryNode::new("plaintext").with_content(NodeContent::Bytes(content.encode_to_vec()))
}
fn stanza(tag: &str, id: &str, from: &str, participant: Option<&str>, t: u64) -> BinaryNode {
    let mut node = BinaryNode::new(tag)
        .attr("id", id)
        .attr("from", from)
        .attr("t", t.to_string());
    if let Some(participant) = participant {
        node = node.attr("participant", participant);
    }
    node
}
fn with(node: BinaryNode, children: Vec<BinaryNode>) -> BinaryNode {
    node.with_content(NodeContent::Children(children))
}

struct Rig {
    socket: Socket,
    events: tokio::sync::broadcast::Receiver<Event>,
    sent: mpsc::UnboundedReceiver<BinaryNode>,
    push: mpsc::UnboundedSender<BinaryNode>,
    auth: SqliteAuthStore,
}
async fn connect(auth: SqliteAuthStore, mode: StatusSessionMode, stanzas: bool) -> Rig {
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
        query_timeout: Duration::from_secs(3),
        initialize_session: false,
        retry_request_delay: Duration::ZERO,
        status_session_mode: mode,
        status_stanzas: stanzas,
        ..Default::default()
    };
    let (tx, sent) = mpsc::unbounded_channel();
    let (push, mut pushed) = mpsc::unbounded_channel::<BinaryNode>();
    tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        peer.send(BinaryNode::new("success")).await;
        loop {
            tokio::select! {
                node = peer.read() => {
                    if node.tag == "iq" {
                        peer.result(&node).await;
                    } else {
                        let _ = tx.send(node);
                    }
                }
                Some(node) = pushed.recv() => peer.send(node).await,
            }
        }
    });
    let (socket, events) = Socket::connect(config, auth.clone()).await.unwrap();
    socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
    Rig {
        socket,
        events,
        sent,
        push,
        auth,
    }
}
impl Rig {
    /// The receipt or ack the socket answers a stanza with.
    async fn answer(&mut self, id: &str) -> BinaryNode {
        timeout(Duration::from_secs(5), async {
            loop {
                let node = self.sent.recv().await.unwrap();
                if matches!(node.tag.as_str(), "receipt" | "ack")
                    && node.attrs.get("id").is_some_and(|i| i == id)
                {
                    return node;
                }
            }
        })
        .await
        .expect("an answer from the socket")
    }
    async fn upsert(&mut self, id: &str) -> (proto::WebMessageInfo, Value) {
        timeout(Duration::from_secs(5), async {
            loop {
                let event = self.events.recv().await.unwrap();
                if let Event::MessagesUpserted(upsert) = &event
                    && let Some(index) = upsert
                        .messages
                        .iter()
                        .position(|m| m.key.as_ref().and_then(|k| k.id.as_deref()) == Some(id))
                {
                    let json = event.upstream().unwrap()[0].1["messages"][index].clone();
                    return (upsert.messages[index].clone(), json);
                }
            }
        })
        .await
        .expect("the upsert")
    }
    fn status_row(&self, address: &str) -> bool {
        self.auth
            .transaction(|tx| tx.status_session(address))
            .unwrap()
            .is_some()
    }
    fn open_chat_base(&self, address: &str) -> Option<Vec<u8>> {
        direct::Repository::new(self.auth.clone())
            .session_info(&format!("{}@s.whatsapp.net", address.replace('.', ":")))
            .unwrap()
            .map(|(base, _)| base)
    }
}

/// A status marked `session_scope="status"` goes to the status session with
/// the mode on, leaving the chat session as it was; with it off, it lands on
/// the chat row, as before.
#[tokio::test]
async fn a_scoped_status_uses_the_status_session_only_with_the_mode_on() {
    for on in [true, false] {
        let auth = account();
        let creds = auth.load_credentials().unwrap();
        let me = creds.me_id().unwrap().to_owned();
        let identity = Credentials::generate().unwrap();
        let chat = sender(&creds, &identity);
        let status = sender(&creds, &identity);
        let mode = if on {
            StatusSessionMode::Receiver
        } else {
            StatusSessionMode::Disabled
        };
        let mut rig = connect(auth, mode, on).await;
        let t = now();
        rig.push
            .send(with(
                stanza("message", "CHAT", CONTACT, None, t),
                vec![enc(&chat, &me, "hello")],
            ))
            .unwrap();
        rig.answer("CHAT").await;
        let base = rig.open_chat_base("200.1");
        rig.push
            .send(with(
                stanza("message", "STATUS", "status@broadcast", Some(CONTACT), t),
                vec![
                    enc(&status, &me, "my status"),
                    BinaryNode::new("meta").attr("session_scope", "status"),
                ],
            ))
            .unwrap();
        let receipt = rig.answer("STATUS").await;
        let (message, json) = rig.upsert("STATUS").await;
        assert_eq!(
            message.message.unwrap().conversation.as_deref(),
            Some("my status")
        );
        assert_eq!(json["statusKind"], "personal");
        assert_eq!(receipt.tag, "receipt");
        assert_eq!(
            receipt.attrs.get("class").map(String::as_str),
            on.then_some("status")
        );
        assert_eq!(rig.status_row("200.1"), on);
        assert_eq!(
            rig.open_chat_base("200.1") == base,
            on,
            "the chat session is left alone"
        );
        // Each ratchet goes on.
        rig.push
            .send(with(
                stanza("message", "CHAT2", CONTACT, None, t),
                vec![enc(&chat, &me, "again")],
            ))
            .unwrap();
        let (message, _) = rig.upsert("CHAT2").await;
        assert_eq!(
            message.message.unwrap().conversation.as_deref(),
            Some("again")
        );
        rig.socket.close().await.unwrap();
    }
}

/// An undecryptable status is answered with a retry receipt of class
/// `status` with `status_stanzas`, without the class before.
#[tokio::test]
async fn a_status_retry_receipt_carries_the_status_class_with_the_flag() {
    for on in [true, false] {
        let mut rig = connect(account(), StatusSessionMode::Disabled, on).await;
        let garbage = BinaryNode::new("enc")
            .attr("type", "msg")
            .with_content(NodeContent::Bytes(vec![0x33, 1, 2, 3]));
        rig.push
            .send(with(
                stanza(
                    "message",
                    "BROKEN",
                    "status@broadcast",
                    Some(CONTACT),
                    now(),
                ),
                vec![garbage],
            ))
            .unwrap();
        let receipt = rig.answer("BROKEN").await;
        assert_eq!(receipt.attrs["type"], "retry");
        assert_eq!(
            receipt.attrs.get("class").map(String::as_str),
            on.then_some("status")
        );
        // Not for other chats.
        let garbage = BinaryNode::new("enc")
            .attr("type", "msg")
            .with_content(NodeContent::Bytes(vec![0x33, 1, 2, 3]));
        rig.push
            .send(with(
                stanza("message", "DM", CONTACT, None, now()),
                vec![garbage],
            ))
            .unwrap();
        let receipt = rig.answer("DM").await;
        assert_eq!(receipt.attrs["type"], "retry");
        assert_eq!(receipt.attrs.get("class"), None);
        rig.socket.close().await.unwrap();
    }
}

/// A `<status>` stanza from a person is NACKed 487 with `status_stanzas`;
/// before, it was handled as a message.
#[tokio::test]
async fn a_status_stanza_from_elsewhere_is_refused_with_the_flag() {
    for on in [true, false] {
        let mut rig = connect(account(), StatusSessionMode::Disabled, on).await;
        let text = proto::Message {
            conversation: Some("odd".into()),
            ..Default::default()
        };
        rig.push
            .send(with(
                stanza("status", "ODD", CONTACT, None, now()),
                vec![plaintext(&text)],
            ))
            .unwrap();
        let answer = rig.answer("ODD").await;
        if on {
            assert_eq!(answer.tag, "ack");
            assert_eq!(answer.attrs.get("error").map(String::as_str), Some("487"));
            assert_eq!(answer.attrs["class"], "status");
        } else {
            assert_eq!(answer.tag, "receipt");
        }
        rig.socket.close().await.unwrap();
    }
}

/// A reaction to a group status carries `<meta is_group_status>`: it is
/// `isGroupStatus` either way, and its receipt has class `status` with the
/// flag. A group status post in a `<status>` stanza is `statusKind: group`.
#[tokio::test]
async fn group_statuses_are_flagged_and_answered_as_upstream() {
    for on in [true, false] {
        let mut rig = connect(account(), StatusSessionMode::Disabled, on).await;
        let t = now();
        let post = proto::Message {
            group_status_message_v2: Some(Box::new(proto::message::FutureProofMessage {
                message: Some(Box::new(proto::Message {
                    conversation: Some("group post".into()),
                    ..Default::default()
                })),
            })),
            ..Default::default()
        };
        rig.push
            .send(with(
                stanza("status", "POST", GROUP, Some(CONTACT), t),
                vec![plaintext(&post)],
            ))
            .unwrap();
        let receipt = rig.answer("POST").await;
        assert_eq!(
            receipt.attrs.get("class").map(String::as_str),
            on.then_some("status")
        );
        let (_, json) = rig.upsert("POST").await;
        assert_eq!(
            (&json["statusKind"], &json["isGroupStatus"]),
            (&json!("group"), &json!(true))
        );
        let reaction = proto::Message {
            reaction_message: Some(proto::message::ReactionMessage {
                key: Some(proto::MessageKey {
                    remote_jid: Some(GROUP.into()),
                    id: Some("POST".into()),
                    participant: Some(CONTACT.into()),
                    ..Default::default()
                }),
                text: Some("🔥".into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        rig.push
            .send(with(
                stanza("message", "REACT", GROUP, Some(CONTACT), t).attr("type", "reaction"),
                vec![
                    BinaryNode::new("meta").attr("is_group_status", "true"),
                    plaintext(&reaction),
                ],
            ))
            .unwrap();
        let receipt = rig.answer("REACT").await;
        assert_eq!(
            receipt.attrs.get("class").map(String::as_str),
            on.then_some("status")
        );
        let (_, json) = rig.upsert("REACT").await;
        assert_eq!(json["isGroupStatus"], true);
        assert!(json.get("statusKind").is_none());
        // A wrapped post in a plain group <message> gets no class.
        rig.push
            .send(with(
                stanza("message", "WRAPPED", GROUP, Some(CONTACT), t),
                vec![plaintext(&post)],
            ))
            .unwrap();
        let receipt = rig.answer("WRAPPED").await;
        assert_eq!(receipt.attrs.get("class"), None);
        let (_, json) = rig.upsert("WRAPPED").await;
        assert_eq!(
            (&json["statusKind"], &json["isGroupStatus"]),
            (&json!("group"), &json!(true))
        );
        rig.socket.close().await.unwrap();
    }
}

/// An undecryptable group status older than a day is acked without a retry
/// with the flag, as a personal one always is.
#[tokio::test]
async fn an_expired_group_status_is_not_retried_with_the_flag() {
    for on in [true, false] {
        let mut rig = connect(account(), StatusSessionMode::Disabled, on).await;
        let garbage = BinaryNode::new("enc")
            .attr("type", "skmsg")
            .with_content(NodeContent::Bytes(vec![1, 2, 3]));
        rig.push
            .send(with(
                stanza("status", "OLD", GROUP, Some(CONTACT), now() - 2 * 86400),
                vec![garbage],
            ))
            .unwrap();
        let answer = rig.answer("OLD").await;
        if on {
            assert_eq!(answer.tag, "ack");
            assert_eq!(answer.attrs.get("error"), None);
        } else {
            assert_eq!(answer.attrs.get("type").map(String::as_str), Some("retry"));
        }
        rig.socket.close().await.unwrap();
    }
}

/// A contact's reaction to our status arrives pairwise from status@broadcast
/// and becomes `messages.reaction` with the status's key from our side, as
/// upstream's `cleanMessage` turns it (the attribute-only sender-key `<enc>`
/// a status reaction carries is skipped).
#[tokio::test]
async fn a_reaction_to_our_status_is_a_reaction_event() {
    let auth = account();
    let creds = auth.load_credentials().unwrap();
    let me = creds.me_id().unwrap().to_owned();
    let mut rig = connect(auth, StatusSessionMode::Disabled, false).await;
    let reaction = proto::Message {
        reaction_message: Some(proto::message::ReactionMessage {
            key: Some(proto::MessageKey {
                remote_jid: Some("status@broadcast".into()),
                from_me: Some(false),
                id: Some("MY_STATUS".into()),
                participant: Some(me.clone()),
            }),
            text: Some("😍".into()),
            ..Default::default()
        }),
        ..Default::default()
    };
    rig.push
        .send(with(
            stanza("message", "LIKE", "status@broadcast", Some(CONTACT), now())
                .attr("type", "reaction"),
            vec![
                BinaryNode::new("meta").attr("content_type", "add_on"),
                plaintext(&reaction),
                BinaryNode::new("enc").attr("v", "2").attr("type", "skmsg"),
            ],
        ))
        .unwrap();
    let receipt = rig.answer("LIKE").await;
    assert_eq!(receipt.tag, "receipt");
    let reactions = timeout(Duration::from_secs(5), async {
        loop {
            if let Event::MessageReactions(values) = rig.events.recv().await.unwrap() {
                return values;
            }
        }
    })
    .await
    .unwrap();
    let key = reactions[0].key.as_ref().unwrap();
    assert_eq!(key.remote_jid.as_deref(), Some("status@broadcast"));
    assert_eq!(key.id.as_deref(), Some("MY_STATUS"));
    assert_eq!(key.from_me, Some(true));
    assert_eq!(reactions[0].reaction.text.as_deref(), Some("😍"));
    rig.socket.close().await.unwrap();
}

/// With status sessions, a status that keeps failing recreates the
/// author's status session, not its chat session (upstream 7.3.1's retry
/// receipt); before, the check looked at status@broadcast and did nothing.
#[tokio::test]
async fn a_failing_scoped_status_recreates_only_the_status_session() {
    for on in [true, false] {
        let auth = account();
        let creds = auth.load_credentials().unwrap();
        let me = creds.me_id().unwrap().to_owned();
        let identity = Credentials::generate().unwrap();
        let chat = sender(&creds, &identity);
        let status = sender(&creds, &identity);
        let mode = if on {
            StatusSessionMode::Receiver
        } else {
            StatusSessionMode::Disabled
        };
        let mut rig = connect(auth, mode, false).await;
        let t = now();
        let scoped = || BinaryNode::new("meta").attr("session_scope", "status");
        rig.push
            .send(with(
                stanza("message", "CHAT", CONTACT, None, t),
                vec![enc(&chat, &me, "hello")],
            ))
            .unwrap();
        rig.answer("CHAT").await;
        rig.push
            .send(with(
                stanza("message", "STATUS", "status@broadcast", Some(CONTACT), t),
                vec![enc(&status, &me, "my status"), scoped()],
            ))
            .unwrap();
        rig.answer("STATUS").await;
        assert_eq!(rig.status_row("200.1"), on);
        for count in ["1", "2"] {
            let garbage = BinaryNode::new("enc")
                .attr("type", "msg")
                .with_content(NodeContent::Bytes(vec![0x33, 1, 2, 3]));
            rig.push
                .send(with(
                    stanza("message", "BAD", "status@broadcast", Some(CONTACT), t),
                    vec![garbage, scoped()],
                ))
                .unwrap();
            let receipt = rig.answer("BAD").await;
            assert_eq!(receipt.attrs["type"], "retry");
            assert_eq!(receipt.child("retry").unwrap().attrs["count"], count);
        }
        assert!(!rig.status_row("200.1"), "the status session was recreated");
        assert!(
            rig.open_chat_base("200.1").is_some(),
            "the chat session stays"
        );
        rig.socket.close().await.unwrap();
    }
}

/// The chat and the status session of one sender have separate recreation
/// cooldowns: recreating the chat session doesn't hold back the status one.
#[tokio::test]
async fn chat_and_status_sessions_recreate_on_their_own_cooldowns() {
    let auth = account();
    let creds = auth.load_credentials().unwrap();
    let me = creds.me_id().unwrap().to_owned();
    let identity = Credentials::generate().unwrap();
    let chat = sender(&creds, &identity);
    let status = sender(&creds, &identity);
    let mut rig = connect(auth, StatusSessionMode::Receiver, false).await;
    let t = now();
    let scoped = || BinaryNode::new("meta").attr("session_scope", "status");
    let garbage = || {
        BinaryNode::new("enc")
            .attr("type", "msg")
            .with_content(NodeContent::Bytes(vec![0x33, 1, 2, 3]))
    };
    rig.push
        .send(with(
            stanza("message", "CHAT", CONTACT, None, t),
            vec![enc(&chat, &me, "hello")],
        ))
        .unwrap();
    rig.answer("CHAT").await;
    rig.push
        .send(with(
            stanza("message", "STATUS", "status@broadcast", Some(CONTACT), t),
            vec![enc(&status, &me, "my status"), scoped()],
        ))
        .unwrap();
    rig.answer("STATUS").await;
    // The chat session fails twice and is recreated.
    for _ in 0..2 {
        rig.push
            .send(with(
                stanza("message", "BAD_DM", CONTACT, None, t),
                vec![garbage()],
            ))
            .unwrap();
        rig.answer("BAD_DM").await;
    }
    assert!(
        rig.open_chat_base("200.1").is_none(),
        "the chat session was recreated"
    );
    assert!(rig.status_row("200.1"));
    // Then the status session, at once.
    for _ in 0..2 {
        rig.push
            .send(with(
                stanza(
                    "message",
                    "BAD_STATUS",
                    "status@broadcast",
                    Some(CONTACT),
                    t,
                ),
                vec![garbage(), scoped()],
            ))
            .unwrap();
        rig.answer("BAD_STATUS").await;
    }
    assert!(
        !rig.status_row("200.1"),
        "the status session was recreated too"
    );
    rig.socket.close().await.unwrap();
}

/// A group status post that decrypted in part is a status for its retry
/// receipt too, though the stanza alone doesn't say so.
#[tokio::test]
async fn a_partly_decrypted_group_status_post_retries_with_the_status_class() {
    let mut rig = connect(account(), StatusSessionMode::Disabled, true).await;
    let post = proto::Message {
        group_status_message_v2: Some(Box::new(proto::message::FutureProofMessage {
            message: Some(Box::new(proto::Message {
                conversation: Some("group post".into()),
                ..Default::default()
            })),
        })),
        ..Default::default()
    };
    let garbage = BinaryNode::new("enc")
        .attr("type", "skmsg")
        .with_content(NodeContent::Bytes(vec![1, 2, 3]));
    rig.push
        .send(with(
            stanza("message", "PARTLY", GROUP, Some(CONTACT), now()),
            vec![plaintext(&post), garbage],
        ))
        .unwrap();
    let receipt = rig.answer("PARTLY").await;
    assert_eq!(receipt.attrs["type"], "retry");
    assert_eq!(
        receipt.attrs.get("class").map(String::as_str),
        Some("status")
    );
    rig.socket.close().await.unwrap();
}
