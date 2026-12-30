//! Meta AI replies (`<enc type="msmsg">`) on the socket, as upstream 7.3.1's
//! `__tests__/Socket/messages-recv.msmsg.test.ts` has them, with the KAT bot
//! vectors: decrypted with the secret of the message we sent the bot and
//! upserted behind `Config::decrypt_addons`, else NACKed 495.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    messages::{
        generation::{Content, Modifiers, Preview, Text},
        own::UpsertKind,
        secrets::Store,
    },
    proto, relay,
    socket::{Config, Event, RelayOptions, SendOptions, Socket},
};
use serde_json::Value;
use socket_peer::{Peer, ROOT_PRIVATE};
use std::sync::{Arc, Mutex};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    time::{Duration, timeout},
};

const ME: &str = "15550000001:1@s.whatsapp.net";
const ME_LID: &str = "100000000000001:1@lid";
const BOT: &str = "867051314767696@bot";
const OUTBOUND_ID: &str = "OUTBOUND_TO_BOT_1";

fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn vector(name: &str) -> Value {
    let kat: Value =
        serde_json::from_str(include_str!("fixtures/message_secret_kat.json")).unwrap();
    kat["bot"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["name"] == name)
        .unwrap()
        .clone()
}
fn field(v: &Value, name: &str) -> String {
    v[name].as_str().unwrap().to_owned()
}
fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
fn sent_key(chat: &str) -> proto::MessageKey {
    proto::MessageKey {
        remote_jid: Some(chat.into()),
        from_me: Some(true),
        id: Some(OUTBOUND_ID.into()),
        participant: None,
    }
}
fn prompt(secret: Vec<u8>) -> proto::Message {
    proto::Message {
        conversation: Some("hi bot".into()),
        message_context_info: Some(proto::MessageContextInfo {
            message_secret: Some(secret),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// The parents the app has, and the keys it was asked for.
#[derive(Default)]
struct App {
    parents: Vec<(proto::MessageKey, proto::Message)>,
    asked: Vec<proto::MessageKey>,
}
struct Rig {
    socket: Socket,
    events: tokio::sync::broadcast::Receiver<Event>,
    app: Arc<Mutex<App>>,
    /// The receipts and acks the socket sent.
    sent: mpsc::UnboundedReceiver<BinaryNode>,
    /// Stanzas for the server to send.
    push: mpsc::UnboundedSender<BinaryNode>,
    auth: SqliteAuthStore,
    server: tokio::task::JoinHandle<()>,
}
fn account() -> SqliteAuthStore {
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: ME.into(),
        lid: Some(ME_LID.into()),
        ..Default::default()
    });
    store.save_credentials(&creds).unwrap();
    store
}
async fn connect(decrypt_addons: bool, active_receipts: bool) -> Rig {
    let auth = account();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let app = Arc::new(Mutex::new(App::default()));
    let lookup = app.clone();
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
        decrypt_addons,
        emit_raw_messages: true,
        get_message: relay::MessageLookup::new(move |key| {
            let lookup = lookup.clone();
            async move {
                let mut app = lookup.lock().unwrap();
                app.asked.push(key.clone());
                Ok(app
                    .parents
                    .iter()
                    .find(|(k, _)| {
                        k.remote_jid == key.remote_jid && k.id == key.id && k.from_me == key.from_me
                    })
                    .map(|(_, m)| m.clone()))
            }
        }),
        ..Default::default()
    };
    let (tx, sent) = mpsc::unbounded_channel();
    let (push, mut pushed) = mpsc::unbounded_channel::<BinaryNode>();
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        peer.send(BinaryNode::new("success").attr("lid", ME_LID))
            .await;
        loop {
            tokio::select! {
                node = peer.read() => {
                    if node.tag == "iq" {
                        peer.result(&node).await;
                    } else if matches!(node.tag.as_str(), "receipt" | "ack") {
                        let _ = tx.send(node);
                    }
                }
                Some(node) = pushed.recv() => peer.send(node).await,
            }
        }
    });
    let (socket, events) = Socket::connect(config, auth.clone()).await.unwrap();
    socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
    socket.set_active_receipts(active_receipts);
    Rig {
        socket,
        events,
        app,
        sent,
        push,
        auth,
        server,
    }
}
impl Rig {
    async fn next_sent(&mut self) -> BinaryNode {
        timeout(Duration::from_secs(3), self.sent.recv())
            .await
            .expect("a node from the socket")
            .unwrap()
    }
    /// Handle a stanza, its events flushed when it returns.
    async fn handle(&self, node: &BinaryNode) -> Result<(), baileys_rs::socket::Error> {
        self.socket.buffer_events();
        let result = self.socket.handle_message(node).await;
        self.socket.flush_events().unwrap();
        result
    }
    /// Nothing else reaches the server for a while.
    async fn quiet(&mut self) {
        if let Ok(Some(node)) = timeout(Duration::from_millis(300), self.sent.recv()).await {
            panic!("unexpected node {node:?}");
        }
    }
    /// The upserts and raw messages emitted so far.
    fn upserts(&mut self) -> (Vec<(UpsertKind, proto::WebMessageInfo)>, Vec<Vec<u8>>) {
        let (mut upserts, mut raw) = (vec![], vec![]);
        while let Ok(event) = self.events.try_recv() {
            match event {
                Event::MessagesUpserted(upsert) => {
                    upserts.extend(upsert.messages.into_iter().map(|m| (upsert.kind, m)))
                }
                Event::RawMessage(message) => raw.push(message.bytes.to_vec()),
                _ => {}
            }
        }
        (upserts, raw)
    }
    fn give_parent(&self, key: proto::MessageKey, secret: Vec<u8>) {
        self.app.lock().unwrap().parents.push((key, prompt(secret)));
    }
    fn asked(&self) -> usize {
        self.app.lock().unwrap().asked.len()
    }
    async fn close(self) {
        self.socket.close().await.unwrap();
        self.server.abort();
    }
}

/// A bot's reply to `OUTBOUND_ID`, as upstream's test builds it.
fn reply(v: &Value, id: &str) -> BinaryNode {
    reply_with(v, id, &[("target_sender_jid", &field(v, "targetSender"))])
}
fn reply_with(v: &Value, id: &str, meta: &[(&str, &str)]) -> BinaryNode {
    let mut meta_node = BinaryNode::new("meta").attr("target_id", OUTBOUND_ID);
    for (name, value) in meta {
        meta_node = meta_node.attr(*name, *value);
    }
    BinaryNode::new("message")
        .attr("from", BOT)
        .attr("id", id)
        .attr("type", "text")
        .attr("t", now().to_string())
        .with_content(NodeContent::Children(vec![
            meta_node,
            BinaryNode::new("enc")
                .attr("type", "msmsg")
                .attr("v", "2")
                .with_content(NodeContent::Bytes(hex(&field(v, "envelope")))),
        ]))
}
fn push_child(node: BinaryNode, child: BinaryNode) -> BinaryNode {
    let Some(NodeContent::Children(mut children)) = node.content.clone() else {
        unreachable!()
    };
    children.push(child);
    node.with_content(NodeContent::Children(children))
}
fn assert_receipt(node: &BinaryNode, id: &str, kind: Option<&str>) {
    assert_eq!(node.tag, "receipt", "{node:?}");
    assert_eq!(node.attrs["id"], id);
    assert_eq!(node.attrs["to"], BOT);
    assert_eq!(node.attrs.get("participant"), None);
    assert_eq!(node.attrs.get("type").map(String::as_str), kind);
}
fn assert_nack(node: &BinaryNode, id: &str) {
    assert_eq!(node.tag, "ack", "{node:?}");
    assert_eq!(node.attrs["id"], id);
    assert_eq!(node.attrs["class"], "message");
    assert_eq!(node.attrs["error"], "495");
}
fn assert_reply(message: &proto::WebMessageInfo, id: &str, text: &str) {
    let key = message.key.as_ref().unwrap();
    assert_eq!(key.remote_jid.as_deref(), Some(BOT));
    assert_eq!(key.id.as_deref(), Some(id));
    assert_eq!(key.from_me, Some(false));
    assert_eq!(
        message.message.as_ref().unwrap().conversation.as_deref(),
        Some(text)
    );
}

#[tokio::test]
async fn replies_are_decrypted_with_the_secret_of_the_message_we_sent_the_bot_and_upserted() {
    timeout(Duration::from_secs(20), async {
        let v = vector("bot-reply-pn");
        let mut rig = connect(true, true).await;
        rig.give_parent(sent_key(BOT), hex(&field(&v, "secret")));
        let id = field(&v, "msgId");
        rig.handle(&reply(&v, &id)).await.unwrap();
        assert!(rig.asked() > 0, "the app is asked for the parent");
        assert_receipt(&rig.next_sent().await, &id, None);
        rig.quiet().await;
        let (upserts, raw) = rig.upserts();
        assert_eq!(upserts.len(), 1);
        assert_eq!(upserts[0].0, UpsertKind::Notify);
        assert_reply(&upserts[0].1, &id, "hello from the bot");
        // Rust-only: the decrypted protobuf, as for any decrypted message.
        assert_eq!(raw, vec![hex(&field(&v, "plaintext"))]);
        // Our LID form of the target sender.
        let v = vector("bot-reply-lid");
        let id = field(&v, "msgId");
        rig.handle(&reply(&v, &id)).await.unwrap();
        assert_receipt(&rig.next_sent().await, &id, None);
        let (upserts, _) = rig.upserts();
        assert_reply(&upserts[0].1, &id, "lid bot reply");
        rig.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn replies_are_nacked_495_when_the_message_we_sent_is_not_available() {
    timeout(Duration::from_secs(20), async {
        let v = vector("bot-reply-pn");
        let mut rig = connect(true, true).await;
        let id = field(&v, "msgId");
        rig.handle(&reply(&v, &id)).await.unwrap();
        assert_nack(&rig.next_sent().await, &id);
        rig.quiet().await;
        assert!(rig.upserts().0.is_empty());
        // A wrong secret fails the same way.
        rig.give_parent(sent_key(BOT), vec![1; 32]);
        rig.handle(&reply(&v, &id)).await.unwrap();
        assert_nack(&rig.next_sent().await, &id);
        rig.quiet().await;
        assert!(rig.upserts().0.is_empty());
        rig.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn replies_are_decrypted_with_the_secret_kept_when_we_sent_the_prompt() {
    timeout(Duration::from_secs(30), async {
        let v = vector("bot-reply-pn");
        let mut rig = connect(true, true).await;
        let secret = hex(&field(&v, "secret"));
        let me = Some(ME);
        let store = Store::new(rig.auth.clone());
        // A plain text to a bot gets a secret (the reporting-token rule),
        // which the relay keeps before it sends; the send itself cannot
        // finish against this server.
        let socket = rig.socket.clone();
        let text = tokio::spawn(async move {
            let _ = socket
                .send_message(
                    BOT,
                    &Content::Text(Box::new(Text {
                        text: "hi bot".into(),
                        link_preview: Preview::Disabled,
                    })),
                    &Modifiers::default(),
                    SendOptions {
                        message_id: Some("TEXT_TO_BOT".into()),
                        ..Default::default()
                    },
                )
                .await;
        });
        let text_key = proto::MessageKey {
            id: Some("TEXT_TO_BOT".into()),
            ..sent_key(BOT)
        };
        let kept = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(parent) = store.get(&text_key, me, now()) {
                    return parent;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the text's secret is kept");
        assert_eq!(kept.message_secret.len(), 32);
        text.abort();
        // The prompt the vector answers, relayed with its secret.
        let socket = rig.socket.clone();
        let relay = tokio::spawn(async move {
            let _ = socket
                .relay_message(
                    BOT,
                    prompt(secret.clone()),
                    RelayOptions {
                        message_id: Some(OUTBOUND_ID.into()),
                        ..Default::default()
                    },
                )
                .await;
        });
        timeout(Duration::from_secs(5), async {
            while store.get(&sent_key(BOT), me, now()).is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the prompt's secret is kept");
        relay.abort();
        while rig.sent.try_recv().is_ok() {}
        rig.upserts();
        let id = field(&v, "msgId");
        rig.handle(&reply(&v, &id)).await.unwrap();
        assert_receipt(&rig.next_sent().await, &id, None);
        let (mut upserts, _) = rig.upserts();
        // Our own sends may be upserted too.
        upserts.retain(|(_, m)| m.key.as_ref().unwrap().from_me != Some(true));
        assert_eq!(upserts.len(), 1);
        assert_reply(&upserts[0].1, &id, "hello from the bot");
        assert_eq!(rig.asked(), 0, "found without asking the app");
        rig.close().await;
    })
    .await
    .unwrap();
}

/// A reply from the server goes through the socket's dispatch like any
/// message (upstream's `CB:message`), and its upsert is upstream's shape.
#[tokio::test]
async fn a_reply_from_the_server_is_dispatched_and_upserted_as_upstream_json() {
    timeout(Duration::from_secs(20), async {
        let v = vector("bot-reply-pn");
        let mut rig = connect(true, true).await;
        rig.give_parent(sent_key(BOT), hex(&field(&v, "secret")));
        let id = field(&v, "msgId");
        rig.push.send(reply(&v, &id)).unwrap();
        assert_receipt(&rig.next_sent().await, &id, None);
        let upsert = timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(event @ Event::MessagesUpserted(_)) = rig.events.recv().await {
                    return event;
                }
            }
        })
        .await
        .expect("an upsert");
        let (name, data) = upsert.upstream().unwrap().remove(0);
        assert_eq!(name, "messages.upsert");
        assert_eq!(data["type"], "notify");
        let message = &data["messages"][0];
        assert_eq!(
            message["key"],
            serde_json::json!({"remoteJid": BOT, "fromMe": false, "id": id, "participant": "", "addressingMode": "pn"})
        );
        assert_eq!(
            message["message"],
            serde_json::json!({"conversation": "hello from the bot"})
        );
        rig.close().await;
    })
    .await
    .unwrap();
}

/// Master 721f439e: the prompt may be stored under the chat's LID form
/// (`target_chat_jid_lid`), tried first.
#[tokio::test]
async fn the_parent_is_found_under_the_chats_lid_form() {
    timeout(Duration::from_secs(20), async {
        let v = vector("bot-reply-pn");
        let mut rig = connect(true, true).await;
        let chat_lid = "777000777@lid";
        Store::new(rig.auth.clone()).remember(
            &sent_key(chat_lid),
            Some(&prompt(hex(&field(&v, "secret")))),
            Some(now()),
            None,
            Some(ME),
        );
        let id = field(&v, "msgId");
        let stanza = reply_with(
            &v,
            &id,
            &[
                ("target_sender_jid", &field(&v, "targetSender")),
                ("target_chat_jid", "777000777@s.whatsapp.net"),
                ("target_chat_jid_lid", chat_lid),
            ],
        );
        rig.handle(&stanza).await.unwrap();
        assert_receipt(&rig.next_sent().await, &id, None);
        assert_eq!(rig.upserts().0.len(), 1);
        rig.close().await;
    })
    .await
    .unwrap();
}

/// A reply in a group to our prompt there: the receipt names the bot, and
/// the upsert's key is cleaned (the bot's device dropped).
#[tokio::test]
async fn a_group_reply_is_receipted_to_the_bot_and_cleaned() {
    timeout(Duration::from_secs(20), async {
        let v = vector("bot-reply-pn");
        let mut rig = connect(true, true).await;
        let group = "120363000000000001@g.us";
        rig.give_parent(sent_key(group), hex(&field(&v, "secret")));
        let id = field(&v, "msgId");
        let stanza = reply(&v, &id)
            .attr("from", group)
            .attr("participant", "867051314767696:5@bot");
        rig.handle(&stanza).await.unwrap();
        let receipt = rig.next_sent().await;
        assert_eq!(receipt.tag, "receipt", "{receipt:?}");
        assert_eq!(receipt.attrs["to"], group);
        assert_eq!(receipt.attrs["participant"], "867051314767696:5@bot");
        let (upserts, _) = rig.upserts();
        assert_eq!(upserts.len(), 1);
        let key = upserts[0].1.key.as_ref().unwrap();
        assert_eq!(key.remote_jid.as_deref(), Some(group));
        assert_eq!(key.participant.as_deref(), Some(BOT));
        rig.close().await;
    })
    .await
    .unwrap();
}

/// A reply to someone else's message is not opened with our prompt's
/// secret: the target is theirs, which we don't have.
#[tokio::test]
async fn a_reply_to_someone_elses_message_is_nacked_495() {
    timeout(Duration::from_secs(20), async {
        let v = vector("bot-reply-pn");
        let mut rig = connect(true, true).await;
        rig.give_parent(sent_key(BOT), hex(&field(&v, "secret")));
        let id = field(&v, "msgId");
        let stanza = reply_with(
            &v,
            &id,
            &[("target_sender_jid", "15550000002@s.whatsapp.net")],
        );
        rig.handle(&stanza).await.unwrap();
        assert_nack(&rig.next_sent().await, &id);
        assert!(rig.upserts().0.is_empty());
        rig.close().await;
    })
    .await
    .unwrap();
}

/// A streamed edit is sealed under the id of the message it edits
/// (`<bot edit_target_id>`); offline it is an `append`, and with active
/// receipts off its receipt is `inactive`.
#[tokio::test]
async fn an_offline_streamed_edit_is_appended_with_an_inactive_receipt() {
    timeout(Duration::from_secs(20), async {
        let v = vector("bot-reply-pn");
        let mut rig = connect(true, false).await;
        rig.give_parent(sent_key(BOT), hex(&field(&v, "secret")));
        let stanza = push_child(
            reply(&v, "EDIT_CHUNK_2").attr("offline", "1"),
            BinaryNode::new("bot")
                .attr("edit_target_id", field(&v, "msgId"))
                .attr("edit", "last"),
        );
        rig.handle(&stanza).await.unwrap();
        assert_receipt(&rig.next_sent().await, "EDIT_CHUNK_2", Some("inactive"));
        let (upserts, _) = rig.upserts();
        assert_eq!(upserts.len(), 1);
        assert_eq!(upserts[0].0, UpsertKind::Append);
        assert_reply(&upserts[0].1, "EDIT_CHUNK_2", "hello from the bot");
        rig.close().await;
    })
    .await
    .unwrap();
}

/// Envelopes that can't be a bot reply are NACKed 495, never 500.
#[tokio::test]
async fn malformed_replies_are_nacked_495() {
    timeout(Duration::from_secs(20), async {
        let v = vector("bot-reply-pn");
        let mut rig = connect(true, true).await;
        rig.give_parent(sent_key(BOT), hex(&field(&v, "secret")));
        rig.give_parent(sent_key("200@s.whatsapp.net"), hex(&field(&v, "secret")));
        let id = field(&v, "msgId");
        // No target id.
        let mut no_target = reply(&v, &id);
        if let Some(NodeContent::Children(children)) = &mut no_target.content {
            children[0].attrs.shift_remove("target_id");
        }
        // No timestamp: undecodable.
        let mut no_time = reply(&v, &id);
        no_time.attrs.shift_remove("t");
        // Not from a bot.
        let mut person = reply(&v, &id);
        person
            .attrs
            .insert("from".into(), "200@s.whatsapp.net".into());
        for stanza in [no_target, no_time, person] {
            rig.handle(&stanza).await.unwrap();
            assert_nack(&rig.next_sent().await, &id);
        }
        rig.quiet().await;
        assert!(rig.upserts().0.is_empty());
        rig.close().await;
    })
    .await
    .unwrap();
}

/// With the flag off, today's behaviour: 495 before anything is looked up.
#[tokio::test]
async fn flag_off_replies_are_nacked_495() {
    timeout(Duration::from_secs(20), async {
        let v = vector("bot-reply-pn");
        let mut rig = connect(false, true).await;
        rig.give_parent(sent_key(BOT), hex(&field(&v, "secret")));
        let id = field(&v, "msgId");
        rig.handle(&reply(&v, &id)).await.unwrap();
        assert_nack(&rig.next_sent().await, &id);
        rig.quiet().await;
        assert!(rig.upserts().0.is_empty());
        assert_eq!(rig.asked(), 0);
        // Nor does any other stanza from a bot decode: 500, as before.
        let plain = BinaryNode::new("message")
            .attr("from", BOT)
            .attr("id", "PLAIN")
            .attr("t", now().to_string())
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("plaintext").with_content(NodeContent::Bytes(vec![])),
            ]));
        assert!(rig.handle(&plain).await.is_err());
        assert_eq!(rig.next_sent().await.attrs["error"], "500");
        rig.close().await;
    })
    .await
    .unwrap();
}
