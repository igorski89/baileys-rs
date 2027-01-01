//! Channels (roadmap track 6) against upstream 7.3.1: tests/fixtures/channels.json,
//! from scripts/generate-channel-fixtures.mjs.
use baileys_rs::{
    binary::{self, BinaryNode},
    messages::{self, Decryptor},
    proto, signal,
};
use prost::Message;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/channels.json")).unwrap()
}
fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn node(s: &str) -> BinaryNode {
    binary::decode(&hex(s)).unwrap()
}

/// Channel posts arrive as plaintext: no session is ever used.
struct Plain;
impl Decryptor for Plain {
    fn decrypt_direct(
        &self,
        _: &str,
        _: signal::direct::MessageType,
        _: &[u8],
    ) -> Result<Vec<u8>, messages::Error> {
        Err(messages::Error::Signal(signal::Error::NoSession))
    }
    fn decrypt_group(&self, _: &str, _: &str, _: &[u8]) -> Result<Vec<u8>, messages::Error> {
        Err(messages::Error::Signal(signal::Error::NoSession))
    }
    fn process_distribution(
        &self,
        _: &str,
        _: &proto::message::SenderKeyDistributionMessage,
    ) -> Result<(), messages::Error> {
        Ok(())
    }
}

/// Received channel posts, edits, deletes and reactions decode as upstream
/// 7.3.1's `decryptMessageNode` decodes them: the key (with `server_id`),
/// the content, and the "absent" stub for a stanza without plaintext (a
/// delete sent as WhatsApp Web sends one, or a bare `<reaction>`).
#[test]
fn received_channel_stanzas_decode_as_upstream() {
    let f = fixture();
    let cases = f["receive"].as_array().unwrap();
    assert_eq!(cases.len(), 10);
    for case in cases {
        let stanza = node(case["stanza"].as_str().unwrap());
        let decrypted =
            messages::decrypt_node(&stanza, "5550001:2@s.whatsapp.net", "5550000:2@lid", &Plain)
                .unwrap();
        let envelope = decrypted.envelope;
        let id = case["key"]["id"].as_str().unwrap();
        let key = envelope.message.key.as_ref().unwrap();
        assert_eq!(
            key.remote_jid.as_deref(),
            case["key"]["remoteJid"].as_str(),
            "{id}"
        );
        assert_eq!(key.from_me, case["key"]["fromMe"].as_bool(), "{id}");
        assert_eq!(key.id.as_deref(), Some(id));
        assert_eq!(
            key.participant.as_deref(),
            case["key"]["participant"].as_str(),
            "{id}"
        );
        assert_eq!(
            envelope.key_metadata.server_id.as_deref(),
            case["key"]["server_id"].as_str(),
            "{id}"
        );
        assert_eq!(envelope.author, case["author"].as_str().unwrap(), "{id}");
        assert_eq!(
            envelope.message.message_stub_type,
            case["stubType"].as_i64().map(|v| v as i32),
            "{id}"
        );
        let parameters: Vec<String> = case["stubParameters"]
            .as_array()
            .map(|a| a.iter().map(|v| v.as_str().unwrap().to_owned()).collect())
            .unwrap_or_default();
        assert_eq!(envelope.message.message_stub_parameters, parameters, "{id}");
        assert_eq!(
            envelope.message.message.as_ref().map(|m| m.encode_to_vec()),
            case["message"].as_str().map(hex),
            "{id}"
        );
        assert_eq!(
            envelope.message.message_timestamp,
            Some(case["timestamp"].as_u64().unwrap()),
            "{id}"
        );
    }
}

#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::{Contact, SqliteAuthStore},
    crypto::KeyPair,
    media,
    messages::generation,
    relay::{MessagePatch, Patch},
    socket::{Config, Event, RelayOptions, SendOptions, Socket},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, sync::mpsc, time::timeout};

const CHANNEL: &str = "1234567890@newsletter";

struct Hooks;
impl generation::ContentHooks for Hooks {
    fn now_ms(&self) -> Result<i64, generation::Error> {
        Ok(1_700_000_000_000)
    }
    fn message_secret(&self) -> Result<Vec<u8>, generation::Error> {
        Ok(vec![7; 32])
    }
}
struct Clock;
impl media::PrepareHooks for Clock {
    fn now_ms(&self) -> Result<i64, media::Error> {
        Ok(1_700_000_000_000)
    }
}
/// Answers uploads as the fixture's mocked fetch did, and records them.
struct Uploader {
    answer: Value,
    seen: Arc<Mutex<Vec<(media::MediaType, String, bool)>>>,
}
impl media::MediaUploader for Uploader {
    fn upload_media<'a>(
        &'a self,
        _path: std::path::PathBuf,
        kind: media::MediaType,
        hash: String,
        options: media::UploadOptions,
    ) -> futures_util::future::BoxFuture<'a, Result<media::UploadResponse, media::Error>> {
        self.seen
            .lock()
            .unwrap()
            .push((kind, hash, options.newsletter));
        let answer = serde_json::from_value(self.answer.clone()).unwrap();
        Box::pin(async move { Ok(answer) })
    }
}
/// The patch hooks of the fixture's cases.
fn patch(spec: &Value) -> MessagePatch {
    let spec = spec.clone();
    MessagePatch::new(move |message, _| {
        let mut out = message.clone();
        if let Some(bytes) = spec["replace"].as_str() {
            out = proto::Message::decode(hex(bytes).as_slice()).unwrap();
        } else if let Some(path) = spec["imageDirectPath"].as_str() {
            let image = message.image_message.clone().unwrap();
            out = proto::Message {
                image_message: Some(Box::new(proto::message::ImageMessage {
                    direct_path: Some(path.into()),
                    ..*image
                })),
                ..Default::default()
            };
        } else if let Some(url) = spec["imageUrl"].as_str() {
            let image = message.image_message.clone().unwrap();
            out = proto::Message {
                image_message: Some(Box::new(proto::message::ImageMessage {
                    url: Some(url.into()),
                    ..*image
                })),
                ..Default::default()
            };
        } else if let Some(id) = spec["reactionTarget"].as_str()
            && let Some(reaction) = out.reaction_message.as_mut()
        {
            reaction.key = Some(proto::MessageKey {
                remote_jid: Some(CHANNEL.into()),
                from_me: Some(true),
                id: Some(id.into()),
                participant: None,
            });
        }
        Ok(Patch::Shared(Box::new(out)))
    })
}

/// What the server side does for one step: read the stanzas the step sends,
/// answer each with its ACK, or send a lone ACK.
enum PeerStep {
    Read { count: usize, replies: Vec<Value> },
    Ack(Value),
}
fn ack(attrs: &Value, to: &BinaryNode) -> BinaryNode {
    let mut node = BinaryNode::new("ack")
        .attr("from", to.attrs["to"].as_str())
        .attr("id", to.attrs["id"].as_str())
        .attr("class", "message");
    for (name, value) in attrs.as_object().unwrap() {
        node = node.attr(name.as_str(), value.as_str().unwrap());
    }
    node
}

async fn replay(case: &Value) {
    let name = case["name"].as_str().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = Config {
        url: format!("ws://{}", listener.local_addr().unwrap()),
        initialize_session: false,
        fire_init_queries: false,
        announce_presence_on_connect: false,
        query_timeout: Duration::from_millis(400),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        // As the fixture's socket (`emitOwnEvents: false`).
        emit_own_events: false,
        ..Default::default()
    };
    if !case["patch"].is_null() {
        config.patch_message_before_sending = patch(&case["patch"]);
    }
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: "1234567890@s.whatsapp.net".into(),
        ..Default::default()
    });
    store.save_credentials(&creds).unwrap();
    let (steps_tx, mut steps_rx) = mpsc::unbounded_channel::<PeerStep>();
    let (read_tx, mut read_rx) = mpsc::unbounded_channel::<Vec<BinaryNode>>();
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        peer.send(BinaryNode::new("success")).await;
        assert!(peer.read().await.child("unified_session").is_some());
        while let Some(step) = steps_rx.recv().await {
            match step {
                PeerStep::Read { count, replies } => {
                    let mut read = vec![];
                    for i in 0..count {
                        let node = peer.read().await;
                        if let Some(reply) = replies.get(i) {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                            peer.send(ack(reply, &node)).await;
                        }
                        read.push(node);
                    }
                    read_tx.send(read).unwrap();
                }
                PeerStep::Ack(attrs) => {
                    let mut node = BinaryNode::new("ack");
                    for (name, value) in attrs.as_object().unwrap() {
                        node = node.attr(name.as_str(), value.as_str().unwrap());
                    }
                    peer.send(node).await;
                    read_tx.send(vec![]).unwrap();
                }
            }
        }
        peer.closed().await;
    });
    let (socket, mut events) = Socket::connect(config, store).await.unwrap();
    socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
    // The connection's own events leave the event buffer 100 ms after it
    // ends; the steps' events are compared once it has.
    tokio::time::sleep(Duration::from_millis(150)).await;
    while events.try_recv().is_ok() {}
    let upload_answer = if case["upload"].is_null() {
        serde_json::json!({"direct_path": "/media/example", "handle": "upload-handle"})
    } else {
        case["upload"].clone()
    };
    for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
        let what = format!("{name} step {index}");
        let mut expected: Vec<BinaryNode> = step["stanzas"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| node(s.as_str().unwrap()))
            .collect();
        // This fixture is from 7.3.1. Since upstream master #3313 (dbc03174) a
        // location, which is not one of the post media types, falls through to
        // `getMessageType`, which now says `media` (b3c2d0c5,
        // Socket/messages-send.ts:1848-1854); the subscriber mark is kept for
        // `media` as for `text` (:1873). The channel generator needs the 7.3
        // layout, so only this attribute is changed here.
        if what.starts_with("location") {
            for stanza in &mut expected {
                stanza.attrs.insert("type".into(), "media".into());
            }
        }
        let seen = Arc::new(Mutex::new(vec![]));
        let op = step["op"].as_str().unwrap();
        if op == "ack" {
            steps_tx.send(PeerStep::Ack(step["attrs"].clone())).unwrap();
        } else {
            steps_tx
                .send(PeerStep::Read {
                    count: expected.len(),
                    replies: step["replies"].as_array().cloned().unwrap_or_default(),
                })
                .unwrap();
        }
        let result = match op {
            "send" => {
                let mut options = SendOptions::from_json(&step["options"]).unwrap();
                options.target_server_id = generation::content_server_id(&step["content"]);
                options.hooks = Some(generation::GenerationHooks::new(Hooks));
                options.media_hooks = Some(media::PreparationHooks::new(Clock));
                options.content.media.uploader = Some(media::UploadFunction::new(Uploader {
                    answer: upload_answer.clone(),
                    seen: seen.clone(),
                }));
                let (content, modifiers) = generation::content_from_json(&step["content"]).unwrap();
                socket
                    .send_message(step["jid"].as_str().unwrap(), &content, &modifiers, options)
                    .await
                    .map(|sent| sent.map(|m| m.encode_to_vec()))
            }
            "relay" => {
                let options = &step["options"];
                let mut relay = RelayOptions {
                    message_id: options["messageId"].as_str().map(str::to_owned),
                    newsletter_subscriber_only: options["newsletterSubscriberOnly"] == true,
                    ..Default::default()
                };
                if let Some(attrs) = options["additionalAttributes"].as_object() {
                    for (k, v) in attrs {
                        relay
                            .stanza
                            .additional_attributes
                            .insert(k.clone(), v.as_str().unwrap().into());
                    }
                }
                let message =
                    proto::Message::decode(hex(step["message"].as_str().unwrap()).as_slice())
                        .unwrap();
                socket
                    .relay_message(step["jid"].as_str().unwrap(), message, relay)
                    .await
                    .map(|_| None)
            }
            _ => Ok(None),
        };
        let read = timeout(Duration::from_secs(3), read_rx.recv())
            .await
            .unwrap_or_else(|_| panic!("{what}: the server did not get the stanzas"))
            .unwrap();
        assert_eq!(read, expected, "{what}");
        // ACKs and their events.
        tokio::time::sleep(Duration::from_millis(40)).await;
        let expected_result = &step["result"];
        match &result {
            Ok(sent) => {
                assert!(expected_result["ok"] == true, "{what}: {result:?}");
                if let Some(message) = expected_result["message"].as_str() {
                    assert_eq!(
                        sent.as_deref()
                            .map(|b| proto::WebMessageInfo::decode(b).unwrap()),
                        Some(proto::WebMessageInfo::decode(hex(message).as_slice()).unwrap()),
                        "{what}"
                    );
                }
            }
            Err(error) => {
                assert!(expected_result["ok"] == false, "{what}: {error:?}");
                assert_eq!(
                    error.status_code(),
                    expected_result["status"].as_u64().map(|s| s as u16),
                    "{what}"
                );
                assert_eq!(
                    error.to_string(),
                    expected_result["error"].as_str().unwrap(),
                    "{what}"
                );
            }
        }
        let uploads: Vec<_> = seen.lock().unwrap().clone();
        let expected_uploads = step["uploads"].as_array().unwrap();
        assert_eq!(uploads.len(), expected_uploads.len(), "{what}");
        for ((kind, hash, newsletter), upload) in uploads.iter().zip(expected_uploads) {
            assert!(newsletter, "{what}");
            assert_eq!(
                media::newsletter_upload_url("upload.example.test", *kind, hash, "test-auth"),
                upload["url"].as_str().unwrap(),
                "{what}"
            );
            let body = hex(upload["body"].as_str().unwrap());
            assert_eq!(
                *hash,
                STANDARD.encode(baileys_rs::crypto::sha256(&body)),
                "{what}"
            );
        }
        // The expected events, waited for (ACKs are handled beside the
        // connection), then anything else that came.
        let wanted = step["events"].as_array().unwrap().len();
        let mut updates = vec![];
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let event = if updates.len() < wanted {
                match tokio::time::timeout_at(deadline, events.recv()).await {
                    Ok(Ok(event)) => event,
                    _ => break,
                }
            } else {
                match events.try_recv() {
                    Ok(event) => event,
                    Err(_) => break,
                }
            };
            if let Event::MessageUpdates(_) = &event {
                for (name, value) in event.upstream().unwrap() {
                    assert_eq!(name, "messages.update");
                    updates.push(value);
                }
            }
        }
        assert_eq!(Value::Array(updates), step["events"], "{what}");
    }
    drop(steps_tx);
    socket.close().await.unwrap();
    server.await.unwrap();
}

/// Channel posts, edits, deletes and reactions go out as upstream 7.3.1's
/// sends them,: every stanza, upload, result,
/// error and `messages.update`.
#[tokio::test]
async fn channel_sends_match_upstream() {
    let f = fixture();
    let cases = f["send"].as_array().unwrap();
    assert_eq!(cases.len(), 66);
    let only = std::env::var("CHANNEL_CASE").ok();
    for case in cases {
        if only
            .as_deref()
            .is_some_and(|o| !case["name"].as_str().unwrap().contains(o))
        {
            continue;
        }
        timeout(Duration::from_secs(20), replay(case))
            .await
            .unwrap();
    }
}

/// A socket and a server the test drives:
/// every stanza the server gets is handed to the test, which sends nodes back.
struct Harness {
    socket: Socket,
    events: tokio::sync::broadcast::Receiver<Event>,
    sends: mpsc::UnboundedSender<BinaryNode>,
    stanzas: mpsc::UnboundedReceiver<BinaryNode>,
}
impl Harness {
    async fn start(query_timeout: Duration) -> Self {
        Self::start_with(query_timeout, false).await
    }
    async fn start_with(query_timeout: Duration, emit_own_events: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Config {
            url: format!("ws://{}", listener.local_addr().unwrap()),
            initialize_session: false,
            fire_init_queries: false,
            announce_presence_on_connect: false,
            query_timeout,
            noise: baileys_rs::noise::Config {
                certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
                ..Default::default()
            },
            emit_own_events,
            ..Default::default()
        };
        let store = SqliteAuthStore::in_memory().unwrap();
        let mut creds = store.load_credentials().unwrap();
        creds.me = Some(Contact {
            id: "1234567890@s.whatsapp.net".into(),
            ..Default::default()
        });
        store.save_credentials(&creds).unwrap();
        let (sends, mut to_send) = mpsc::unbounded_channel::<BinaryNode>();
        let (got, stanzas) = mpsc::unbounded_channel::<BinaryNode>();
        tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            loop {
                // A whole WebSocket message or nothing: cancelling is safe.
                if let Ok(node) = timeout(Duration::from_millis(5), peer.read()).await
                    && got.send(node).is_err()
                {
                    return;
                }
                loop {
                    match to_send.try_recv() {
                        Ok(node) => peer.send(node).await,
                        Err(mpsc::error::TryRecvError::Empty) => break,
                        Err(mpsc::error::TryRecvError::Disconnected) => return,
                    }
                }
            }
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        while events.try_recv().is_ok() {}
        Self {
            socket,
            events,
            sends,
            stanzas,
        }
    }
    async fn read(&mut self) -> BinaryNode {
        timeout(Duration::from_secs(3), self.stanzas.recv())
            .await
            .unwrap()
            .unwrap()
    }
    /// Nothing reaches the server within `wait`.
    async fn quiet(&mut self, wait: Duration) {
        if let Ok(node) = timeout(wait, self.stanzas.recv()).await {
            panic!("the server got {node:?}");
        }
    }
    fn ack(&self, to: &BinaryNode, attrs: &[(&str, &str)]) {
        let mut node = BinaryNode::new("ack")
            .attr("from", to.attrs["to"].as_str())
            .attr("id", to.attrs["id"].as_str())
            .attr("class", "message");
        for (name, value) in attrs {
            node = node.attr(*name, *value);
        }
        self.sends.send(node).unwrap();
    }
    async fn updates(&mut self, wait: Duration) -> Vec<Value> {
        let mut out = vec![];
        let deadline = tokio::time::Instant::now() + wait;
        while let Ok(Ok(event)) = tokio::time::timeout_at(deadline, self.events.recv()).await {
            if let Event::MessageUpdates(_) = &event {
                out.extend(event.upstream().unwrap().into_iter().map(|(_, v)| v));
            }
        }
        out
    }
}
fn text_options(id: &str) -> SendOptions {
    SendOptions {
        message_id: Some(id.into()),
        hooks: Some(generation::GenerationHooks::new(Hooks)),
        ..Default::default()
    }
}
fn channel_key(id: &str) -> proto::MessageKey {
    proto::MessageKey {
        remote_jid: Some(CHANNEL.into()),
        from_me: Some(true),
        id: Some(id.into()),
        participant: None,
    }
}

/// Upstream's "waits for the original publish ACK before sending an edit":
/// the edit goes out once the post's ACK came, and an error ACK fails the
/// edit without marking the post as failed.
#[tokio::test]
async fn an_edit_waits_for_the_posts_publish_ack() {
    let mut h = Harness::start(Duration::from_secs(3)).await;
    h.socket
        .send_message(
            CHANNEL,
            &generation::Content::text("Channel update"),
            &Default::default(),
            text_options("post-id"),
        )
        .await
        .unwrap();
    let post = h.read().await;
    let socket = h.socket.clone();
    let edit = tokio::spawn(async move {
        socket
            .send_message(
                CHANNEL,
                &generation::Content::text("Edited update"),
                &generation::Modifiers {
                    edit: Some(channel_key("post-id")),
                    ..Default::default()
                },
                text_options("edit-id"),
            )
            .await
    });
    h.quiet(Duration::from_millis(200)).await;
    h.ack(&post, &[("server_id", "123")]);
    let updates = h.updates(Duration::from_millis(300)).await;
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0][0]["update"]["key"]["server_id"], "123");
    assert_eq!(
        h.socket.channel_server_id(CHANNEL, "post-id").as_deref(),
        Some("123")
    );
    let stanza = h.read().await;
    assert_eq!(stanza.attrs["id"], "post-id");
    assert_eq!(stanza.attrs["edit"], "3");
    h.ack(&stanza, &[("error", "403"), ("edit", "3")]);
    let error = edit.await.unwrap().unwrap_err();
    assert_eq!(error.status_code(), Some(403));
    assert!(h.updates(Duration::from_millis(100)).await.is_empty());
}

/// An edit waiting for its ACK when the connection closes fails with 428
/// (upstream's `clearMessageAcks`).
#[tokio::test]
async fn a_waiting_edit_fails_when_the_connection_closes() {
    let mut h = Harness::start(Duration::from_secs(5)).await;
    let socket = h.socket.clone();
    let edit = tokio::spawn(async move {
        socket
            .send_message(
                CHANNEL,
                &generation::Content::text("Edited update"),
                &generation::Modifiers {
                    edit: Some(channel_key("post-id")),
                    ..Default::default()
                },
                text_options("edit-id"),
            )
            .await
    });
    h.read().await;
    h.socket.close().await.unwrap();
    let error = timeout(Duration::from_secs(2), edit)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.status_code(), Some(428));
}

/// `newsletter_react_message` (upstream 7.2.3,
/// #3141, its newsletter-react test): a message ID instead of a query tag,
/// `edit="7"` and an empty `<reaction>` to take it back, and an error ACK
/// fails it with the ACK's code.
#[tokio::test]
async fn newsletter_reactions_use_a_message_id_and_fail_on_an_error_ack() {
    let mut h = Harness::start(Duration::from_secs(3)).await;
    let socket = h.socket.clone();
    let react = tokio::spawn(async move {
        socket
            .newsletter_react_message(CHANNEL, "123", Some("👍"))
            .await
    });
    let stanza = h.read().await;
    assert_eq!(stanza.tag, "message");
    assert_eq!(stanza.attrs["type"], "reaction");
    assert_eq!(stanza.attrs["server_id"], "123");
    assert!(!stanza.attrs.contains_key("edit"));
    // generateMessageIDV2: 3EB0 and 18 more hex digits, not a query tag.
    let id = &stanza.attrs["id"];
    assert!(id.starts_with("3EB0") && id.len() == 22, "{id}");
    assert_eq!(stanza.all_children()[0].attrs["code"], "👍");
    h.ack(&stanza, &[]);
    react.await.unwrap().unwrap();

    let socket = h.socket.clone();
    let unreact =
        tokio::spawn(async move { socket.newsletter_react_message(CHANNEL, "123", None).await });
    let stanza = h.read().await;
    assert_eq!(stanza.attrs["edit"], "7");
    assert!(stanza.all_children()[0].attrs.is_empty());
    h.ack(&stanza, &[("error", "479")]);
    let error = unreact.await.unwrap().unwrap_err();
    assert_eq!(error.status_code(), Some(479));
    assert_eq!(error.to_string(), "Server rejected the newsletter reaction");
}

/// With own events on (the default, and the connector's), a post's ACK that
/// comes while the post's own `messages.upsert` is still buffered is merged
/// into it, as upstream's event buffer does (its docs, 69f5149): the upsert
/// then carries `key.server_id` and status 2, and nothing is lost.
#[tokio::test]
async fn a_post_ack_during_its_own_upsert_is_merged_into_it() {
    let mut h = Harness::start_with(Duration::from_secs(3), true).await;
    h.socket
        .send_message(
            CHANNEL,
            &generation::Content::text("Channel update"),
            &Default::default(),
            text_options("post-id"),
        )
        .await
        .unwrap();
    let post = h.read().await;
    h.ack(&post, &[("server_id", "123")]);
    let mut seen = vec![];
    let deadline = tokio::time::Instant::now() + Duration::from_millis(600);
    while let Ok(Ok(event)) = tokio::time::timeout_at(deadline, h.events.recv()).await {
        seen.extend(event.upstream().unwrap());
    }
    let upserted: Vec<_> = seen
        .iter()
        .filter(|(name, _)| *name == "messages.upsert")
        .flat_map(|(_, v)| v["messages"].as_array().unwrap().clone())
        .collect();
    assert_eq!(upserted.len(), 1, "{seen:#?}");
    let updates: Vec<_> = seen
        .iter()
        .filter(|(name, _)| *name == "messages.update")
        .collect();
    if upserted[0]["key"]["server_id"] == "123" {
        // Merged: the usual case, the upsert waits 100 ms in the buffer.
        assert_eq!(upserted[0]["status"], "SERVER_ACK");
        assert!(updates.is_empty(), "{seen:#?}");
    } else {
        // The upsert left the buffer before the ACK came.
        assert_eq!(updates.len(), 1, "{seen:#?}");
        assert_eq!(updates[0].1[0]["update"]["key"]["server_id"], "123");
    }
    assert_eq!(
        h.socket.channel_server_id(CHANNEL, "post-id").as_deref(),
        Some("123")
    );
}

/// Upstream's "holds a timed-out mutation until expiry": a timed-out edit
/// keeps its ID busy (409) until twice the query timeout has passed.
#[tokio::test]
async fn a_timed_out_edit_holds_its_id_until_the_retention_ends() {
    let mut h = Harness::start(Duration::from_millis(300)).await;
    let edit_socket = h.socket.clone();
    let edit = |text: &'static str| {
        let socket = edit_socket.clone();
        async move {
            socket
                .send_message(
                    CHANNEL,
                    &generation::Content::text(text),
                    &generation::Modifiers {
                        edit: Some(channel_key("post-id")),
                        ..Default::default()
                    },
                    text_options("edit-id"),
                )
                .await
        }
    };
    let first = edit("First edit").await.unwrap_err();
    assert_eq!(first.status_code(), Some(408));
    assert_eq!(first.to_string(), "Timed Out");
    h.read().await;
    let second = edit("Second edit").await.unwrap_err();
    assert_eq!(second.status_code(), Some(409));
    h.quiet(Duration::from_millis(50)).await;
    // Twice the timeout after the first was sent.
    tokio::time::sleep(Duration::from_millis(350)).await;
    let socket = h.socket.clone();
    let third = tokio::spawn(async move {
        socket
            .send_message(
                CHANNEL,
                &generation::Content::text("Third edit"),
                &generation::Modifiers {
                    edit: Some(channel_key("post-id")),
                    ..Default::default()
                },
                text_options("edit-id"),
            )
            .await
    });
    let stanza = h.read().await;
    h.ack(&stanza, &[("edit", "3")]);
    third.await.unwrap().unwrap();
    assert!(h.updates(Duration::from_millis(50)).await.is_empty());
}

/// A retry resend to a channel is not fanned out (`device_fanout="false"`),
/// as upstream adds it before its channel branch.
#[tokio::test]
async fn a_channel_retry_is_not_fanned_out() {
    let mut h = Harness::start(Duration::from_secs(3)).await;
    let mut options = RelayOptions {
        message_id: Some("post-id".into()),
        ..Default::default()
    };
    options.stanza.retry = Some(baileys_rs::relay::Retry {
        jid: "200:3@s.whatsapp.net".into(),
        count: 1,
    });
    let message = proto::Message {
        conversation: Some("post".into()),
        ..Default::default()
    };
    h.socket
        .relay_message(CHANNEL, message.clone(), options)
        .await
        .unwrap();
    let stanza = h.read().await;
    assert_eq!(stanza.attrs["device_fanout"], "false");
    assert_eq!(stanza.attrs["type"], "text");
    h.socket
        .relay_message(
            CHANNEL,
            message,
            RelayOptions {
                message_id: Some("other-id".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!h.read().await.attrs.contains_key("device_fanout"));
}

/// Upstream's `newsletterServerIds`, an LRU of 1024: the least recently
/// used entry goes first, and reading one keeps it.
#[test]
fn server_ids_keep_the_last_1024_used() {
    let mut ids = baileys_rs::channels::ServerIds::default();
    for i in 0..1024 {
        ids.set(CHANNEL, &format!("p{i}"), &i.to_string());
    }
    assert_eq!(ids.get(CHANNEL, "p0").as_deref(), Some("0"));
    ids.set(CHANNEL, "p1024", "1024");
    // p1 was the least recently used once p0 was read.
    assert_eq!(ids.get(CHANNEL, "p1"), None);
    assert_eq!(ids.get(CHANNEL, "p0").as_deref(), Some("0"));
    assert_eq!(ids.get(CHANNEL, "p1024").as_deref(), Some("1024"));
    assert_eq!(ids.get("9876543210@newsletter", "p0"), None);
    ids.set(CHANNEL, "p0", "new");
    assert_eq!(ids.get(CHANNEL, "p0").as_deref(), Some("new"));
    ids.remove(CHANNEL, "p0");
    assert_eq!(ids.get(CHANNEL, "p0"), None);
    // Setting again after a removal still evicts in order.
    for i in 2..1030 {
        ids.set(CHANNEL, &format!("q{i}"), "q");
    }
    assert_eq!(ids.get(CHANNEL, "p1024"), None);
}

/// The key's `server_id` of upstream-shaped content: a reaction's
/// `react.key`, a delete's or an edit's key; an empty one counts as none.
#[test]
fn content_server_ids_come_from_the_target_key() {
    use serde_json::json;
    let read = generation::content_server_id;
    assert_eq!(
        read(&json!({"react": {"text": "x", "key": {"id": "P", "server_id": "1"}}})).as_deref(),
        Some("1")
    );
    assert_eq!(
        read(&json!({"delete": {"id": "P", "server_id": "2"}})).as_deref(),
        Some("2")
    );
    assert_eq!(
        read(&json!({"text": "t", "edit": {"id": "P", "server_id": "3"}})).as_deref(),
        Some("3")
    );
    assert_eq!(read(&json!({"delete": {"id": "P", "server_id": ""}})), None);
    assert_eq!(read(&json!({"delete": {"id": "P"}})), None);
    assert_eq!(read(&json!({"text": "t", "server_id": "4"})), None);
    assert_eq!(read(&json!({"react": {"text": "x"}})), None);
    assert_eq!(read(&json!("text")), None);
}

/// Cache hooks that record their use and always have an entry.
struct Cached(Arc<Mutex<Vec<&'static str>>>);
impl media::PrepareHooks for Cached {
    fn cache_get(
        &self,
        _key: String,
    ) -> futures_util::future::BoxFuture<'_, Result<Option<Vec<u8>>, media::Error>> {
        self.0.lock().unwrap().push("get");
        let cached = proto::Message {
            image_message: Some(Box::new(proto::message::ImageMessage {
                direct_path: Some("/cached".into()),
                // A fresh upload: upstream #3327 reuses one for two days.
                media_key_timestamp: Some(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs() as i64,
                ),
                ..Default::default()
            })),
            ..Default::default()
        };
        Box::pin(async move { Ok(Some(cached.encode_to_vec())) })
    }
    fn cache_set(
        &self,
        _key: String,
        _value: Vec<u8>,
    ) -> futures_util::future::BoxFuture<'_, Result<(), media::Error>> {
        self.0.lock().unwrap().push("set");
        Box::pin(async { Ok(()) })
    }
}

/// Channel media skips the media cache (upstream 7.1.1: the cache holds
/// encrypted chat media and no upload handle); without the channel flag a
/// channel send still reads it, as before.
#[tokio::test]
async fn channel_uploads_skip_the_media_cache() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), b"newsletter media").unwrap();
    let http = media::HttpClient::new().unwrap();
    for newsletter in [true, false] {
        let used = Arc::new(Mutex::new(vec![]));
        let seen = Arc::new(Mutex::new(vec![]));
        let uploader = Uploader {
            answer: serde_json::json!({"direct_path": "/media/example", "handle": "h"}),
            seen: seen.clone(),
        };
        let request = media::Request {
            input: media::Input::Url(file.path().to_str().unwrap().into()),
            payload: media::Payload::Image(Default::default()),
            video_note: false,
        };
        let mut options = media::PrepareOptions {
            destination: Some(CHANNEL.into()),
            cache: true,
            ..Default::default()
        };
        options.upload.newsletter = newsletter;
        let message = media::prepare(&request, &options, &http, &uploader, &Cached(used.clone()))
            .await
            .unwrap();
        let path = message.image_message.unwrap().direct_path;
        if newsletter {
            assert_eq!(path.as_deref(), Some("/media/example"));
            assert!(used.lock().unwrap().is_empty());
            assert_eq!(seen.lock().unwrap().len(), 1);
        } else {
            assert_eq!(path.as_deref(), Some("/cached"));
            assert_eq!(*used.lock().unwrap(), ["get"]);
            assert!(seen.lock().unwrap().is_empty());
        }
    }
}

/// A post's ACK while events are buffered (without the post's own upsert
/// in the buffer) still carries `update.key.server_id` when it leaves it.
#[tokio::test]
async fn a_buffered_post_ack_keeps_its_server_id() {
    let mut h = Harness::start(Duration::from_secs(3)).await;
    h.socket
        .send_message(
            CHANNEL,
            &generation::Content::text("Channel update"),
            &Default::default(),
            text_options("post-id"),
        )
        .await
        .unwrap();
    let post = h.read().await;
    h.socket.buffer_events();
    h.ack(&post, &[("server_id", "123")]);
    tokio::time::sleep(Duration::from_millis(100)).await;
    h.socket.flush_events().unwrap();
    let updates = h.updates(Duration::from_millis(300)).await;
    assert_eq!(updates.len(), 1, "{updates:?}");
    assert_eq!(updates[0][0]["update"]["key"]["server_id"], "123");
    assert_eq!(updates[0][0]["update"]["status"], 2);
    assert_eq!(updates[0][0]["key"]["id"], "post-id");
}

/// `Upload::matches` and `other_chat`, upstream's `isSameNewsletterUpload`
/// and the channel check of a mutation or reaction key.
#[test]
fn upload_matching_and_chat_checks() {
    use baileys_rs::channels::{Upload, other_chat};
    let none = Upload {
        handle: "h".into(),
        ..Default::default()
    };
    assert!(!none.matches(None, None));
    let path = Upload {
        handle: "h".into(),
        direct_path: Some("/p".into()),
        ..Default::default()
    };
    assert!(path.matches(None, Some("/p")));
    assert!(!path.matches(Some("u"), Some("/p")));
    // A device suffix is still the same chat; another server is not.
    assert!(!other_chat(Some("1234567890:3@newsletter"), CHANNEL));
    assert!(other_chat(Some("1234567890@s.whatsapp.net"), CHANNEL));
    assert!(!other_chat(None, CHANNEL));
}

/// A removed server ID leaves no stale entry that costs a live one its place.
#[test]
fn removed_server_ids_free_their_place() {
    let mut ids = baileys_rs::channels::ServerIds::default();
    for i in 0..1024 {
        ids.set(CHANNEL, &format!("p{i}"), "x");
    }
    ids.remove(CHANNEL, "p500");
    ids.set(CHANNEL, "new", "x");
    assert_eq!(ids.get(CHANNEL, "p0").as_deref(), Some("x"));
}

/// Upstream master (b3c2d0c5): a post's `mediatype` comes from
/// `getEncMediaType`, as `<enc>`'s does, so an event invite is published as
/// `url` media and a location, not in the channel media list, as `media`
/// without a `mediatype`.
#[test]
fn a_post_takes_its_media_type_from_the_enc_media_type() {
    use baileys_rs::channels::{Post, post_stanza};
    let attrs = indexmap::IndexMap::new();
    let stanza = |patched: &proto::Message| {
        post_stanza(Post {
            destination: "120363000000000000@newsletter",
            id: "ID",
            patched,
            mutation: None,
            subscriber_only: false,
            upload: None,
            additional_attributes: &attrs,
        })
    };
    let invite = proto::Message {
        event_invite_message: Some(Default::default()),
        ..Default::default()
    };
    let node = stanza(&invite);
    assert_eq!(node.attrs["type"], "media");
    assert_eq!(
        node.child("plaintext")
            .unwrap()
            .attrs
            .get("mediatype")
            .map(String::as_str),
        Some("url")
    );
    let location = proto::Message {
        location_message: Some(Default::default()),
        ..Default::default()
    };
    let node = stanza(&location);
    assert_eq!(node.attrs["type"], "media");
    assert_eq!(
        node.child("plaintext").unwrap().attrs.get("mediatype"),
        None
    );
}
