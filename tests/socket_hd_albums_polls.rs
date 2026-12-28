//! HD photos, albums and image polls on the socket (roadmap track 9:
//! upstream 7.1.1 rows 12 and 13 as 7.3.1 has them), replaying upstream
//! 7.3.1's `sendMessage` runs of `tests/fixtures/hd_albums_polls.json`
//! (`scripts/generate-hd-album-poll-fixtures.mjs`) with the harness of
//! tests/socket_send_addons.rs (track 8): the same content, options, device
//! lists, group and LID mappings; every `<enc>` decrypted by its device and
//! compared with upstream's plaintext, every upload's URL and encrypted
//! body, the returned message and the error. Media keys and secrets are
//! 0x07 bytes on both sides. The waiting for a parent's ACK, which the
//! fixture's foreign parents never do, is tested by hand below, after
//! upstream's __tests__/Socket/hd-association.test.ts.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    media,
    messages::{
        self,
        generation::{self, ContentHooks, GenerationHooks, content_from_json},
    },
    proto,
    signal::{self, direct, group},
    socket::{Config, SendOptions, Socket},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message as _;
use serde_json::{Value, json};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    time::{Duration, timeout},
};

const ME_LID: &str = "987654:7@lid";
const NOW_MS: i64 = 1_700_000_000_000;

fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn to_hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/hd_albums_polls.json")).unwrap()
}
fn store(temp: &tempfile::TempDir) -> SqliteAuthStore {
    let store = SqliteAuthStore::open(temp.path()).unwrap();
    let auth: Value = serde_json::from_str(include_str!("fixtures/auth.json")).unwrap();
    let mut creds: Credentials = serde_json::from_value(auth["empty"].clone()).unwrap();
    let connection: Value = serde_json::from_str(include_str!("fixtures/connection.json")).unwrap();
    let node = baileys_rs::binary::decode(&hex(connection["pair"][0]["stanza"].as_str().unwrap()))
        .unwrap();
    baileys_rs::connection::configure_successful_pairing(&node, &creds)
        .unwrap()
        .apply(&mut creds);
    store.save_credentials(&creds).unwrap();
    store
}

/// A receiving device: its own store, to decrypt what was sent to it.
struct Receiver {
    store: SqliteAuthStore,
    bundle: direct::Bundle,
}
fn receiver() -> Receiver {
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
    Receiver { store, bundle }
}

struct FixedDevices(HashMap<String, Vec<baileys_rs::devices::Device>>);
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

/// Upstream's run: `Date.now` fixed and `randomBytes` 0x07.
struct Fixed;
impl ContentHooks for Fixed {
    fn now_ms(&self) -> Result<i64, generation::Error> {
        Ok(NOW_MS)
    }
    fn message_secret(&self) -> Result<Vec<u8>, generation::Error> {
        Ok(vec![7; 32])
    }
    fn addon_iv(&self) -> Result<[u8; 12], generation::Error> {
        Ok([7; 12])
    }
}

/// Upstream's run for media: the same clock and 0x07 media keys.
struct Clock;
impl media::PrepareHooks for Clock {
    fn now_ms(&self) -> Result<i64, media::Error> {
        Ok(NOW_MS)
    }
    fn media_key(&self) -> Result<[u8; 32], media::Error> {
        Ok([7; 32])
    }
}
/// One upload: its kind, hash, whether it went to the channel paths, and
/// the bytes uploaded.
type Upload = (media::MediaType, String, bool, Vec<u8>);
/// Answers uploads as upstream's mocked fetch did, and records them.
#[derive(Clone)]
struct Uploader {
    answer: Value,
    seen: Arc<Mutex<Vec<Upload>>>,
}
impl media::MediaUploader for Uploader {
    fn upload_media<'a>(
        &'a self,
        path: std::path::PathBuf,
        kind: media::MediaType,
        hash: String,
        options: media::UploadOptions,
    ) -> futures_util::future::BoxFuture<'a, Result<media::UploadResponse, media::Error>> {
        let body = std::fs::read(path).unwrap();
        self.seen
            .lock()
            .unwrap()
            .push((kind, hash, options.newsletter, body));
        let answer = serde_json::from_value(self.answer.clone()).unwrap();
        Box::pin(async move { Ok(answer) })
    }
}

fn device_jid(user: &str, device: u64, server: &str) -> String {
    let (name, _) = user.split_once('@').unwrap();
    if device == 0 {
        format!("{name}@{server}")
    } else {
        format!("{name}:{device}@{server}")
    }
}

/// Everything the upstream run had, set up in a fresh store.
struct World {
    receivers: BTreeMap<String, Receiver>,
    devices: HashMap<String, Vec<baileys_rs::devices::Device>>,
    group: Value,
}
fn world(store: &SqliteAuthStore, fixture: &Value) -> World {
    let w = &fixture["sends"]["world"];
    let mut devices = HashMap::new();
    let mut receivers = BTreeMap::new();
    let repo = direct::Repository::new(store.clone());
    for (user, ids) in w["devices"].as_object().unwrap() {
        let server = user.split_once('@').unwrap().1;
        let mut list = vec![];
        let hosted = w["hosted"][user].as_array().cloned().unwrap_or_default();
        for (id, server) in ids
            .as_array()
            .unwrap()
            .iter()
            .map(|id| (id.as_u64().unwrap(), server))
            .chain(hosted.iter().map(|id| (id.as_u64().unwrap(), "hosted.lid")))
        {
            let jid = device_jid(user, id, server);
            list.push(baileys_rs::devices::Device::from(
                baileys_rs::jid::Jid::parse(&jid).unwrap(),
            ));
            if jid == ME_LID {
                continue;
            }
            let r = receiver();
            repo.inject_session(&jid, &r.bundle).unwrap();
            receivers.insert(jid, r);
        }
        devices.insert(user.clone(), list);
    }
    for (pn, lid) in w["lids"].as_object().unwrap() {
        repo.lid_mapping()
            .store_mappings(&[signal::mapping::Mapping {
                pn: pn.clone(),
                lid: lid.as_str().unwrap().into(),
            }])
            .unwrap();
    }
    let group = w["groups"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    World {
        receivers,
        devices,
        group,
    }
}

fn group_result(request: &BinaryNode, group: &Value) -> BinaryNode {
    let participants = group["participants"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| BinaryNode::new("participant").attr("jid", p["id"].as_str().unwrap()))
        .collect();
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("group")
                .attr(
                    "id",
                    group["id"].as_str().unwrap().trim_end_matches("@g.us"),
                )
                .attr("subject", "Synthetic")
                .attr("addressing_mode", group["addressingMode"].as_str().unwrap())
                .attr("creation", "0")
                .attr("s_t", "0")
                .with_content(NodeContent::Children(participants)),
        ]))
}

/// A connected socket over a scripted server: the stanzas it sends come out
/// of `sent`, and nodes put in `push` go to it.
struct Session {
    socket: Socket,
    sent: mpsc::UnboundedReceiver<BinaryNode>,
    push: mpsc::UnboundedSender<BinaryNode>,
    world: World,
    uploader: Uploader,
    server: tokio::task::JoinHandle<()>,
    _temp: tempfile::TempDir,
}
async fn session(fixture: &Value, channel_posts: bool, query_timeout: Duration) -> Session {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let world = world(&store, fixture);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        connect_timeout: Duration::from_secs(2),
        query_timeout,
        initialize_session: false,
        channel_posts,
        // Upstream 7.3.0's sidecars, which 7.3.1 always computes.
        streaming_sidecar: true,
        ..Default::default()
    };
    config.generation_hooks = GenerationHooks::new(Fixed);
    config.devices.store = Some(baileys_rs::devices::ExternalStore::new(FixedDevices(
        world.devices.clone(),
    )));
    let group = world.group.clone();
    let (sent_tx, sent) = mpsc::unbounded_channel::<BinaryNode>();
    let (push, mut push_rx) = mpsc::unbounded_channel::<BinaryNode>();
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        peer.send(BinaryNode::new("success").attr("lid", ME_LID))
            .await;
        loop {
            let node = tokio::select! {
                node = peer.read() => node,
                Some(node) = push_rx.recv() => {
                    peer.send(node).await;
                    continue;
                }
                _ = sent_tx.closed() => break,
            };
            match node.tag.as_str() {
                "message" => {
                    let _ = sent_tx.send(node);
                }
                "iq" if node.attrs.get("xmlns").is_some_and(|x| x == "w:g2") => {
                    peer.send(group_result(&node, &group)).await;
                }
                "iq" => peer.result(&node).await,
                _ => {}
            }
        }
    });
    let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
    socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
    Session {
        socket,
        sent,
        push,
        world,
        uploader: Uploader {
            answer: fixture["upload"].clone(),
            seen: Default::default(),
        },
        server,
        _temp: temp,
    }
}
impl Session {
    /// `send_message` with upstream-shaped content and options.
    fn send(
        &self,
        jid: &str,
        content: Value,
        options: Value,
    ) -> futures_util::future::BoxFuture<
        'static,
        Result<Option<proto::WebMessageInfo>, baileys_rs::socket::Error>,
    > {
        let socket = self.socket.clone();
        let uploader = self.uploader.clone();
        let jid = jid.to_owned();
        // Boxed: the send's future is large for a test thread's stack.
        Box::pin(async move {
            let (content, modifiers) = content_from_json(&content)?;
            let mut send_options = SendOptions::from_json(&options)?;
            // Not read from JSON (the connector schedules nothing).
            send_options.scheduled_timestamp = options["scheduledTimestamp"].as_u64();
            send_options.media_hooks = Some(media::PreparationHooks::new(Clock));
            send_options.content.media.uploader = Some(media::UploadFunction::new(uploader));
            socket
                .send_message(&jid, &content, &modifiers, send_options)
                .await
        })
    }
    /// The next stanza sent, if one comes within `wait`.
    async fn next(&mut self, wait: Duration) -> Option<BinaryNode> {
        timeout(wait, self.sent.recv()).await.ok().flatten()
    }
    fn ack(&self, from: &str, id: &str, extra: &[(&str, &str)]) {
        let mut ack = BinaryNode::new("ack")
            .attr("class", "message")
            .attr("from", from)
            .attr("id", id);
        for (name, value) in extra {
            ack = ack.attr(*name, *value);
        }
        self.push.send(ack).unwrap();
    }
    fn uploads(&self) -> usize {
        self.uploader.seen.lock().unwrap().len()
    }
    async fn close(self) -> World {
        drop(self.sent);
        // A test may have closed it already.
        let _ = self.socket.close().await;
        let _ = self.server.await;
        self.world
    }
}

/// Run one fixture case: the result, the stanzas, the uploads and the world.
async fn run(
    fixture: &Value,
    case: &Value,
) -> (
    Result<Option<proto::WebMessageInfo>, (String, Option<u16>)>,
    Vec<BinaryNode>,
    Vec<Upload>,
    World,
) {
    let jid = case["jid"].as_str().unwrap();
    let mut s = session(
        fixture,
        jid.ends_with("@newsletter"),
        Duration::from_secs(2),
    )
    .await;
    let mut options = case["options"].clone();
    options["messageId"] = json!(format!("SEND_{}", case["name"].as_str().unwrap()));
    let result = s
        .send(jid, case["content"].clone(), options)
        .await
        .map_err(|e| (e.to_string(), e.status_code()));
    let expected = case["stanzas"].as_array().unwrap().len();
    let mut sent = vec![];
    while sent.len() < expected {
        match s.next(Duration::from_secs(3)).await {
            Some(node) => sent.push(node),
            None => break,
        }
    }
    // Nothing more comes.
    if let Some(node) = s.next(Duration::from_millis(100)).await {
        sent.push(node);
    }
    let uploads = s.uploader.seen.lock().unwrap().clone();
    let world = s.close().await;
    (result, sent, uploads, world)
}

/// Decrypt a pairwise `<enc>` sent to `jid`.
fn pairwise_plaintext(world: &World, jid: &str, enc: &BinaryNode) -> Vec<u8> {
    let r = world
        .receivers
        .get(jid)
        .unwrap_or_else(|| panic!("no receiver {jid}"));
    let kind = if enc.attrs["type"] == "pkmsg" {
        direct::MessageType::PreKey
    } else {
        direct::MessageType::Signal
    };
    let Some(NodeContent::Bytes(bytes)) = &enc.content else {
        panic!("no ciphertext for {jid}")
    };
    let bytes = direct::Repository::new(r.store.clone())
        .decrypt("123456789:7@s.whatsapp.net", kind, bytes)
        .unwrap();
    messages::unpad(&bytes).unwrap().to_vec()
}
/// Upstream's record: sender keys blanked.
fn blank(plain: &[u8]) -> (String, Option<Vec<u8>>) {
    let mut m = proto::Message::decode(plain).unwrap();
    let key = m.sender_key_distribution_message.as_mut().map(|d| {
        d.axolotl_sender_key_distribution_message
            .replace(vec![])
            .unwrap_or_default()
    });
    (to_hex(&m.encode_to_vec()), key)
}
fn shape(node: &BinaryNode) -> Value {
    let mut out = json!({"tag": node.tag, "attrs": node.attrs});
    match &node.content {
        Some(NodeContent::Bytes(b)) => out["bytes"] = json!(to_hex(b)),
        Some(NodeContent::Children(c)) => out["content"] = c.iter().map(shape).collect(),
        _ => {}
    }
    out
}
fn without(attrs: &Value, names: &[&str]) -> Value {
    let mut attrs = attrs.as_object().unwrap().clone();
    for name in names {
        attrs.remove(*name);
    }
    Value::Object(attrs)
}

/// The stanza as upstream's record has it.
fn record(world: &World, node: &BinaryNode) -> Value {
    let children = match &node.content {
        Some(NodeContent::Children(c)) => c.clone(),
        _ => vec![],
    };
    let mut sender_key = None;
    let mut participants = vec![];
    if let Some(list) = children.iter().find(|c| c.tag == "participants") {
        for to in list.all_children() {
            let jid = to.attrs["jid"].clone();
            let enc = to.child("enc").unwrap();
            let (plain, key) = blank(&pairwise_plaintext(world, &jid, enc));
            if let Some(key) = key {
                sender_key = Some(key);
            }
            let attrs = without(&json!(enc.attrs), &["type"]);
            participants.push(json!({"jid": jid, "attrs": attrs, "plaintext": plain}));
        }
    }
    participants.sort_by_key(|p| p["jid"].as_str().unwrap().to_owned());
    let content: Vec<Value> = children
        .iter()
        .filter(|c| c.tag != "device-identity" && c.tag != "reporting")
        .map(|c| match c.tag.as_str() {
            "enc" if c.attrs["type"] == "skmsg" => {
                let plaintext = match &c.content {
                    Some(NodeContent::Bytes(bytes)) => {
                        let groups = group::Repository::new(SqliteAuthStore::in_memory().unwrap());
                        let name =
                            signal::SenderKeyName::new(&node.attrs["to"], ME_LID).unwrap();
                        groups
                            .process_distribution(&name, sender_key.as_deref().unwrap())
                            .unwrap();
                        let bytes = groups.decrypt(&name, bytes).unwrap();
                        json!(to_hex(messages::unpad(&bytes).unwrap()))
                    }
                    _ => Value::Null,
                };
                json!({"tag": "enc", "attrs": c.attrs, "plaintext": plaintext})
            }
            "enc" => {
                // A resend names the device as participant.
                let jid = node
                    .attrs
                    .get("participant")
                    .unwrap_or(&node.attrs["to"])
                    .clone();
                let plain = blank(&pairwise_plaintext(world, &jid, c)).0;
                json!({"tag": "enc", "attrs": without(&json!(c.attrs), &["type"]), "plaintext": plain})
            }
            "participants" => json!({"tag": "participants", "to": participants}),
            _ => shape(c),
        })
        .collect();
    json!({"tag": node.tag, "attrs": node.attrs, "content": content})
}
fn upstream(stanza: &Value) -> Value {
    let mut stanza = stanza.clone();
    stanza["content"]
        .as_array_mut()
        .unwrap()
        .retain(|child| child["tag"] != "reporting");
    for child in stanza["content"].as_array_mut().unwrap() {
        if child["tag"] == "participants" {
            child["to"]
                .as_array_mut()
                .unwrap()
                .sort_by_key(|p| p["jid"].as_str().unwrap().to_owned());
        }
    }
    stanza
}

/// Upstream's error texts where this port words them otherwise.
fn same_error(ours: &str, upstream: &str) -> bool {
    ours == upstream
}
async fn check(names: &[&str]) {
    let f = fixture();
    let cases: Vec<_> = f["sends"]["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| {
            names
                .iter()
                .any(|n| c["name"].as_str().unwrap().starts_with(n))
        })
        .collect();
    assert!(!cases.is_empty());
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let (result, sent, uploads, world) = run(&f, case).await;
        let expected = &case["result"];
        match result {
            Ok(message) => {
                assert!(
                    expected["ok"].as_bool().unwrap(),
                    "{name}: sent, upstream failed: {expected}"
                );
                // What the caller gets back (and own events carry).
                let message = message.unwrap().message.unwrap();
                assert_eq!(
                    to_hex(&message.encode_to_vec()),
                    expected["message"].as_str().unwrap(),
                    "{name}: returned message"
                );
            }
            Err((error, status)) => {
                assert!(!expected["ok"].as_bool().unwrap(), "{name}: {error}");
                assert!(
                    same_error(&error, expected["error"].as_str().unwrap()),
                    "{name}: {error}"
                );
                assert_eq!(status.map(u64::from), expected["status"].as_u64(), "{name}");
            }
        }
        let want_uploads = case["uploads"].as_array().unwrap();
        assert_eq!(uploads.len(), want_uploads.len(), "{name}: uploads");
        for ((kind, hash, newsletter, body), want) in uploads.iter().zip(want_uploads) {
            let url = if *newsletter {
                media::newsletter_upload_url("upload.example.test", *kind, hash, "test-auth")
            } else {
                media::upload_url("upload.example.test", *kind, hash, "test-auth")
            };
            assert_eq!(
                url.split('?').next().unwrap(),
                want["url"].as_str().unwrap(),
                "{name}: upload URL"
            );
            assert_eq!(
                to_hex(body),
                want["body"].as_str().unwrap(),
                "{name}: upload"
            );
        }
        let want = case["stanzas"].as_array().unwrap();
        assert_eq!(sent.len(), want.len(), "{name}: {sent:?}");
        for (got, want) in sent.iter().zip(want) {
            let reporting = want["content"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["tag"] == "reporting");
            if !reporting {
                assert!(got.child("reporting").is_none(), "{name}: {got:?}");
            }
            let got = record(&world, got);
            let want = upstream(want);
            assert_eq!(got, want, "{name}");
        }
    }
}

#[tokio::test]
async fn hd_copies_are_sent_as_upstream_sends_them() {
    check(&["hd_", "hevc_", "av1_", "original_"]).await;
}
#[tokio::test]
async fn other_association_types_are_written_as_given() {
    check(&["bot_plugin", "unknown_type", "status_reaction_type"]).await;
}
#[tokio::test]
async fn poll_option_images_are_sent_as_upstream_sends_them() {
    check(&["media_poll_child"]).await;
}
#[tokio::test]
async fn albums_are_sent_as_upstream_sends_them() {
    check(&["album_"]).await;
}
#[tokio::test]
async fn image_polls_are_sent_as_upstream_sends_them() {
    check(&["poll_"]).await;
}
#[tokio::test]
async fn bad_associations_are_refused_as_upstream_refuses_them() {
    check(&["reject_"]).await;
}
#[tokio::test]
async fn channel_children_are_published_as_upstream_publishes_them() {
    check(&["channel_"]).await;
}

// ---- waiting for the parent's ACK (upstream's hd-association.test.ts)

const G: &str = "120363000000000001@g.us";
const C: &str = "800@lid";
const CH: &str = "1234567890@newsletter";
fn media() -> Value {
    json!({"type": "Buffer", "data": STANDARD.encode(b"standard media")})
}
fn own_key(chat: &str, id: &str) -> Value {
    json!({"remoteJid": chat, "fromMe": true, "id": id})
}
/// The decrypted payload a sent 1:1 stanza carries to the contact's device.
fn contact_payload(world: &World, node: &BinaryNode) -> proto::Message {
    let recorded = record(world, node);
    let to = recorded["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["tag"] == "participants")
        .unwrap()["to"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["jid"] == C)
        .unwrap()
        .clone();
    proto::Message::decode(hex(to["plaintext"].as_str().unwrap()).as_slice()).unwrap()
}
fn association_of(message: &proto::Message) -> (i32, String) {
    let association = message
        .message_context_info
        .as_ref()
        .unwrap()
        .message_association
        .as_ref()
        .unwrap();
    (
        association.association_type.unwrap(),
        association
            .parent_message_key
            .as_ref()
            .unwrap()
            .id
            .clone()
            .unwrap(),
    )
}

/// A child goes out, and its media is uploaded, only once the parent's ACK
/// came; an ACK for another chat does not count.
#[tokio::test]
async fn an_hd_child_waits_for_its_parents_ack() {
    timeout(Duration::from_secs(20), async {
        let f = fixture();
        for (chat, ack_from) in [(G, G), (C, C), (C, "800:1@lid")] {
            let mut s = Box::pin(session(&f, false, Duration::from_secs(5))).await;
            let parent = s
                .send(
                    chat,
                    json!({"image": media()}),
                    json!({"messageId": "parent"}),
                )
                .await
                .unwrap()
                .unwrap();
            assert!(s.next(Duration::from_secs(3)).await.is_some());
            assert_eq!(s.uploads(), 1);
            let child = tokio::spawn(s.send(
                chat,
                json!({"image": media(), "association": {"type": "HD", "parent": parent.key}}),
                json!({}),
            ));
            s.ack("120363000000000099@g.us", "parent", &[]);
            s.ack(chat, "parent", &[("edit", "1")]);
            assert!(
                s.next(Duration::from_millis(1500)).await.is_none(),
                "{chat}"
            );
            assert_eq!(s.uploads(), 1, "{chat}");
            s.ack(ack_from, "parent", &[]);
            let sent = child.await.unwrap().unwrap().unwrap();
            let node = s.next(Duration::from_secs(3)).await.unwrap();
            assert_eq!(node.attrs["id"], sent.key.unwrap().id.unwrap());
            assert_eq!(s.uploads(), 2);
            assert_eq!(
                meta(&node),
                vec![("message_association_type", "hd_image_dual_upload")]
            );
            s.close().await;
        }
    })
    .await
    .unwrap();
}
fn meta(node: &BinaryNode) -> Vec<(&str, &str)> {
    node.all_children()
        .iter()
        .filter(|n| n.tag == "meta")
        .flat_map(|n| n.attrs.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        .collect()
}

/// Upstream's BOT_PLUGIN and MEDIA_POLL children wait too (here in a 1:1
/// chat, whose payloads decrypt one by one); an album's
/// images, a parent that isn't ours and an acknowledged parent don't.
#[tokio::test]
async fn which_children_wait() {
    timeout(Duration::from_secs(30), async {
        let f = fixture();
        let poll = json!({"poll": {"name": "Color?", "values": ["Red"], "contentType": "IMAGE",
            "optionImageHashes": [{"type": "Buffer", "data": STANDARD.encode([1u8; 32])}]}});
        let album = json!({"album": {"expectedImageCount": 2}});
        let cases = [
            (json!({"text": "p"}), json!({"text": "plugin", "association": {"type": "BOT_PLUGIN", "parent": own_key(C, "parent")}}), true, 7, 2),
            (poll.clone(), json!({"image": media(), "caption": "Red", "association": {"type": "MEDIA_POLL", "parent": own_key(C, "parent")}}), true, 7, 7),
            // Missing fromMe counts as ours, and no chat means this chat.
            (json!({"image": media()}), json!({"image": media(), "association": {"type": "HD", "parent": {"id": "parent"}}}), true, 7, 10),
            (album.clone(), json!({"image": media(), "association": {"type": "MEDIA_ALBUM", "parent": own_key(C, "parent")}}), false, 7, 1),
            (album, json!({"image": media(), "albumParentKey": own_key(C, "parent")}), false, 7, 1),
            (json!({"image": media()}), json!({"image": media(), "association": {"type": "HD", "parent": {"remoteJid": C, "fromMe": false, "id": "parent"}}}), false, 7, 10),
            (json!({"image": media()}), json!({"image": media(), "association": {"type": "HD", "parent": own_key(C, "other")}}), false, 7, 10),
        ];
        for (index, (parent, child, waits, _, kind)) in cases.into_iter().enumerate() {
            let mut s = Box::pin(session(&f, false, Duration::from_secs(5))).await;
            s.send(C, parent, json!({"messageId": "parent"})).await.unwrap();
            assert!(s.next(Duration::from_secs(3)).await.is_some());
            let uploads = s.uploads();
            let child = tokio::spawn(s.send(C, child, json!({"messageId": "child"})));
            // A child that waits sends nothing; one that doesn't is sent.
            let early = s
                .next(Duration::from_millis(if waits { 1500 } else { 3000 }))
                .await;
            assert_eq!(early.is_none(), waits, "case {index}");
            if waits {
                assert_eq!(s.uploads(), uploads, "case {index}");
                s.ack(C, "parent", &[]);
            }
            child.await.unwrap().unwrap();
            let node = match early {
                Some(node) => node,
                None => s.next(Duration::from_secs(3)).await.unwrap(),
            };
            assert_eq!(node.attrs["id"], "child", "case {index}");
            let payload = contact_payload(&s.world, &node);
            assert_eq!(association_of(&payload).0, kind, "case {index}");
            s.close().await;
        }
        // An acknowledged parent: the child goes at once.
        let mut s = Box::pin(session(&f, false, Duration::from_secs(5))).await;
        s.send(C, json!({"image": media()}), json!({"messageId": "parent"})).await.unwrap();
        s.next(Duration::from_secs(3)).await.unwrap();
        s.ack(C, "parent", &[]);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let child = tokio::spawn(s.send(C, json!({"image": media(), "association": {"type": "HD", "parent": own_key(C, "parent")}}), json!({})));
        assert!(s.next(Duration::from_millis(500)).await.is_some());
        child.await.unwrap().unwrap();
        s.close().await;
    })
    .await
    .unwrap();
}

/// An error ACK fails the child with its code, no ACK with the query
/// timeout's 408, a closed connection with 428; nothing of it is uploaded.
#[tokio::test]
async fn a_child_fails_with_its_parent() {
    timeout(Duration::from_secs(20), async {
        let f = fixture();
        for outcome in ["400", "", "timeout", "close"] {
            // Only the timeout case runs on a short query timeout; the 1:1
            // chat needs no query to send the parent.
            let wait = if outcome == "timeout" { 400 } else { 5000 };
            let mut s = Box::pin(session(&f, false, Duration::from_millis(wait))).await;
            s.send(C, json!({"image": media()}), json!({"messageId": "parent"})).await.unwrap();
            s.next(Duration::from_secs(3)).await.unwrap();
            let child = tokio::spawn(s.send(
                C,
                json!({"image": media(), "association": {"type": "HD", "parent": own_key(C, "parent")}}),
                json!({}),
            ));
            tokio::time::sleep(Duration::from_millis(100)).await;
            match outcome {
                "timeout" => {}
                "close" => s.socket.close().await.unwrap(),
                "" => s.ack(C, "parent", &[("error", "0")]),
                error => s.ack(C, "parent", &[("error", error)]),
            }
            let error = child.await.unwrap().unwrap_err();
            let status = match outcome {
                "400" => 400,
                "" => 502,
                "timeout" => 408,
                _ => 428,
            };
            assert_eq!(error.status_code(), Some(status), "{outcome}: {error}");
            assert_eq!(s.uploads(), 1, "{outcome}");
            assert!(s.next(Duration::from_millis(100)).await.is_none());
            s.close().await;
        }
    })
    .await
    .unwrap();
}

/// The HD mark is read from the message, so a message relayed by hand or
/// resent to one device carries it too.
#[tokio::test]
async fn relayed_and_resent_hd_children_are_marked() {
    timeout(Duration::from_secs(20), async {
        let f = fixture();
        let mut s = Box::pin(session(&f, false, Duration::from_secs(5))).await;
        let message = proto::Message {
            associated_child_message: Some(Box::new(proto::message::FutureProofMessage {
                message: Some(Box::new(proto::Message {
                    image_message: Some(Default::default()),
                    ..Default::default()
                })),
            })),
            message_context_info: Some(proto::MessageContextInfo {
                message_association: Some(proto::MessageAssociation {
                    association_type: Some(10),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        for retry in [None, Some("801:3@lid")] {
            let mut options = baileys_rs::socket::RelayOptions {
                message_id: Some("HD".into()),
                ..Default::default()
            };
            options.stanza.retry = retry.map(|jid| baileys_rs::relay::Retry {
                jid: jid.into(),
                count: 1,
            });
            s.socket
                .relay_message(G, message.clone(), options)
                .await
                .unwrap();
            let node = s.next(Duration::from_secs(3)).await.unwrap();
            assert_eq!(
                meta(&node),
                vec![("message_association_type", "hd_image_dual_upload")],
                "{retry:?}"
            );
            assert_eq!(node.attrs["type"], "media");
        }
        // Another association, or one inside a wrapper, is not marked.
        let mut other = message.clone();
        other
            .message_context_info
            .as_mut()
            .unwrap()
            .message_association
            .as_mut()
            .unwrap()
            .association_type = Some(5);
        let wrapped = proto::Message {
            ephemeral_message: Some(Box::new(proto::message::FutureProofMessage {
                message: Some(Box::new(message.clone())),
            })),
            ..Default::default()
        };
        for (index, message) in [other, wrapped].into_iter().enumerate() {
            let options = baileys_rs::socket::RelayOptions {
                message_id: Some(format!("OTHER{index}")),
                ..Default::default()
            };
            s.socket.relay_message(G, message, options).await.unwrap();
            let node = s.next(Duration::from_secs(3)).await.unwrap();
            assert!(meta(&node).is_empty(), "{index}");
        }
        s.close().await;
    })
    .await
    .unwrap();
}

/// With `Config::channel_posts` a channel's HD child waits for the post's
/// publish ACK as well (upstream's newsletter-media test), and is published
/// unwrapped with the channel's own mark.
#[tokio::test]
async fn a_channel_hd_child_waits_for_the_posts_ack() {
    timeout(Duration::from_secs(20), async {
        let f = fixture();
        let mut s = session(&f, true, Duration::from_secs(5)).await;
        s.send(CH, json!({"image": media()}), json!({"messageId": "parent"})).await.unwrap();
        s.next(Duration::from_secs(3)).await.unwrap();
        let child = tokio::spawn(s.send(
            CH,
            json!({"image": media(), "association": {"type": "HD", "parent": own_key(CH, "parent")}}),
            json!({"messageId": "child"}),
        ));
        assert!(s.next(Duration::from_millis(1500)).await.is_none());
        assert_eq!(s.uploads(), 1);
        s.ack(CH, "parent", &[("server_id", "100")]);
        child.await.unwrap().unwrap();
        let node = s.next(Duration::from_secs(3)).await.unwrap();
        assert_eq!(node.attrs["id"], "child");
        assert_eq!(
            meta(&node),
            vec![("message_association_type", "hd_image_dual_upload")]
        );
        s.close().await;
    })
    .await
    .unwrap();
}

/// A resend (`retry`) and an edit are not tracked, so nothing waits for
/// them, as upstream's `trackParentAck` leaves them out.
#[tokio::test]
async fn resends_and_edits_are_not_waited_for() {
    timeout(Duration::from_secs(20), async {
        let f = fixture();
        let mut s = Box::pin(session(&f, false, Duration::from_secs(5))).await;
        let message = proto::Message {
            conversation: Some("x".into()),
            ..Default::default()
        };
        let mut resend = baileys_rs::socket::RelayOptions {
            message_id: Some("RESENT".into()),
            ..Default::default()
        };
        resend.stanza.retry = Some(baileys_rs::relay::Retry {
            jid: "801:3@lid".into(),
            count: 1,
        });
        let mut edit = baileys_rs::socket::RelayOptions {
            message_id: Some("EDITED".into()),
            ..Default::default()
        };
        edit.stanza
            .additional_attributes
            .insert("edit".into(), "1".into());
        for (id, options) in [("RESENT", resend), ("EDITED", edit)] {
            s.socket.relay_message(G, message.clone(), options).await.unwrap();
            s.next(Duration::from_secs(3)).await.unwrap();
            let child = tokio::spawn(s.send(
                G,
                json!({"text": "reply", "association": {"type": "BOT_PLUGIN", "parent": own_key(G, id)}}),
                json!({}),
            ));
            assert!(s.next(Duration::from_secs(3)).await.is_some(), "{id}");
            child.await.unwrap().unwrap();
        }
        s.close().await;
    })
    .await
    .unwrap();
}

/// Prepared media, which upstream doesn't have, counts as what its message
/// holds.
#[tokio::test]
async fn prepared_media_counts_by_its_message() {
    timeout(Duration::from_secs(20), async {
        let f = fixture();
        let mut s = Box::pin(session(&f, false, Duration::from_secs(5))).await;
        let association = baileys_rs::messages::association::Association {
            kind: "HD".into(),
            parent: proto::MessageKey {
                remote_jid: Some(G.into()),
                from_me: Some(true),
                id: Some("PARENT".into()),
                participant: None,
            },
        };
        let modifiers = generation::Modifiers {
            association: Some(association),
            ..Default::default()
        };
        let image = proto::Message {
            image_message: Some(Default::default()),
            ..Default::default()
        };
        let video = |ptv: bool, gif: bool| proto::Message {
            video_message: (!ptv).then(|| {
                Box::new(proto::message::VideoMessage {
                    gif_playback: gif.then_some(true),
                    ..Default::default()
                })
            }),
            ptv_message: ptv.then(Default::default),
            ..Default::default()
        };
        let document = proto::Message {
            document_message: Some(Default::default()),
            ..Default::default()
        };
        let cases = [
            (image, Ok(10)),
            (video(false, false), Ok(5)),
            (
                video(true, false),
                Err("Association type HD requires a regular video"),
            ),
            (
                video(false, true),
                Err("Association type HD requires a regular video"),
            ),
            (
                document,
                Err("Association type HD requires image or video content"),
            ),
        ];
        for (index, (message, want)) in cases.into_iter().enumerate() {
            let content = generation::Content::PreparedMedia(Box::new(message));
            let sent = s
                .socket
                .send_message(G, &content, &modifiers, SendOptions::default())
                .await;
            match want {
                Ok(kind) => {
                    let sent = sent.unwrap().unwrap().message.unwrap();
                    assert_eq!(association_of(&sent).0, kind, "{index}");
                    assert_eq!(
                        sent.associated_child_message.is_some(),
                        kind == 10,
                        "{index}"
                    );
                    s.next(Duration::from_secs(3)).await.unwrap();
                }
                Err(text) => assert_eq!(sent.unwrap_err().to_string(), text, "{index}"),
            }
        }
        s.close().await;
    })
    .await
    .unwrap();
}

/// A parent in another chat is waited for under its own chat, and a second
/// send that reuses a waiting parent's ID leaves the first entry in place,
/// so the one ACK still releases the child (upstream's `sendWithAckTracking`
/// only sends again then).
#[tokio::test]
async fn a_parent_is_found_by_its_own_chat_and_first_send() {
    timeout(Duration::from_secs(30), async {
        let f = fixture();
        let child = |chat: &str| {
            json!({"text": "reply", "association": {"type": "BOT_PLUGIN", "parent": own_key(chat, "parent")}})
        };
        // The parent in the group, the child in the 1:1 chat.
        let mut s = Box::pin(session(&f, false, Duration::from_secs(5))).await;
        s.send(G, json!({"text": "p"}), json!({"messageId": "parent"})).await.unwrap();
        s.next(Duration::from_secs(3)).await.unwrap();
        let waiting = tokio::spawn(s.send(C, child(G), json!({})));
        assert!(s.next(Duration::from_millis(1500)).await.is_none());
        s.ack(G, "parent", &[]);
        waiting.await.unwrap().unwrap();
        assert!(s.next(Duration::from_secs(3)).await.is_some());
        s.close().await;
        // The ID sent again while the first waits for its ACK.
        let mut s = Box::pin(session(&f, false, Duration::from_secs(5))).await;
        s.send(G, json!({"text": "p"}), json!({"messageId": "parent"})).await.unwrap();
        s.next(Duration::from_secs(3)).await.unwrap();
        let waiting = tokio::spawn(s.send(G, child(G), json!({"messageId": "child"})));
        tokio::time::sleep(Duration::from_millis(300)).await;
        s.send(G, json!({"text": "again"}), json!({"messageId": "parent"})).await.unwrap();
        assert_eq!(s.next(Duration::from_secs(3)).await.unwrap().attrs["id"], "parent");
        s.ack(G, "parent", &[]);
        waiting.await.unwrap().unwrap();
        assert_eq!(s.next(Duration::from_secs(3)).await.unwrap().attrs["id"], "child");
        s.close().await;
    })
    .await
    .unwrap();
}

/// With `Config::channel_posts`, a channel edit (published under the post's
/// ID with the edited content) carries the association on the edited
/// message, as 7.3.1's `associateMessage` does for `newsletterTargetId`.
#[tokio::test]
async fn a_channel_edit_carries_the_association() {
    timeout(Duration::from_secs(20), async {
        let f = fixture();
        let mut s = Box::pin(session(&f, true, Duration::from_secs(5))).await;
        let edit = tokio::spawn(s.send(
            CH,
            json!({"text": "edited", "edit": own_key(CH, "POST"),
                "association": {"type": "BOT_PLUGIN", "parent": own_key(CH, "PARENT")}}),
            json!({}),
        ));
        let node = s.next(Duration::from_secs(3)).await.unwrap();
        assert_eq!(node.attrs["id"], "POST");
        assert_eq!(node.attrs["edit"], "3");
        s.ack(CH, "POST", &[("edit", "3")]);
        edit.await.unwrap().unwrap();
        let Some(NodeContent::Bytes(plaintext)) = &node.child("plaintext").unwrap().content else {
            panic!("no plaintext")
        };
        let published = proto::Message::decode(plaintext.as_slice()).unwrap();
        assert_eq!(
            published
                .extended_text_message
                .as_ref()
                .unwrap()
                .text
                .as_deref(),
            Some("edited")
        );
        assert_eq!(association_of(&published), (2, "PARENT".into()));
        s.close().await;
    })
    .await
    .unwrap();
}
