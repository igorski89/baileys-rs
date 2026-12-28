//! Stickers with sound (upstream #3105) and sticker packs (#3180 with
//! 82fc7b46e8) on the socket (roadmap track 11), replaying upstream 7.3.1's
//! `sendMessage` runs of `tests/fixtures/stickers.json`
//! (`scripts/generate-sticker-fixtures.mjs`) with the harness of
//! tests/socket_hd_albums_polls.rs (track 9): every `<enc>` decrypted by its
//! device and compared with upstream's plaintext, every upload's URL and
//! encrypted body, the returned message and the error. Media keys and
//! secrets are 0x07 bytes on both sides, and packs are made without an image
//! library on both sides (the hooks below stand in for upstream without
//! sharp or jimp). The built-in image work, the keys, the switch and what
//! the fixture can't show are tested by hand below.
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
    serde_json::from_str(include_str!("fixtures/stickers.json")).unwrap()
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

const PACK_UUID: &str = "0b1e7f4c-2d3a-4e5f-8a9b-0c1d2e3f4a5b";
fn is_png(data: &[u8]) -> bool {
    data.starts_with(&[0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a])
}
/// Upstream's run for media: the same clock, 0x07 media keys, its fixed
/// pack ID, and no image library: a sticker that isn't WebP is refused, a
/// PNG cover is the tray icon as it is, and there is no preview.
struct Clock;
impl media::PrepareHooks for Clock {
    fn now_ms(&self) -> Result<i64, media::Error> {
        Ok(NOW_MS)
    }
    fn media_key(&self) -> Result<[u8; 32], media::Error> {
        Ok([7; 32])
    }
    fn sticker_pack_id(&self) -> Result<String, media::Error> {
        Ok(PACK_UUID.into())
    }
    fn sticker_pack_webp(
        &self,
        _: Vec<u8>,
        index: usize,
    ) -> futures_util::future::BoxFuture<'_, Result<Vec<u8>, media::Error>> {
        Box::pin(async move {
            Err(media::Error::Rejected(format!(
                "sticker {index} is not a WebP image; install sharp to convert other formats"
            )))
        })
    }
    fn sticker_pack_tray_icon(
        &self,
        cover: Vec<u8>,
    ) -> futures_util::future::BoxFuture<'_, Result<Vec<u8>, media::Error>> {
        Box::pin(async move {
            if is_png(&cover) {
                Ok(cover)
            } else {
                Err(media::Error::Rejected(
                    "the sticker pack cover must be a PNG unless sharp or jimp is installed".into(),
                ))
            }
        })
    }
    fn sticker_pack_preview(
        &self,
        _: Vec<Vec<u8>>,
    ) -> futures_util::future::BoxFuture<'_, Result<Option<Vec<u8>>, media::Error>> {
        Box::pin(async { Ok(None) })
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
    for (pn, lid) in w["lids"].as_object().into_iter().flatten() {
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
    _push: mpsc::UnboundedSender<BinaryNode>,
    world: World,
    uploader: Uploader,
    server: tokio::task::JoinHandle<()>,
    _temp: tempfile::TempDir,
}
async fn session(fixture: &Value, channel_posts: bool, sound_sticker_forwards: bool) -> Session {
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
        query_timeout: Duration::from_secs(2),
        initialize_session: false,
        channel_posts,
        sound_sticker_forwards,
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
        _push: push,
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
        self.send_with(jid, content, options, media::PreparationHooks::new(Clock))
    }
    /// [`Self::send`] with other media hooks.
    fn send_with(
        &self,
        jid: &str,
        content: Value,
        options: Value,
        hooks: media::PreparationHooks,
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
            send_options.media_hooks = Some(hooks);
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
    async fn close(self) -> World {
        drop(self.sent);
        // A test may have closed it already.
        let _ = self.socket.close().await;
        let _ = self.server.await;
        self.world
    }
}

/// The fixture's `{type: "Padded", data, length, fill, tail?}` as a Buffer.
fn expand(value: &Value) -> Value {
    match value {
        Value::Array(items) => items.iter().map(expand).collect(),
        Value::Object(map) if map.get("type") == Some(&json!("Padded")) => {
            let head = STANDARD.decode(map["data"].as_str().unwrap()).unwrap();
            let tail = map
                .get("tail")
                .map(|t| STANDARD.decode(t.as_str().unwrap()).unwrap())
                .unwrap_or_default();
            let length = map["length"].as_u64().unwrap() as usize;
            let mut bytes = head;
            bytes.resize(length - tail.len(), map["fill"].as_u64().unwrap() as u8);
            bytes.extend(tail);
            json!({"type": "Buffer", "data": STANDARD.encode(bytes)})
        }
        Value::Object(map) => {
            Value::Object(map.iter().map(|(k, v)| (k.clone(), expand(v))).collect())
        }
        other => other.clone(),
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
    let mut s = session(fixture, jid.ends_with("@newsletter"), true).await;
    if let Some(answer) = case.get("upload") {
        s.uploader.answer = answer.clone();
    }
    let mut options = case["options"].clone();
    options["messageId"] = json!(format!("SEND_{}", case["name"].as_str().unwrap()));
    let result = s
        .send(jid, expand(&case["content"]), expand(&options))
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
    let mut uploads = s.uploader.seen.lock().unwrap().clone();
    // Upstream's run lists them by URL: the two uploads of a send run in parallel.
    uploads.sort_by_key(|(kind, hash, ..)| {
        media::upload_url("upload.example.test", *kind, hash, "test-auth")
    });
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
            match want.get("body") {
                Some(want) => assert_eq!(to_hex(body), want.as_str().unwrap(), "{name}: upload"),
                None => assert_eq!(
                    to_hex(&crypto::sha256(body)),
                    want["bodySha256"].as_str().unwrap(),
                    "{name}: upload"
                ),
            }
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
async fn stickers_with_sound_are_sent_as_upstream_sends_them() {
    check(&["sound_", "sticker_plain"]).await;
}
#[tokio::test]
async fn bad_sounds_are_refused_as_upstream_refuses_them() {
    check(&["reject_sound_"]).await;
}
#[tokio::test]
async fn sound_stickers_are_forwarded_and_quoted_as_upstream_does_it() {
    check(&["forward_sound_", "quote_sound_"]).await;
}
#[tokio::test]
async fn sticker_packs_are_sent_as_upstream_sends_them() {
    check(&["pack_"]).await;
}
#[tokio::test]
async fn bad_sticker_packs_are_refused_as_upstream_refuses_them() {
    check(&["reject_pack_"]).await;
}

// ---- by hand

fn case(name: &str) -> Value {
    fixture()["sends"]["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == name)
        .unwrap()
        .clone()
}
/// Send a fixture case's content and options, with the switch as given.
async fn send_case(
    name: &str,
    sound_sticker_forwards: bool,
    hooks: media::PreparationHooks,
) -> (proto::Message, Vec<Upload>) {
    let f = fixture();
    let case = case(name);
    let jid = case["jid"].as_str().unwrap();
    let s = session(&f, false, sound_sticker_forwards).await;
    let message = s
        .send_with(
            jid,
            expand(&case["content"]),
            expand(&case["options"]),
            hooks,
        )
        .await
        .unwrap()
        .unwrap()
        .message
        .unwrap();
    let uploads = s.uploader.seen.lock().unwrap().clone();
    s.close().await;
    (message, uploads)
}
fn sound_of(sticker: &proto::message::StickerMessage) -> Option<&proto::message::AudioMessage> {
    match &sticker.audio {
        Some(proto::message::sticker_message::Audio::AudioMessage(audio)) => Some(audio),
        None => None,
    }
}
fn clock() -> media::PreparationHooks {
    media::PreparationHooks::new(Clock)
}

#[tokio::test]
async fn without_the_switch_sound_stickers_are_forwarded_and_quoted_as_before() {
    // Forwarded unwrapped, with the sound, to a group and to a status.
    for name in ["forward_sound_group", "forward_sound_status"] {
        let (message, _) = send_case(name, false, clock()).await;
        assert!(message.audio_sticker_message.is_none(), "{name}");
        let sticker = message.sticker_message.as_ref().unwrap();
        assert_eq!(
            sound_of(sticker).unwrap().direct_path.as_deref(),
            Some("/v/audio")
        );
        // With the switch, as upstream (the replay shows the rest).
        let (message, _) = send_case(name, true, clock()).await;
        if name == "forward_sound_group" {
            let inner = message.audio_sticker_message.unwrap().message.unwrap();
            assert!(sound_of(inner.sticker_message.as_ref().unwrap()).is_some());
        } else {
            assert!(message.audio_sticker_message.is_none());
            assert!(sound_of(message.sticker_message.as_ref().unwrap()).is_none());
        }
    }
    // Quoted with its sound.
    let quote = |message: &proto::Message| {
        message
            .extended_text_message
            .as_ref()
            .unwrap()
            .context_info
            .as_ref()
            .unwrap()
            .quoted_message
            .as_ref()
            .unwrap()
            .sticker_message
            .clone()
            .unwrap()
    };
    let (message, _) = send_case("quote_sound_sticker", false, clock()).await;
    assert!(sound_of(&quote(&message)).is_some());
    let (message, _) = send_case("quote_sound_sticker", true, clock()).await;
    let quoted = quote(&message);
    assert!(sound_of(&quoted).is_none());
    assert_eq!(quoted.direct_path.as_deref(), Some("/v/sticker"));
    // A new sticker with sound goes as upstream either way.
    let (message, uploads) = send_case("sound_group", false, clock()).await;
    assert!(message.audio_sticker_message.is_some());
    assert_eq!(uploads.len(), 2);
}

/// Media keys 1, 2, 3, ... in the order asked for.
struct Counting(std::sync::atomic::AtomicU8);
impl media::PrepareHooks for Counting {
    fn now_ms(&self) -> Result<i64, media::Error> {
        Ok(NOW_MS)
    }
    fn media_key(&self) -> Result<[u8; 32], media::Error> {
        Ok([self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1; 32])
    }
}

#[tokio::test]
async fn a_sticker_and_its_sound_have_keys_of_their_own() {
    let hooks = media::PreparationHooks::new(Counting(Default::default()));
    let (message, uploads) = send_case("sound_group", true, hooks).await;
    let inner = message.audio_sticker_message.unwrap().message.unwrap();
    let sticker = inner.sticker_message.unwrap();
    let audio = sound_of(&sticker).unwrap();
    let (sticker_key, audio_key) = (
        sticker.media_key.clone().unwrap(),
        audio.media_key.clone().unwrap(),
    );
    assert_ne!(sticker_key, audio_key);
    let mut keys = vec![sticker_key[0], audio_key[0]];
    keys.sort();
    assert_eq!(keys, [1, 2]);
    // Each upload is encrypted with its own message's key, and the sound is
    // uploaded as audio.
    for (kind, _, _, body) in &uploads {
        let (key, sha) = match kind {
            media::MediaType::Sticker => (&sticker_key, sticker.file_sha256.clone().unwrap()),
            media::MediaType::Audio => (&audio_key, audio.file_sha256.clone().unwrap()),
            other => panic!("{other:?}"),
        };
        let plain =
            media::decrypt_verified(body, &media::Keys::derive(key, *kind).unwrap()).unwrap();
        assert_eq!(crypto::sha256(&plain).to_vec(), sha);
    }
    assert_eq!(audio.mimetype.as_deref(), Some("audio/ogg; codecs=opus"));
    assert_eq!(audio.seconds, Some(3));
    assert!(audio.ptt.is_none());
}

#[tokio::test]
async fn a_pack_sent_with_the_built_in_image_work_has_a_preview() {
    // The fixture's pack of four, with a PNG cover the `image` crate reads.
    struct Built;
    impl media::PrepareHooks for Built {
        fn now_ms(&self) -> Result<i64, media::Error> {
            Ok(NOW_MS)
        }
        fn media_key(&self) -> Result<[u8; 32], media::Error> {
            Ok([7; 32])
        }
    }
    let mut content = expand(&case("pack_four")["content"]);
    let mut cover = std::io::Cursor::new(vec![]);
    image::RgbaImage::from_pixel(64, 64, image::Rgba([255, 0, 255, 255]))
        .write_to(&mut cover, image::ImageFormat::Png)
        .unwrap();
    content["stickerPack"]["cover"] =
        json!({"type": "Buffer", "data": STANDARD.encode(cover.into_inner())});
    // Real WebP stickers, so the preview can be drawn.
    for (n, sticker) in content["stickerPack"]["stickers"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        let mut webp = std::io::Cursor::new(vec![]);
        image::RgbaImage::from_pixel(32, 32, image::Rgba([n as u8 * 60, 0, 0, 255]))
            .write_to(&mut webp, image::ImageFormat::WebP)
            .unwrap();
        sticker["data"] = json!({"type": "Buffer", "data": STANDARD.encode(webp.into_inner())});
    }
    let f = fixture();
    let mut s = session(&f, false, false).await;
    let message = s
        .send_with(G, content, json!({}), media::PreparationHooks::new(Built))
        .await
        .unwrap()
        .unwrap()
        .message
        .unwrap();
    let pack = message.sticker_pack_message.unwrap();
    assert!(pack.thumbnail_direct_path.is_some());
    let mut kinds: Vec<_> = s
        .uploader
        .seen
        .lock()
        .unwrap()
        .iter()
        .map(|u| u.0)
        .collect();
    kinds.sort_by_key(|k| k.as_str());
    assert_eq!(
        kinds,
        [
            media::MediaType::StickerPack,
            media::MediaType::StickerPackThumbnail
        ]
    );
    let stanza = s.next(Duration::from_secs(3)).await.unwrap();
    assert_eq!(stanza.attrs["type"], "media");
    s.close().await;
}

const G: &str = "120363000000000001@g.us";
