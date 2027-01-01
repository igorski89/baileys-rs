//! Sending group history on the socket (roadmap track 12), replaying upstream
//! 7.3.1's `sendGroupHistory` runs of `tests/fixtures/group_history_socket.json`
//! (`scripts/generate-group-history-socket-fixtures.mjs`) with the harness of
//! tests/socket_stickers.rs (track 11): every `<enc>` decrypted by its device
//! and compared with upstream's plaintext, the `<reporting>` node, the
//! uploaded `GroupHistory` (decrypted and inflated: flate2 compresses
//! differently from Node's zlib, so the bundle's two file hashes are checked
//! against our own upload instead), the result and the error. Media keys,
//! secrets and the clock are fixed on both sides; message IDs are random here
//! and compared as such. What the fixture can't show (retries, a notice that
//! fails to go out, own events, the JSON options) is tested by hand below.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    group_history::{self as gh, StoredMessage},
    media,
    messages::{
        self,
        generation::{self, ContentHooks, GenerationHooks},
    },
    proto,
    signal::{self, direct, group},
    socket::{Config, SendGroupHistoryOptions, SendGroupHistoryResult, Socket},
};
use prost::Message as _;
use serde_json::{Value, json};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{Arc, Mutex},
};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    time::{Duration, timeout},
};

const ME: &str = "123456789:7@s.whatsapp.net";
const ME_LID: &str = "987654:7@lid";
const NOW_MS: i64 = 1_800_000_000_000;
const NOW: u64 = 1_800_000_000;
const G: &str = "120363000000000000@g.us";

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
    serde_json::from_str(include_str!("fixtures/group_history_socket.json")).unwrap()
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
}
struct Clock;
impl media::PrepareHooks for Clock {
    fn now_ms(&self) -> Result<i64, media::Error> {
        Ok(NOW_MS)
    }
    fn media_key(&self) -> Result<[u8; 32], media::Error> {
        Ok([7; 32])
    }
}
type Uploads = Arc<Mutex<Vec<(media::MediaType, String, Vec<u8>)>>>;
/// Answers uploads as upstream's mocked fetch did, and records them.
#[derive(Clone)]
struct Uploader {
    answer: Value,
    seen: Uploads,
}
impl media::MediaUploader for Uploader {
    fn upload_media<'a>(
        &'a self,
        path: std::path::PathBuf,
        kind: media::MediaType,
        hash: String,
        _: media::UploadOptions,
    ) -> futures_util::future::BoxFuture<'a, Result<media::UploadResponse, media::Error>> {
        let body = std::fs::read(path).unwrap();
        self.seen.lock().unwrap().push((kind, hash, body));
        let answer = serde_json::from_value(self.answer.clone()).unwrap();
        Box::pin(async move { Ok(answer) })
    }
}

fn device_jid(user: &str, device: u64) -> String {
    let (name, server) = user.split_once('@').unwrap();
    if device == 0 {
        format!("{name}@{server}")
    } else {
        format!("{name}:{device}@{server}")
    }
}

struct World {
    receivers: BTreeMap<String, Receiver>,
    devices: HashMap<String, Vec<baileys_rs::devices::Device>>,
}
/// Devices and sessions as the case has them: no session for a device
/// upstream could not encrypt for.
fn world(store: &SqliteAuthStore, f: &Value, case: &Value) -> World {
    let mut all = f["world"]["devices"].as_object().unwrap().clone();
    if let Some(extra) = case["devices"].as_object() {
        all.extend(extra.clone());
    }
    let unencryptable: Vec<&str> = case["unencryptable"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    let mut devices = HashMap::new();
    let mut receivers = BTreeMap::new();
    let repo = direct::Repository::new(store.clone());
    for (user, ids) in &all {
        let mut list = vec![];
        for id in ids.as_array().unwrap() {
            let jid = device_jid(user, id.as_u64().unwrap());
            list.push(baileys_rs::devices::Device::from(
                baileys_rs::jid::Jid::parse(&jid).unwrap(),
            ));
            if jid == ME_LID || jid == ME || unencryptable.contains(&jid.as_str()) {
                continue;
            }
            let r = receiver();
            repo.inject_session(&jid, &r.bundle).unwrap();
            receivers.insert(jid, r);
        }
        devices.insert(user.clone(), list);
    }
    World { receivers, devices }
}

fn group_result(id: &str, group: &Value) -> BinaryNode {
    let participants = group["participants"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            let mut node = BinaryNode::new("participant").attr("jid", p["id"].as_str().unwrap());
            if let Some(pn) = p["phoneNumber"].as_str() {
                node = node.attr("phone_number", pn);
            }
            if let Some(admin) = p["admin"].as_str() {
                node = node.attr("type", admin);
            }
            node
        })
        .collect::<Vec<_>>();
    let mut children = participants;
    if let Some(expiration) = group["ephemeralDuration"].as_u64() {
        children.push(BinaryNode::new("ephemeral").attr("expiration", expiration.to_string()));
    }
    BinaryNode::new("iq")
        .attr("id", id)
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
                .with_content(NodeContent::Children(children)),
        ]))
}
fn metadata(group: &Value) -> baileys_rs::groups::Metadata {
    baileys_rs::groups::extract_metadata(&group_result("x", group)).unwrap()
}

/// How the scripted server answers.
#[derive(Clone, Default)]
struct Script {
    /// Group metadata answers in turn; the last one repeats.
    rosters: Vec<Value>,
    /// The `error` of each message's ack in turn (`None`: a plain ack;
    /// past the end: no ack at all when `ack` is off).
    ack_errors: Vec<Option<String>>,
    /// Ack every message (the fixture's run does).
    ack: bool,
    /// Close the connection after this many messages.
    close_after: Option<usize>,
    /// The `data` of every `w:mex` answer.
    mex: Option<Value>,
}
struct Session {
    socket: Socket,
    sent: mpsc::UnboundedReceiver<BinaryNode>,
    push: mpsc::UnboundedSender<BinaryNode>,
    events: Option<tokio::sync::broadcast::Receiver<baileys_rs::socket::Event>>,
    world: World,
    uploader: Uploader,
    lookups: Arc<Mutex<usize>>,
    /// Every IQ the socket sent.
    iqs: Arc<Mutex<Vec<BinaryNode>>>,
    server: tokio::task::JoinHandle<()>,
    _temp: tempfile::TempDir,
}
async fn session(f: &Value, case: &Value, script: Script, emit_own_events: bool) -> Session {
    session_with(f, case, script, emit_own_events, |_| {}, |_| {}).await
}
async fn session_with(
    f: &Value,
    case: &Value,
    script: Script,
    emit_own_events: bool,
    configure: impl FnOnce(&mut Config),
    prepare: impl FnOnce(&SqliteAuthStore),
) -> Session {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let world = world(&store, f, case);
    prepare(&store);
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
        emit_own_events,
        ..Default::default()
    };
    config.generation_hooks = GenerationHooks::new(Fixed);
    config.media_preparation_hooks = media::PreparationHooks::new(Clock);
    config.devices.store = Some(baileys_rs::devices::ExternalStore::new(FixedDevices(
        world.devices.clone(),
    )));
    configure(&mut config);
    let lookups = Arc::new(Mutex::new(0));
    let counter = lookups.clone();
    let iqs = Arc::new(Mutex::new(vec![]));
    let seen = iqs.clone();
    let (sent_tx, sent) = mpsc::unbounded_channel::<BinaryNode>();
    let (push, mut push_rx) = mpsc::unbounded_channel::<BinaryNode>();
    let server = tokio::spawn(async move {
        let mut rosters: VecDeque<Value> = script.rosters.into();
        let mut acks: VecDeque<Option<String>> = script.ack_errors.into();
        let mut messages = 0;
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
            if node.tag == "iq" {
                seen.lock().unwrap().push(node.clone());
            }
            match node.tag.as_str() {
                "message" => {
                    messages += 1;
                    let ack = acks.pop_front();
                    if script.ack || ack.is_some() {
                        let mut reply = BinaryNode::new("ack")
                            .attr("class", "message")
                            .attr("id", &node.attrs["id"])
                            .attr("from", &node.attrs["to"]);
                        if let Some(Some(error)) = ack {
                            reply = reply.attr("error", error);
                        }
                        peer.send(reply).await;
                    }
                    let _ = sent_tx.send(node);
                    if script.close_after == Some(messages) {
                        break;
                    }
                }
                "iq" if node.attrs.get("xmlns").is_some_and(|x| x == "w:g2") => {
                    *counter.lock().unwrap() += 1;
                    let roster = if rosters.len() > 1 {
                        rosters.pop_front().unwrap()
                    } else {
                        rosters.front().cloned().unwrap()
                    };
                    peer.send(group_result(&node.attrs["id"], &roster)).await;
                }
                "iq" if node.attrs.get("xmlns").is_some_and(|x| x == "w:mex")
                    && script.mex.is_some() =>
                {
                    let body = json!({"data": script.mex.clone().unwrap()}).to_string();
                    peer.send(
                        BinaryNode::new("iq")
                            .attr("id", &node.attrs["id"])
                            .attr("type", "result")
                            .with_content(NodeContent::Children(vec![
                                BinaryNode::new("result")
                                    .with_content(NodeContent::Bytes(body.into_bytes())),
                            ])),
                    )
                    .await;
                }
                "iq" => peer.result(&node).await,
                _ => {}
            }
        }
    });
    let (socket, events) = Socket::connect(config, store.clone()).await.unwrap();
    socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
    Session {
        socket,
        sent,
        push,
        events: Some(events),
        world,
        uploader: Uploader {
            answer: case["upload"]
                .as_object()
                .map(|_| case["upload"].clone())
                .unwrap_or_else(|| f["upload"].clone()),
            seen: Default::default(),
        },
        lookups,
        iqs,
        server,
        _temp: temp,
    }
}
impl Session {
    async fn next(&mut self, wait: Duration) -> Option<BinaryNode> {
        timeout(wait, self.sent.recv()).await.ok().flatten()
    }
    async fn close(self) -> World {
        drop(self.sent);
        let _ = self.socket.close().await;
        let _ = self.server.await;
        self.world
    }
}

/// The fixture's messages (upstream-shaped JSON, Buffers as
/// `{type: "Buffer", data}`), as the connector reads them.
fn messages(v: &Value) -> Vec<StoredMessage> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|m| StoredMessage::from_value(&revive(m)).unwrap())
        .collect()
}
/// Node's `{type: "Buffer", data: base64}` as the base64 string protobufjs JSON has.
fn revive(v: &Value) -> Value {
    match v {
        Value::Object(map) if map.get("type") == Some(&json!("Buffer")) => map["data"].clone(),
        Value::Object(map) => {
            Value::Object(map.iter().map(|(k, v)| (k.clone(), revive(v))).collect())
        }
        Value::Array(items) => items.iter().map(revive).collect(),
        other => other.clone(),
    }
}
fn options(case: &Value, s: &Session) -> SendGroupHistoryOptions {
    let mut options = SendGroupHistoryOptions::from_json(&revive(&case["options"])).unwrap();
    options.uploader = Some(media::UploadFunction::new(s.uploader.clone()));
    if !case["cached"].is_null() {
        options.cached_group_metadata = Some(metadata(&case["cached"]));
    }
    options
}

fn pairwise_plaintext(world: &World, jid: &str, enc: &BinaryNode) -> Vec<u8> {
    // Our own devices by number are encrypted to on their LID sessions,
    // which the receivers by LID hold.
    let session = match jid.strip_prefix("123456789") {
        Some(rest) => format!("987654{}", rest.replace("@s.whatsapp.net", "@lid")),
        None => jid.to_owned(),
    };
    let r = world
        .receivers
        .get(&session)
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
        .decrypt(ME, kind, bytes)
        .unwrap_or_else(|e| panic!("{jid}: {e}"));
    messages::unpad(&bytes).unwrap().to_vec()
}
/// Upstream's record: sender keys blanked, and a bundle's file hashes
/// replaced by upstream's after checking them against our own upload.
fn blank(plain: &[u8], hashes: &Hashes) -> (String, Option<Vec<u8>>) {
    let mut m = proto::Message::decode(plain).unwrap();
    let key = m.sender_key_distribution_message.as_mut().map(|d| {
        d.axolotl_sender_key_distribution_message
            .replace(vec![])
            .unwrap_or_default()
    });
    hashes.swap(&mut m);
    (to_hex(&m.encode_to_vec()), key)
}
/// Our upload's hashes and upstream's.
#[derive(Default)]
struct Hashes {
    ours: Option<(Vec<u8>, Vec<u8>)>,
    upstream: Option<(Vec<u8>, Vec<u8>)>,
}
impl Hashes {
    fn swap(&self, m: &mut proto::Message) {
        let bundle = m.message_history_bundle.as_deref_mut().or_else(|| {
            m.device_sent_message
                .as_deref_mut()
                .and_then(|d| d.message.as_deref_mut())
                .and_then(|m| m.message_history_bundle.as_deref_mut())
        });
        if let Some(bundle) = bundle {
            let (sha, enc) = self.ours.clone().expect("a bundle without an upload");
            assert_eq!(
                bundle.file_sha256.as_deref(),
                Some(sha.as_slice()),
                "fileSha256"
            );
            assert_eq!(
                bundle.file_enc_sha256.as_deref(),
                Some(enc.as_slice()),
                "fileEncSha256"
            );
            let (sha, enc) = self.upstream.clone().unwrap();
            bundle.file_sha256 = Some(sha);
            bundle.file_enc_sha256 = Some(enc);
        }
    }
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
/// The stanza as upstream's record has it, its ID left out (random here).
fn record(world: &World, node: &BinaryNode, hashes: &Hashes) -> Value {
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
            let (plain, key) = blank(&pairwise_plaintext(world, &jid, enc), hashes);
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
        .filter(|c| c.tag != "device-identity")
        .map(|c| match c.tag.as_str() {
            "enc" if c.attrs["type"] == "skmsg" => {
                let plaintext = match &c.content {
                    Some(NodeContent::Bytes(bytes)) => {
                        let groups = group::Repository::new(SqliteAuthStore::in_memory().unwrap());
                        let name = signal::SenderKeyName::new(&node.attrs["to"], ME_LID).unwrap();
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
                let jid = node
                    .attrs
                    .get("participant")
                    .unwrap_or(&node.attrs["to"])
                    .clone();
                let plain = blank(&pairwise_plaintext(world, &jid, c), hashes).0;
                json!({"tag": "enc", "attrs": without(&json!(c.attrs), &["type"]), "plaintext": plain})
            }
            "participants" => json!({"tag": "participants", "to": participants}),
            _ => shape(c),
        })
        .collect();
    json!({"tag": node.tag, "attrs": without(&json!(node.attrs), &["id"]), "content": content})
}
fn upstream(stanza: &Value) -> Value {
    let mut stanza = stanza.clone();
    stanza["attrs"] = without(&stanza["attrs"], &["id"]);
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

/// The plaintext of an upload, decrypted with the fixed media key and inflated.
fn opened(body: &[u8]) -> Vec<u8> {
    let keys = media::Keys::derive(&[7; 32], media::MediaType::GroupHistory).unwrap();
    let plain = media::decrypt_verified(body, &keys).unwrap();
    gh::decompress(&plain, gh::MAX_INFLATED_BYTES).unwrap()
}
/// Upstream's hashes: from the bundle it returned, or the bundle it sent.
fn upstream_hashes(case: &Value) -> Option<(Vec<u8>, Vec<u8>)> {
    let bundle = case["result"]["bundle"].as_str().or_else(|| {
        case["stanzas"][0]["content"]
            .as_array()?
            .iter()
            .find(|c| c["tag"] == "participants")?["to"]
            .as_array()?
            .iter()
            .find_map(|to| to["plaintext"].as_str())
    })?;
    let mut m = proto::Message::decode(hex(bundle).as_slice()).unwrap();
    let b = match m.message_history_bundle.take() {
        Some(b) => b,
        None => m.device_sent_message?.message?.message_history_bundle?,
    };
    Some((b.file_sha256.unwrap(), b.file_enc_sha256.unwrap()))
}

/// Run one fixture case: the result, the stanzas, the uploads, the world
/// and the number of group lookups.
async fn run(
    f: &Value,
    case: &Value,
) -> (
    Result<SendGroupHistoryResult, baileys_rs::socket::Error>,
    Vec<BinaryNode>,
    Vec<(media::MediaType, String, Vec<u8>)>,
    World,
    usize,
) {
    let rosters = match case["rosters"].as_array() {
        Some(r) => r.clone(),
        None => vec![f["world"]["roster"].clone()],
    };
    let script = Script {
        rosters,
        ack_errors: case["ackErrors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e.as_str().map(str::to_owned))
            .collect(),
        ack: true,
        ..Default::default()
    };
    let mut s = session(f, case, script, false).await;
    let receivers: Vec<String> = case["receivers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.as_str().unwrap().to_owned())
        .collect();
    let options = options(case, &s);
    let socket = s.socket.clone();
    let jid = case["jid"].as_str().unwrap().to_owned();
    let history = messages(&case["messages"]);
    let result = Box::pin(async move {
        socket
            .send_group_history(&jid, &receivers, &history, options)
            .await
    })
    .await;
    let expected = case["stanzas"].as_array().unwrap().len();
    let mut sent = vec![];
    while sent.len() < expected {
        match s.next(Duration::from_secs(3)).await {
            Some(node) => sent.push(node),
            None => break,
        }
    }
    if let Some(node) = s.next(Duration::from_millis(100)).await {
        sent.push(node);
    }
    let uploads = s.uploader.seen.lock().unwrap().clone();
    let lookups = *s.lookups.lock().unwrap();
    let world = s.close().await;
    (result, sent, uploads, world, lookups)
}

/// Upstream's error texts where this port words them otherwise.
fn same_error(ours: &str, upstream: &str) -> bool {
    ours == upstream
        // relay::Error's wording for an ack with an error.
        || (upstream == "Server rejected the message" && ours.contains("rejected"))
        // relay::Error's wording when no device could be encrypted for.
        || (upstream == "All encryptions failed" && ours.to_lowercase().contains("encrypt"))
}

async fn check(names: &[&str]) {
    let f = fixture();
    let cases: Vec<_> = f["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| names.iter().any(|n| c["name"] == json!(n)))
        .collect();
    assert_eq!(cases.len(), names.len(), "unknown case in {names:?}");
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let (result, sent, uploads, world, lookups) = run(&f, case).await;
        let expected = &case["result"];
        assert_eq!(
            lookups as u64,
            case["lookups"].as_u64().unwrap(),
            "{name}: group lookups"
        );
        // Our upload's hashes, and what it holds.
        let want_uploads = case["uploads"].as_array().unwrap();
        assert_eq!(uploads.len(), want_uploads.len(), "{name}: uploads");
        let mut hashes = Hashes {
            upstream: upstream_hashes(case),
            ..Default::default()
        };
        for ((kind, hash, body), want) in uploads.iter().zip(want_uploads) {
            assert_eq!(*kind, media::MediaType::GroupHistory);
            let url = media::upload_url("upload.example.test", *kind, hash, "test-auth");
            let path = url.trim_start_matches("https://upload.example.test");
            assert_eq!(
                &path[..path.rfind('/').unwrap() + 1],
                want["path"].as_str().unwrap(),
                "{name}: upload path"
            );
            let plain = opened(body);
            assert_eq!(
                to_hex(&plain),
                want["plaintext"].as_str().unwrap(),
                "{name}: bundle"
            );
            let keys = media::Keys::derive(&[7; 32], media::MediaType::GroupHistory).unwrap();
            let compressed = media::decrypt_verified(body, &keys).unwrap();
            hashes.ours = Some((
                crypto::sha256(&compressed).to_vec(),
                crypto::sha256(body).to_vec(),
            ));
        }
        match &result {
            Ok(out) => {
                assert!(
                    expected["ok"].as_bool().unwrap(),
                    "{name}: sent, upstream failed: {expected}"
                );
                let bundle = out.bundle.message.as_ref().unwrap();
                assert_eq!(
                    blank(&bundle.encode_to_vec(), &hashes).0,
                    expected["bundle"].as_str().unwrap(),
                    "{name}: bundle"
                );
                assert_eq!(
                    out.bundle.status.map(|s| s as u64),
                    expected["bundleStatus"].as_u64(),
                    "{name}"
                );
                assert_eq!(
                    out.bundle.message_timestamp,
                    expected["bundleTimestamp"].as_u64(),
                    "{name}"
                );
                assert_eq!(
                    out.notice
                        .as_ref()
                        .map(|n| to_hex(&n.message.as_ref().unwrap().encode_to_vec())),
                    expected["notice"].as_str().map(str::to_owned),
                    "{name}: notice"
                );
                assert_eq!(
                    out.notice_error.as_ref().map(|e| e.to_string()),
                    expected["noticeError"].as_str().map(str::to_owned),
                    "{name}"
                );
                let keys: Vec<String> = out
                    .shared_message_keys
                    .iter()
                    .map(|k| to_hex(&k.encode_to_vec()))
                    .collect();
                assert_eq!(json!(keys), expected["sharedMessageKeys"], "{name}");
                // The stanzas carry the IDs of the bundle and the notice.
                assert_eq!(
                    sent[0].attrs["id"],
                    *out.bundle.key.as_ref().unwrap().id.as_ref().unwrap()
                );
                if let Some(notice) = &out.notice {
                    assert_eq!(
                        sent[1].attrs["id"],
                        *notice.key.as_ref().unwrap().id.as_ref().unwrap()
                    );
                }
            }
            Err(error) => {
                assert!(!expected["ok"].as_bool().unwrap(), "{name}: {error}");
                assert!(
                    same_error(&error.to_string(), expected["error"].as_str().unwrap()),
                    "{name}: {error}"
                );
                assert_eq!(
                    error.status_code().map(u64::from),
                    expected["status"].as_u64(),
                    "{name}"
                );
                let receivers = match error {
                    baileys_rs::socket::Error::GroupHistory(
                        gh::Error::Departed(r) | gh::Error::Undelivered(r),
                    ) => json!(r),
                    _ => Value::Null,
                };
                assert_eq!(receivers, expected["receivers"], "{name}: receivers");
            }
        }
        let want = case["stanzas"].as_array().unwrap();
        assert_eq!(sent.len(), want.len(), "{name}: {sent:?}");
        for (got, want) in sent.iter().zip(want) {
            assert_eq!(record(&world, got, &hashes), upstream(want), "{name}");
        }
    }
}

#[tokio::test]
async fn the_bundle_goes_to_the_receivers_then_the_notice_to_the_group() {
    check(&[
        "upstream_bundle_then_notice",
        "receiver_by_lid",
        "two_receivers_deduplicated",
        "limit_one",
        "ephemeral_group",
        "media_and_view_once",
    ])
    .await;
}
#[tokio::test]
async fn pins_comments_themes_and_poll_options_go_into_the_bundle() {
    check(&[
        "upstream_pin_comments_theme",
        "upstream_comment_on_pin_window_capped",
        "upstream_expired_comment",
        "upstream_comment_author",
        "upstream_theme_other_chat",
        "poll_add_options",
    ])
    .await;
}
#[tokio::test]
async fn receivers_are_checked_against_the_live_member_list() {
    check(&[
        "upstream_receiver_left",
        "upstream_cached_but_live_roster",
        "upstream_stale_cache_reads_live",
        "upstream_not_a_participant",
        "pn_group",
    ])
    .await;
}
#[tokio::test]
async fn refusals_match_upstream() {
    check(&[
        "upstream_too_many_records",
        "upstream_no_direct_path",
        "empty_direct_path",
        "upstream_time_limit_null",
        "time_limit_negative",
        "time_limit_zero",
        "upstream_nothing_shareable",
        "not_a_group",
        "no_receivers",
    ])
    .await;
}
#[tokio::test]
async fn acks_and_devices_match_upstream() {
    check(&[
        "upstream_bundle_rejected",
        "notice_rejected",
        "upstream_own_devices_unencryptable",
        "upstream_receiver_without_devices",
        "receiver_unencryptable",
        "one_receiver_device_unencryptable",
        "me_as_receiver_own_devices_unencryptable",
        "only_me_as_receiver",
    ])
    .await;
}

// ---- By hand: what the fixture can't show.

fn case(name: &str) -> (Value, Value) {
    let f = fixture();
    let case = f["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == json!(name))
        .unwrap()
        .clone();
    (f, case)
}
fn script(ack: bool) -> Script {
    Script {
        rosters: vec![fixture()["world"]["roster"].clone()],
        ack,
        ..Default::default()
    }
}
async fn send(
    s: &Session,
    case: &Value,
    options: SendGroupHistoryOptions,
) -> Result<SendGroupHistoryResult, baileys_rs::socket::Error> {
    let socket = s.socket.clone();
    let history = messages(&case["messages"]);
    let receivers: Vec<String> = case["receivers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.as_str().unwrap().to_owned())
        .collect();
    Box::pin(async move {
        socket
            .send_group_history(G, &receivers, &history, options)
            .await
    })
    .await
}
/// A retry receipt from `device`, for message `id` of the group.
fn retry_from(world: &World, device: &str, id: &str) -> BinaryNode {
    let receiver = world.receivers.get(device).unwrap();
    let mut creds = receiver.store.load_credentials().unwrap();
    creds.account = Some(Default::default());
    let incoming = BinaryNode::new("message")
        .attr("id", id)
        .attr("from", G)
        .attr("participant", device)
        .attr("t", NOW.to_string());
    let mut receipt =
        baileys_rs::retry::request::receipt(&incoming, id, 1, &creds, None, None).unwrap();
    receipt.attrs.shift_remove("to");
    receipt.attrs.insert("from".into(), G.into());
    receipt.attrs.insert("participant".into(), device.into());
    receipt
}

/// Upstream 7.3.1: a retry for a bundle is answered only for one of its
/// receivers (or us), only pairwise and without the group's sender key; a
/// member that was not a receiver gets nothing (the resend check's bundle
/// branch, before any session work). The resend goes as media, as the
/// bundle did.
#[tokio::test]
async fn a_bundle_is_resent_pairwise_to_its_receivers_only() {
    timeout(Duration::from_secs(20), async {
        let (f, case) = case("receiver_by_lid");
        let mut s = session(&f, &case, script(true), false).await;
        let mut options = options(&case, &s);
        options.send_notice = false;
        let out = send(&s, &case, options).await.unwrap();
        let bundle_id = out.bundle.key.as_ref().unwrap().id.clone().unwrap();
        let first = s.next(Duration::from_secs(3)).await.unwrap();
        assert_eq!(first.attrs["type"], "media");
        // A member that did not get the history asks: nothing is resent.
        s.push
            .send(retry_from(&s.world, "93333@lid", &bundle_id))
            .unwrap();
        assert!(s.next(Duration::from_millis(500)).await.is_none());
        // A receiver's device asks: a pairwise resend to that device only.
        s.push
            .send(retry_from(&s.world, "92222:2@lid", &bundle_id))
            .unwrap();
        let resent = s.next(Duration::from_secs(3)).await.expect("a resend");
        assert_eq!(resent.attrs["id"], bundle_id);
        assert_eq!(resent.attrs["to"], G);
        assert_eq!(resent.attrs["participant"], "92222:2@lid");
        assert_eq!(resent.attrs["type"], "media");
        let encs: Vec<_> = match &resent.content {
            Some(NodeContent::Children(c)) => c.iter().filter(|c| c.tag == "enc").collect(),
            _ => vec![],
        };
        assert_eq!(encs.len(), 1, "{resent:?}");
        assert_eq!(encs[0].attrs["mediatype"], "group_history");
        assert!(resent.child("participants").is_none());
        let plain = pairwise_plaintext(&s.world, "92222:2@lid", encs[0]);
        let m = proto::Message::decode(plain.as_slice()).unwrap();
        assert!(m.sender_key_distribution_message.is_none());
        assert_eq!(
            m.message_history_bundle.unwrap().direct_path.as_deref(),
            Some("/group-history-path")
        );
        // Our own other device may ask too.
        s.push
            .send(retry_from(&s.world, "987654@lid", &bundle_id))
            .unwrap();
        let resent = s
            .next(Duration::from_secs(3))
            .await
            .expect("a resend to our phone");
        assert_eq!(resent.attrs["participant"], "987654@lid");
        s.close().await;
    })
    .await
    .unwrap();
}

/// The bundle is delivered even when the notice can't go out: the failure
/// is `notice_error`, not an error (upstream's `noticeError`).
#[tokio::test]
async fn a_failed_notice_keeps_the_delivered_bundle() {
    timeout(Duration::from_secs(20), async {
        let (f, case) = case("receiver_by_lid");
        let s = session(
            &f,
            &case,
            Script {
                close_after: Some(1),
                ..script(true)
            },
            false,
        )
        .await;
        let options = options(&case, &s);
        let out = send(&s, &case, options).await.unwrap();
        assert_eq!(out.bundle.status, Some(2));
        assert!(out.notice.is_none());
        assert!(out.notice_error.is_some());
        assert_eq!(out.shared_message_keys.len(), 2);
        let json = out.to_json();
        assert!(json.get("notice").is_none());
        assert!(json["noticeError"]["message"].is_string());
        s.close().await;
    })
    .await
    .unwrap();
}

/// Without the notice nothing waits for the bundle's ack, and the bundle
/// stays PENDING (upstream: `awaitServerAck: sendNotice`).
#[tokio::test]
async fn without_the_notice_the_ack_is_not_awaited() {
    timeout(Duration::from_secs(20), async {
        let (f, case) = case("receiver_by_lid");
        let mut s = session(&f, &case, script(false), false).await;
        let mut options = options(&case, &s);
        options.send_notice = false;
        let out = send(&s, &case, options).await.unwrap();
        assert_eq!(out.bundle.status, Some(1));
        assert!(out.notice.is_none() && out.notice_error.is_none());
        assert!(s.next(Duration::from_secs(3)).await.is_some());
        assert!(s.next(Duration::from_millis(200)).await.is_none());
        s.close().await;
    })
    .await
    .unwrap();
}

/// With own events the bundle and the notice are upserted as our messages,
/// as upstream's `emitOwnMessage` does.
#[tokio::test]
async fn own_events_carry_the_bundle_and_the_notice() {
    timeout(Duration::from_secs(20), async {
        let (f, case) = case("receiver_by_lid");
        let mut s = session(&f, &case, script(true), true).await;
        let mut events = s.events.take().unwrap();
        let options = options(&case, &s);
        let out = send(&s, &case, options).await.unwrap();
        let notice_id = out
            .notice
            .as_ref()
            .unwrap()
            .key
            .as_ref()
            .unwrap()
            .id
            .clone();
        let bundle_id = out.bundle.key.as_ref().unwrap().id.clone();
        let mut seen = vec![];
        while seen.len() < 2 {
            match timeout(Duration::from_secs(3), events.recv()).await {
                Ok(Ok(baileys_rs::socket::Event::MessagesUpserted(upsert))) => {
                    for m in upsert.messages {
                        seen.push(m.key.unwrap().id);
                    }
                }
                Ok(Ok(_)) => {}
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(seen, [bundle_id, notice_id]);
        s.close().await;
    })
    .await
    .unwrap();
}

/// Decision 1: a bundle relayed by hand goes as before, with the group's
/// sender key and as text; only `send_group_history` sends it pairwise.
#[tokio::test]
async fn a_bundle_relayed_by_hand_is_sent_as_before() {
    timeout(Duration::from_secs(20), async {
        let (f, case) = case("receiver_by_lid");
        let mut s = session(&f, &case, script(true), false).await;
        let bundle =
            proto::Message::decode(hex(case["result"]["bundle"].as_str().unwrap()).as_slice())
                .unwrap();
        s.socket
            .relay_message(G, bundle, Default::default())
            .await
            .unwrap();
        let node = s.next(Duration::from_secs(3)).await.unwrap();
        // Since upstream master #3313 (dbc03174) the type follows `<enc
        // mediatype="group_history">`, as the bundle's own send has it.
        assert_eq!(node.attrs["type"], "media");
        let skmsg = match &node.content {
            Some(NodeContent::Children(c)) => c
                .iter()
                .find(|c| c.tag == "enc" && c.attrs["type"] == "skmsg")
                .cloned()
                .unwrap(),
            _ => panic!(),
        };
        assert!(matches!(&skmsg.content, Some(NodeContent::Bytes(b)) if !b.is_empty()));
        // Every member got the sender key.
        let to: Vec<_> = node
            .child("participants")
            .unwrap()
            .all_children()
            .iter()
            .map(|t| t.attrs["jid"].clone())
            .collect();
        assert!(to.contains(&"93333@lid".to_owned()), "{to:?}");
        s.close().await;
    })
    .await
    .unwrap();
}

#[test]
fn options_and_results_read_and_write_upstreams_json() {
    let options = SendGroupHistoryOptions::from_json(&json!({})).unwrap();
    assert!(options.send_notice);
    assert_eq!(options.limit, None);
    assert_eq!(options.time_limit_seconds, None);
    assert!(
        SendGroupHistoryOptions::from_json(&Value::Null)
            .unwrap()
            .send_notice
    );
    // Only `false` turns the notice off, as upstream's `!== false`.
    for (value, notice) in [
        (json!(false), false),
        (json!(0), true),
        (json!(null), true),
        (json!(true), true),
    ] {
        assert_eq!(
            SendGroupHistoryOptions::from_json(&json!({"sendNotice": value}))
                .unwrap()
                .send_notice,
            notice
        );
    }
    // `limit` as JavaScript's slice reads it.
    for (value, limit) in [
        (json!(10), 10),
        (json!(2.7), 2),
        (json!(0.5), 0),
        (json!(-3), 0),
        (json!(null), 0),
        (json!(1000), 1000),
    ] {
        assert_eq!(
            SendGroupHistoryOptions::from_json(&json!({"limit": value}))
                .unwrap()
                .limit,
            Some(limit),
            "{value}"
        );
    }
    assert!(SendGroupHistoryOptions::from_json(&json!({"limit": "5"})).is_err());
    assert!(
        SendGroupHistoryOptions::from_json(&json!({"timeLimitSeconds": null}))
            .unwrap()
            .time_limit_seconds
            .unwrap()
            .is_nan()
    );
    assert_eq!(
        SendGroupHistoryOptions::from_json(&json!({"timeLimitSeconds": 3600}))
            .unwrap()
            .time_limit_seconds,
        Some(3600.0)
    );
    assert_eq!(
        SendGroupHistoryOptions::from_json(&json!({"mediaUploadTimeoutMs": 1500}))
            .unwrap()
            .media_upload_timeout,
        Some(Duration::from_millis(1500))
    );
    assert!(SendGroupHistoryOptions::from_json(&json!({"mediaUploadTimeoutMs": -1})).is_err());
    let options = SendGroupHistoryOptions::from_json(&json!({
        "pinnedMessages": [{"key": {"remoteJid": G, "id": "P"}}],
        "commentMessages": [{"key": {"remoteJid": G, "id": "C"}}, {"key": {"remoteJid": G, "id": "D"}}],
        "themeMessage": {"key": {"remoteJid": G, "id": "T"}},
        "pollAddOptionMessages": [{"key": {"remoteJid": G, "id": "O"}, "pollAddOption": {"addOption": {"optionName": "x"}}}],
    }))
    .unwrap();
    assert_eq!(options.pinned_messages.len(), 1);
    assert_eq!(options.comment_messages.len(), 2);
    assert!(options.theme_message.is_some());
    assert!(
        options.poll_add_option_messages[0]
            .info
            .message
            .as_ref()
            .unwrap()
            .poll_add_option_message
            .is_some()
    );
    assert!(SendGroupHistoryOptions::from_json(&json!({"pinnedMessages": {}})).is_err());
    assert!(SendGroupHistoryOptions::from_json(&json!([])).is_err());
}

/// Upstream's groups-share-history.test.ts on the socket: `groupCreate`'s
/// option (the answer read back as metadata) and the MEX mutation with its
/// state check.
#[tokio::test]
async fn the_share_mode_writes_go_out_as_upstream_sends_them() {
    use baileys_rs::groups::{CreateOptions, MemberShareHistoryMode};
    timeout(Duration::from_secs(20), async {
        let (f, case) = case("receiver_by_lid");
        let s = session(
            &f,
            &case,
            Script {
                mex: Some(json!({"xwa2_group_update_property": {"id": G, "state": "ACTIVE"}})),
                ..script(true)
            },
            false,
        )
        .await;
        let created = s
            .socket
            .group_create_with(
                "G",
                &["2@s.whatsapp.net".to_owned()],
                CreateOptions {
                    member_share_group_history_mode: Some(MemberShareHistoryMode::AllMemberShare),
                },
            )
            .await
            .unwrap();
        assert_eq!(created.id, G);
        s.socket
            .group_member_share_history_mode(G, MemberShareHistoryMode::AllMemberShare)
            .await
            .unwrap();
        s.socket.group_create("G", &["2@s.whatsapp.net".to_owned()]).await.unwrap();
        let iqs = s.iqs.lock().unwrap().clone();
        let create = iqs
            .iter()
            .find(|iq| iq.child("create").is_some())
            .unwrap()
            .child("create")
            .unwrap();
        // A string content comes back from the wire as bytes.
        assert_eq!(
            create.child("member_share_group_history_mode").unwrap().content,
            Some(NodeContent::Bytes(b"all_member_share".to_vec()))
        );
        let plain = iqs.iter().filter(|iq| iq.child("create").is_some()).nth(1).unwrap();
        assert!(plain.child("create").unwrap().child("member_share_group_history_mode").is_none());
        let mex = iqs
            .iter()
            .find(|iq| iq.attrs.get("xmlns").is_some_and(|x| x == "w:mex"))
            .unwrap();
        assert_eq!(mex.attrs["type"], "get");
        assert_eq!(mex.attrs["to"], "@s.whatsapp.net");
        let query = mex.child("query").unwrap();
        assert_eq!(query.attrs["query_id"], "9418211574894172");
        let Some(NodeContent::Bytes(body)) = &query.content else { panic!() };
        assert_eq!(
            serde_json::from_slice::<Value>(body).unwrap(),
            json!({"variables": {"group_id": G, "update": {"member_share_group_history_mode": "ALL_MEMBER_SHARE"}}})
        );
        s.close().await;
        // A group that is not ACTIVE is a 405.
        let s = session(
            &f,
            &case,
            Script {
                mex: Some(json!({"xwa2_group_update_property": {"id": G, "state": "SUSPENDED"}})),
                ..script(true)
            },
            false,
        )
        .await;
        let error = s
            .socket
            .group_member_share_history_mode(G, MemberShareHistoryMode::AdminShare)
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), Some(405));
        assert!(error.to_string().contains("SUSPENDED"), "{error}");
        s.close().await;
    })
    .await
    .unwrap();
}

/// The resend check's bundle branch decides for any bundle, also one that
/// went to every member (relayed by hand): only its receivers get it again.
#[tokio::test]
async fn only_a_bundles_receivers_get_it_again() {
    timeout(Duration::from_secs(20), async {
        let (f, case) = case("receiver_by_lid");
        let mut s = session(&f, &case, script(true), false).await;
        let bundle =
            proto::Message::decode(hex(case["result"]["bundle"].as_str().unwrap()).as_slice())
                .unwrap();
        let id = s
            .socket
            .relay_message(G, bundle, Default::default())
            .await
            .unwrap();
        assert!(s.next(Duration::from_secs(3)).await.is_some());
        // A member that got the stanza but is not a receiver gets nothing.
        s.push.send(retry_from(&s.world, "93333@lid", &id)).unwrap();
        assert!(s.next(Duration::from_millis(500)).await.is_none());
        // A receiver, by its other device, does.
        s.push
            .send(retry_from(&s.world, "92222:2@lid", &id))
            .unwrap();
        let resent = s.next(Duration::from_secs(3)).await.expect("a resend");
        assert_eq!(resent.attrs["participant"], "92222:2@lid");
        // Relayed by hand, its resend is `media` too (#3313).
        assert_eq!(resent.attrs["type"], "media");
        s.close().await;
    })
    .await
    .unwrap();
}

/// A clock that moves on by a day each time it is read.
struct Moving(std::sync::atomic::AtomicI64);
impl ContentHooks for Moving {
    fn now_ms(&self) -> Result<i64, generation::Error> {
        Ok(self
            .0
            .fetch_add(86_400_000, std::sync::atomic::Ordering::SeqCst))
    }
    fn message_secret(&self) -> Result<Vec<u8>, generation::Error> {
        Ok(vec![7; 32])
    }
}
/// Upstream's 409: a message whose timer ran out while the bundle was
/// built (between the selection and the upload) is not uploaded.
#[tokio::test]
async fn a_message_that_expires_before_the_upload_stops_it() {
    timeout(Duration::from_secs(20), async {
        let (f, case) = case("receiver_by_lid");
        let mut s = session(&f, &case, script(true), false).await;
        let mut history = messages(&case["messages"]);
        // Alive at selection time, gone a day later.
        history[0].info.ephemeral_duration = Some(700);
        let mut options = options(&case, &s);
        options.hooks = Some(GenerationHooks::new(Moving(NOW_MS.into())));
        let socket = s.socket.clone();
        let error = Box::pin(async move {
            socket
                .send_group_history(G, &["92222@lid".into()], &history, options)
                .await
        })
        .await
        .unwrap_err();
        assert_eq!(error.status_code(), Some(409));
        assert_eq!(
            error.to_string(),
            "a bundled message expired while the bundle was built"
        );
        assert!(s.uploader.seen.lock().unwrap().is_empty());
        assert!(s.next(Duration::from_millis(200)).await.is_none());
        s.close().await;
    })
    .await
    .unwrap();
}

/// The resend check's bundle branch under the requester's other ID: a
/// receiver named by LID asks from its phone number, found through the
/// local mapping.
#[tokio::test]
async fn a_receiver_asking_by_phone_number_gets_the_bundle_again() {
    timeout(Duration::from_secs(20), async {
        let (f, case) = case("receiver_by_lid");
        let pn_device = "22222:3@s.whatsapp.net";
        let r = receiver();
        let bundle = r.bundle.clone();
        let mut s = session_with(
            &f,
            &case,
            script(true),
            false,
            |_| {},
            |store| {
                let repo = direct::Repository::new(store.clone());
                // With the mapping known, the phone number's device is
                // encrypted to on its LID's session.
                repo.inject_session("92222:3@lid", &bundle).unwrap();
                repo.lid_mapping()
                    .store_mappings(&[signal::mapping::Mapping {
                        pn: "22222@s.whatsapp.net".into(),
                        lid: "92222@lid".into(),
                    }])
                    .unwrap();
            },
        )
        .await;
        s.world.receivers.insert(pn_device.into(), r);
        let mut options = options(&case, &s);
        options.send_notice = false;
        let out = send(&s, &case, options).await.unwrap();
        let id = out.bundle.key.as_ref().unwrap().id.clone().unwrap();
        assert!(s.next(Duration::from_secs(3)).await.is_some());
        s.push.send(retry_from(&s.world, pn_device, &id)).unwrap();
        let resent = s.next(Duration::from_secs(3)).await.expect("a resend");
        assert_eq!(resent.attrs["participant"], pn_device);
        assert_eq!(resent.attrs["type"], "media");
        s.close().await;
    })
    .await
    .unwrap();
}

/// Upstream's "accepts per-recipient patches in the declared flat shape":
/// a hook that answers each recipient on its own patches a group direct
/// send (the sender-key path refuses that).
#[tokio::test]
async fn a_per_recipient_patch_hook_patches_the_bundle() {
    timeout(Duration::from_secs(20), async {
        let (f, case) = case("receiver_by_lid");
        let mut s = session_with(
            &f,
            &case,
            script(true),
            false,
            |config| {
                config.patch_message_before_sending =
                    baileys_rs::relay::MessagePatch::new(|message, recipients| {
                        Ok(match recipients {
                            Some(recipients) => baileys_rs::relay::Patch::PerRecipient(
                                recipients
                                    .iter()
                                    .map(|jid| baileys_rs::relay::PatchedMessage {
                                        recipient_jid: Some(jid.clone()),
                                        message: message.clone(),
                                    })
                                    .collect(),
                            ),
                            None => baileys_rs::relay::Patch::Shared(Box::new(message.clone())),
                        })
                    });
            },
            |_| {},
        )
        .await;
        let mut options = options(&case, &s);
        options.send_notice = false;
        let out = send(&s, &case, options).await.unwrap();
        // Without the notice the ack is not awaited: the bundle stays PENDING.
        assert_eq!(out.bundle.status, Some(1));
        let node = s.next(Duration::from_secs(3)).await.unwrap();
        let to = node
            .child("participants")
            .unwrap()
            .all_children()
            .iter()
            .find(|t| t.attrs["jid"] == "92222@lid")
            .cloned()
            .unwrap();
        let plain = pairwise_plaintext(&s.world, "92222@lid", to.child("enc").unwrap());
        let m = proto::Message::decode(plain.as_slice()).unwrap();
        assert_eq!(
            m.message_history_bundle.unwrap().direct_path.as_deref(),
            Some("/group-history-path")
        );
        s.close().await;
    })
    .await
    .unwrap();
}
