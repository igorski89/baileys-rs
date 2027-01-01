//! Sending add-ons and statuses on the socket (roadmap track 8), replaying
//! upstream 7.3.1's `sendMessage` runs of `tests/fixtures/send_addons.json`
//! (`scripts/generate-send-addon-fixtures.mjs`): the same content and
//! options, the same device lists, group, LID mappings and message secrets.
//! Upstream "encrypted" with a stub that returns the plaintext; here every
//! device has a real session, and each `<enc>` is decrypted by its device
//! and compared with upstream's plaintext. Stanza attributes, `<meta>` and
//! are compared as they are; `<enc>` types other than `skmsg`, device
//! identities and sender keys are random here and left out, and so are the
//! IDs of mention notices (random upstream too) and reporting tokens (both
//! read them from the padded message, whose random padding decides whether
//! a token comes out and what it is).
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    messages::{
        self,
        generation::{self, ContentHooks, GenerationHooks, content_from_json},
        secrets,
    },
    proto,
    signal::{self, direct, group},
    socket::{Config, SendOptions, Socket},
};
use prost::Message as _;
use serde_json::{Value, json};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::collections::{BTreeMap, HashMap};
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
    serde_json::from_str(include_str!("fixtures/send_addons.json")).unwrap()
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
    /// Our own messages the socket upserted (`Opts::own_events`).
    own: Vec<proto::WebMessageInfo>,
}
fn world(store: &SqliteAuthStore, fixture: &Value, case: &Value) -> World {
    let w = &fixture["sends"]["world"];
    let me = store
        .load_credentials()
        .unwrap()
        .me_id()
        .unwrap()
        .to_owned();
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
    // The secret of the parent a case's add-on answers, stored under the key
    // the socket looks it up with, as upstream's stub keys it (chat and ID).
    let content = &case["content"];
    let jid = case["jid"].as_str().unwrap();
    for (field, own_chat) in [
        ("pollVote", false),
        ("eventResponse", false),
        ("addPollOption", true),
    ] {
        let Some(key) = content[field]["key"].as_object() else {
            continue;
        };
        let remote = if own_chat {
            jid
        } else {
            key.get("remoteJid").and_then(Value::as_str).unwrap_or("")
        };
        let id = key.get("id").and_then(Value::as_str).unwrap_or("");
        // Under the chat the key names, or the one the world has it under
        // (the chat's other ID).
        let Some((stored, secret)) = w["secrets"]
            .as_object()
            .unwrap()
            .iter()
            .find(|(k, _)| **k == format!("{remote}|{id}"))
            .or_else(|| {
                w["secrets"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .find(|(k, _)| k.ends_with(&format!("|{id}")) && !k.ends_with("@g.us"))
            })
            .map(|(k, v)| (k.split_once('|').unwrap().0.to_owned(), v.as_str().unwrap()))
        else {
            continue;
        };
        let lookup = proto::MessageKey {
            remote_jid: Some(stored),
            from_me: key.get("fromMe").and_then(Value::as_bool),
            id: Some(id.into()),
            participant: key
                .get("participant")
                .and_then(Value::as_str)
                .map(str::to_owned),
        };
        let parent = proto::Message {
            message_context_info: Some(proto::MessageContextInfo {
                message_secret: Some(hex(secret)),
                ..Default::default()
            }),
            ..Default::default()
        };
        secrets::Store::new(store.clone()).remember(
            &lookup,
            Some(&parent),
            Some(1_700_000_000),
            Some(0),
            Some(&me),
        );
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
        own: vec![],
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

/// Run one case; the stanzas the server got, or the error.
/// How a case runs besides the fixture's own data.
#[derive(Default)]
struct Opts<'a> {
    /// That device then asks for the message again; its resend comes last.
    retry_from: Option<&'a str>,
    patch: Option<baileys_rs::relay::MessagePatch>,
    /// `relay_message` with this message instead of `send_message`.
    relay: Option<proto::Message>,
    /// `Config::emit_own_events`, as the connector runs.
    own_events: bool,
}
fn opts(retry_from: Option<&str>) -> Opts<'_> {
    Opts {
        retry_from,
        ..Default::default()
    }
}

/// Run one case; the stanzas the server got, or the error.
async fn run(
    fixture: &Value,
    case: &Value,
    opts: Opts<'_>,
) -> (Result<(), (String, Option<u16>)>, Vec<BinaryNode>, World) {
    let Opts {
        retry_from,
        patch,
        relay,
        own_events,
    } = opts;
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let mut world = world(&store, fixture, case);
    let expected = case["stanzas"].as_array().unwrap().len();
    let id = format!("SEND_{}", case["name"].as_str().unwrap());
    let chat = case["jid"].as_str().unwrap().to_owned();
    let mut retry = retry_from.map(|device| {
        let mut creds = world.receivers[device].store.load_credentials().unwrap();
        creds.account = Some(Default::default());
        let incoming = BinaryNode::new("message")
            .attr("id", &id)
            .attr("from", &chat)
            .attr("participant", device)
            .attr("t", "1700000000");
        let mut receipt =
            baileys_rs::retry::request::receipt(&incoming, &id, 1, &creds, None, None).unwrap();
        receipt.attrs.shift_remove("to");
        receipt.attrs.insert("from".into(), chat.clone());
        receipt.attrs.insert("participant".into(), device.into());
        receipt
    });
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
        emit_own_events: own_events,
        ..Default::default()
    };
    config.generation_hooks = GenerationHooks::new(Fixed);
    if let Some(patch) = patch {
        config.patch_message_before_sending = patch;
    }
    config.devices.store = Some(baileys_rs::devices::ExternalStore::new(FixedDevices(
        world.devices.clone(),
    )));
    let group = world.group.clone();
    let (sent_tx, mut sent_rx) = mpsc::unbounded_channel::<BinaryNode>();
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        peer.send(BinaryNode::new("success").attr("lid", ME_LID))
            .await;
        let mut messages = 0;
        loop {
            let node = tokio::select! {
                node = peer.read() => node,
                _ = sent_tx.closed() => break,
            };
            match node.tag.as_str() {
                "message" => {
                    let _ = sent_tx.send(node);
                    messages += 1;
                    if messages == expected
                        && let Some(receipt) = retry.take()
                    {
                        peer.send(receipt).await;
                    }
                }
                "iq" if node.attrs.get("xmlns").is_some_and(|x| x == "w:g2") => {
                    peer.send(group_result(&node, &group)).await;
                }
                "iq" => peer.result(&node).await,
                _ => {}
            }
        }
    });
    let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
    socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
    let jid = case["jid"].as_str().unwrap();
    let mut options = case["options"].clone();
    let options_json = options.clone();
    options["messageId"] = json!(format!("SEND_{}", case["name"].as_str().unwrap()));
    let result = async {
        let (content, modifiers) = content_from_json(&case["content"]).or_else(|e| {
            if case["relay"].is_string() {
                content_from_json(&json!({"text": ""}))
            } else {
                Err(e)
            }
        })?;
        let mut options = SendOptions::from_json(&options)?;
        // Not read from JSON (the connector schedules nothing).
        options.scheduled_timestamp = options_json["scheduledTimestamp"].as_u64();
        Ok::<_, baileys_rs::socket::Error>((content, modifiers, options))
    }
    .await;
    // A case upstream ran through relayMessage, with a prebuilt message.
    let relay = relay.or_else(|| {
        case["relay"]
            .as_str()
            .map(|m| proto::Message::decode(hex(m).as_slice()).unwrap())
    });
    let result = match (result, relay) {
        (_, Some(message)) => socket
            .relay_message(
                jid,
                message,
                baileys_rs::socket::RelayOptions {
                    message_id: Some(format!("SEND_{}", case["name"].as_str().unwrap())),
                    status_jid_list: options_json["statusJidList"]
                        .as_array()
                        .map(|list| {
                            list.iter()
                                .map(|v| v.as_str().unwrap().to_owned())
                                .collect()
                        })
                        .unwrap_or_default(),
                    group_status: options_json["groupStatus"] == true,
                    ..Default::default()
                },
            )
            .await
            .map(|_| ()),
        (Ok((content, modifiers, options)), None) => socket
            .send_message(jid, &content, &modifiers, options)
            .await
            .map(|_| ()),
        (Err(error), None) => Err(error),
    }
    .map_err(|e| (e.to_string(), e.status_code()));
    let expected = expected + usize::from(retry_from.is_some());
    let mut sent = vec![];
    while sent.len() < expected {
        match timeout(Duration::from_secs(3), sent_rx.recv()).await {
            Ok(Some(node)) => sent.push(node),
            _ => break,
        }
    }
    // Nothing more comes.
    if let Ok(Some(node)) = timeout(Duration::from_millis(100), sent_rx.recv()).await {
        sent.push(node);
    }
    if own_events {
        while let Ok(Ok(event)) = timeout(Duration::from_millis(500), events.recv()).await {
            if let baileys_rs::socket::Event::MessagesUpserted(upsert) = event {
                world.own.extend(upsert.messages);
            }
        }
    }
    drop(sent_rx);
    socket.close().await.unwrap();
    let _ = server.await;
    (result, sent, world)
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

/// Upstream master 799ed30304, ported early: a wrapped media group status gets
/// the `<enc mediatype>` of the content inside, which 7.3.1 (and so the
/// fixture) leaves out. The server delivers such a stanza to nobody.
fn early_group_status_mediatype(name: &str, stanza: &mut Value) {
    let media = match name {
        "group_status_relay_image" => "image",
        "group_status_relay_video_option" => "video",
        _ => return,
    };
    for child in stanza["content"].as_array_mut().unwrap() {
        if child["tag"] == "enc" {
            child["attrs"]["mediatype"] = json!(media);
        } else if child["tag"] == "participants" {
            for to in child["to"].as_array_mut().unwrap() {
                to["attrs"]["mediatype"] = json!(media);
            }
        }
    }
}

/// This fixture is from 7.3.1. Since upstream master #3313 (b864dc54,
/// `HIDDEN_SECRET_ENC_TYPES` at b3c2d0c5) a poll option addition is hidden
/// when a recipient can't decrypt it, so its `<enc>` says `decrypt-fail="hide"`;
/// the fixture's generator needs the 7.3 layout, so only that is added here.
fn hidden_poll_add_option(name: &str, stanza: &mut Value) {
    if !name.starts_with("add_option") {
        return;
    }
    // The sender key copies carry it too outside statuses (:2368).
    for child in stanza["content"].as_array_mut().unwrap() {
        if child["tag"] == "enc" {
            child["attrs"]["decrypt-fail"] = json!("hide");
        } else if child["tag"] == "participants" {
            for to in child["to"].as_array_mut().unwrap() {
                to["attrs"]["decrypt-fail"] = json!("hide");
            }
        }
    }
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
        let (result, sent, world) = run(&f, case, opts(None)).await;
        let expected = &case["result"];
        match result {
            Ok(()) => assert!(
                expected["ok"].as_bool().unwrap(),
                "{name}: sent, upstream failed: {expected}"
            ),
            Err((error, status)) => {
                assert!(!expected["ok"].as_bool().unwrap(), "{name}: {error}");
                assert_eq!(error, expected["error"].as_str().unwrap(), "{name}");
                assert_eq!(status.map(u64::from), expected["status"].as_u64(), "{name}");
            }
        }
        let want = case["stanzas"].as_array().unwrap();
        assert_eq!(sent.len(), want.len(), "{name}: {sent:?}");
        for (got, want) in sent.iter().zip(want) {
            // Whether a reporting token comes out is random, but never
            // where upstream's stanza has none.
            let reporting = want["content"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["tag"] == "reporting");
            if !reporting {
                assert!(got.child("reporting").is_none(), "{name}: {got:?}");
            }
            let mut got = record(&world, got);
            let mut want = upstream(want);
            early_group_status_mediatype(name, &mut want);
            hidden_poll_add_option(name, &mut want);
            // Mention notices get new random IDs, here and upstream.
            if !want["attrs"]["id"].as_str().unwrap().starts_with("SEND_") {
                got["attrs"]["id"] = Value::Null;
                want["attrs"]["id"] = Value::Null;
            }
            assert_eq!(got, want, "{name}");
        }
    }
}

#[tokio::test]
async fn votes_are_sent_as_upstream_sends_them() {
    timeout(Duration::from_secs(60), check(&["vote_"]))
        .await
        .unwrap();
}

#[tokio::test]
async fn event_answers_and_reminders_are_sent_as_upstream_sends_them() {
    timeout(Duration::from_secs(60), check(&["event_"]))
        .await
        .unwrap();
}

#[tokio::test]
async fn keeps_are_sent_as_upstream_sends_them() {
    timeout(Duration::from_secs(60), check(&["keep_", "unkeep_"]))
        .await
        .unwrap();
}

#[tokio::test]
async fn poll_options_are_sent_as_upstream_sends_them() {
    timeout(Duration::from_secs(60), check(&["add_option"]))
        .await
        .unwrap();
}

#[tokio::test]
async fn group_statuses_are_sent_as_upstream_sends_them() {
    timeout(Duration::from_secs(60), check(&["group_status_"]))
        .await
        .unwrap();
}

#[tokio::test]
async fn statuses_and_mentions_are_sent_as_upstream_sends_them() {
    timeout(
        Duration::from_secs(60),
        check(&["status_text", "status_mentions", "status_relay"]),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn status_reactions_go_pairwise_with_the_switch() {
    timeout(Duration::from_secs(60), check(&["status_reaction_"]))
        .await
        .unwrap();
}

fn case(name: &str) -> Value {
    fixture()["sends"]["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == name)
        .unwrap()
        .clone()
}
fn meta(node: &BinaryNode) -> Vec<&indexmap::IndexMap<String, String>> {
    node.all_children()
        .iter()
        .filter(|n| n.tag == "meta")
        .map(|n| &n.attrs)
        .collect()
}
fn resend_payload(world: &World, resend: &BinaryNode) -> proto::Message {
    let device = &resend.attrs["participant"];
    let plain = pairwise_plaintext(world, device, resend.child("enc").unwrap());
    proto::Message::decode(plain.as_slice()).unwrap()
}

/// Upstream 7.3.1 (64e06c65): a pairwise status reaction is resent
/// pairwise, without a sender key, still marked as an add-on; to our own
/// device wrapped as a copy.
#[tokio::test]
async fn a_pairwise_status_reaction_is_resent_pairwise() {
    timeout(Duration::from_secs(20), async {
        let f = fixture();
        let sent = case("status_reaction_pn");
        for device in ["801:3@lid", "987654:2@lid"] {
            let (result, nodes, world) = run(&f, &sent, opts(Some(device))).await;
            result.unwrap();
            let resend = nodes.last().unwrap();
            assert_eq!(resend.attrs["to"], "status@broadcast");
            assert_eq!(resend.attrs["participant"], device);
            assert!(resend.child("participants").is_none());
            assert_eq!(resend.children("enc").count(), 1);
            assert!(
                meta(resend)
                    .iter()
                    .any(|m| m.get("content_type").is_some_and(|v| v == "add_on"))
            );
            let payload = resend_payload(&world, resend);
            assert!(
                payload.sender_key_distribution_message.is_none(),
                "{payload:?}"
            );
            let reaction = if device.starts_with("987654") {
                let copy = payload.device_sent_message.unwrap();
                assert_eq!(copy.destination_jid.as_deref(), Some("status@broadcast"));
                copy.message.unwrap().reaction_message.unwrap()
            } else {
                payload.reaction_message.unwrap()
            };
            assert_eq!(reaction.text.as_deref(), Some("🔥"));
        }
    })
    .await
    .unwrap();
}

/// Upstream 7.3.1 (b98d672e): a reaction to a group status is resent marked
/// `is_group_status` again, from the retry manager's record, and an event
/// answer keeps its `event_type` marker.
#[tokio::test]
async fn resends_keep_their_markers() {
    timeout(Duration::from_secs(20), async {
        let f = fixture();
        for (name, attr, value) in [
            ("group_status_reaction", "is_group_status", "true"),
            ("event_group", "event_type", "response"),
            ("add_option", "polltype", "add_option"),
        ] {
            let (result, nodes, world) = run(&f, &case(name), opts(Some("801:3@lid"))).await;
            result.unwrap();
            let resend = nodes.last().unwrap();
            assert_eq!(resend.attrs["participant"], "801:3@lid", "{name}");
            assert!(
                meta(resend)
                    .iter()
                    .any(|m| m.get(attr).is_some_and(|v| v == value)),
                "{name}: {resend:?}"
            );
            assert_eq!(resend.attrs["type"], nodes[0].attrs["type"], "{name}");
            let payload = resend_payload(&world, resend);
            assert!(payload.sender_key_distribution_message.is_some(), "{name}");
        }
    })
    .await
    .unwrap();
}

/// Upstream master (`isRetryResend && getPollCreationMessage`, with
/// `getAddonMetaAttrs`): a retry of a poll is marked `polltype=creation` as
/// its first send was, while the same poll relayed by hand, not as a retry,
/// carries no `polltype`.
#[tokio::test]
async fn a_poll_resend_is_marked_as_a_creation() {
    timeout(Duration::from_secs(20), async {
        let f = fixture();
        let poll = proto::Message {
            poll_creation_message_v3: Some(Box::new(proto::message::PollCreationMessage {
                name: Some("Lunch?".into()),
                options: ["A", "B"]
                    .into_iter()
                    .map(|name| proto::message::poll_creation_message::Option {
                        option_name: Some(name.into()),
                        ..Default::default()
                    })
                    .collect(),
                selectable_options_count: Some(1),
                ..Default::default()
            })),
            ..Default::default()
        };
        let polltype = |node: &BinaryNode| {
            meta(node)
                .iter()
                .find_map(|m| m.get("polltype").cloned())
        };
        let (result, nodes, _) = run(
            &f,
            &case("keep_group"),
            Opts {
                retry_from: Some("801:3@lid"),
                relay: Some(poll.clone()),
                ..Default::default()
            },
        )
        .await;
        result.unwrap();
        let resend = nodes.last().unwrap();
        assert_eq!(resend.attrs["participant"], "801:3@lid", "{resend:?}");
        assert_eq!(polltype(resend).as_deref(), Some("creation"), "{resend:?}");
        assert_eq!(polltype(&nodes[0]), None, "{:?}", nodes[0]);
        let (result, nodes, _) = run(
            &f,
            &case("keep_group"),
            Opts {
                relay: Some(poll),
                ..Default::default()
            },
        )
        .await;
        result.unwrap();
        assert!(nodes.iter().all(|n| polltype(n).is_none()), "{nodes:?}");
    })
    .await
    .unwrap();
}

/// Upstream 7.3.1 (#3032): a wrapped post is marked as a group status by its
/// wrapper alone, as a resend of the stored post or a hand-built one is.
#[tokio::test]
async fn a_wrapped_post_relayed_by_hand_is_marked() {
    timeout(Duration::from_secs(20), async {
        let f = fixture();
        // A group case without `groupStatus` in its options.
        let post = case("keep_group");
        let message = proto::Message {
            group_status_message_v2: Some(Box::new(proto::message::FutureProofMessage {
                message: Some(Box::new(proto::Message {
                    conversation: Some("by hand".into()),
                    ..Default::default()
                })),
            })),
            ..Default::default()
        };
        let (result, nodes, _) = run(
            &f,
            &post,
            Opts {
                relay: Some(message),
                ..Default::default()
            },
        )
        .await;
        result.unwrap();
        assert!(
            meta(&nodes[0])
                .iter()
                .any(|m| m.get("is_group_status").is_some_and(|v| v == "true")),
            "{:?}",
            nodes[0]
        );
        // A plain group message is not.
        let (result, nodes, _) = run(
            &f,
            &post,
            Opts {
                relay: Some(proto::Message {
                    conversation: Some("plain".into()),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await;
        result.unwrap();
        assert!(meta(&nodes[0]).is_empty(), "{:?}", nodes[0]);
    })
    .await
    .unwrap();
}

/// A pairwise status reaction's resend goes through the patch hook as a
/// pairwise send's does: to our own device already wrapped as a copy, with
/// the device that asked as the recipient (upstream 7.3.0's 646df47e and
/// 23a65ec4, with 64e06c65's `wasPairwise`).
#[tokio::test]
async fn a_pairwise_status_reaction_resend_is_patched_as_pairwise() {
    timeout(Duration::from_secs(20), async {
        let f = fixture();
        let seen = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
        let log = seen.clone();
        let patch = baileys_rs::relay::MessagePatch::new(move |message, recipients| {
            log.lock().unwrap().push((
                message.device_sent_message.is_some(),
                recipients.map(<[String]>::to_vec),
            ));
            Ok(baileys_rs::relay::Patch::Shared(Box::new(message.clone())))
        });
        let (result, _, _) = run(
            &f,
            &case("status_reaction_pn"),
            Opts {
                retry_from: Some("987654:2@lid"),
                patch: Some(patch),
                ..Default::default()
            },
        )
        .await;
        result.unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(
            seen.last().unwrap(),
            &(true, Some(vec!["987654:2@lid".to_owned()])),
            "{seen:?}"
        );
    })
    .await
    .unwrap();
}

/// With own events on, as the connector runs, our own add-ons and group
/// statuses are upserted after they are sent.
#[tokio::test]
async fn own_addons_and_statuses_are_upserted() {
    timeout(Duration::from_secs(30), async {
        let f = fixture();
        for name in [
            "vote_1on1",
            "keep_group",
            "group_status_text",
            "event_group",
            "status_mentions",
        ] {
            let (result, nodes, world) = run(
                &f,
                &case(name),
                Opts {
                    own_events: true,
                    ..Default::default()
                },
            )
            .await;
            result.unwrap();
            assert!(!nodes.is_empty(), "{name}");
            let id = format!("SEND_{name}");
            let own: Vec<_> = world
                .own
                .iter()
                .filter(|m| m.key.as_ref().and_then(|k| k.id.as_deref()) == Some(id.as_str()))
                .collect();
            assert_eq!(own.len(), 1, "{name}: {:?}", world.own);
            assert_eq!(own[0].key.as_ref().unwrap().from_me, Some(true), "{name}");
            assert!(own[0].message.is_some(), "{name}");
        }
    })
    .await
    .unwrap();
}
