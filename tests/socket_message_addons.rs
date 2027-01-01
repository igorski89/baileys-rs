//! Received add-ons on the socket with `Config::decrypt_addons`: the
//! generator's corpus through `upsert_message` (whose events are always
//! buffered) against upstream's buffered `processMessageAddon` events, and
//! received stanzas end to end, with the flag off for comparison.
#[path = "support/json_numbers.rs"]
mod numbers;
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    messages::{
        self, KeyMetadata, own,
        secret_crypto::{self, AddonPair, UseCase},
        secrets::Store,
    },
    proto, relay,
    signal::{direct, mapping::Mapping},
    socket::{Config, Event, Socket},
};
use prost::Message as _;
use serde_json::{Value, json};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::sync::{Arc, Mutex};
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};

const ME: &str = "100:7@s.whatsapp.net";
const ME_LID: &str = "1000:7@lid";
const CHAT: &str = "200@s.whatsapp.net";

fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn text(v: &Value) -> Option<String> {
    v.as_str().map(str::to_owned)
}
fn key(v: &Value) -> proto::MessageKey {
    proto::MessageKey {
        remote_jid: text(&v["remoteJid"]),
        from_me: v["fromMe"].as_bool(),
        id: text(&v["id"]),
        participant: text(&v["participant"]),
    }
}
fn key_json(k: &proto::MessageKey) -> Value {
    json!({"remoteJid": k.remote_jid, "fromMe": k.from_me, "id": k.id, "participant": k.participant})
}
fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// Log lines, as (level, message), from the socket's own thread.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<(tracing::Level, String)>>>);
impl Logs {
    fn take(&self, message: &str) -> Vec<tracing::Level> {
        let mut logs = self.0.lock().unwrap();
        let found = logs
            .iter()
            .filter(|(_, m)| m == message)
            .map(|(l, _)| *l)
            .collect();
        logs.clear();
        found
    }
}
struct Message(String);
impl tracing::field::Visit for Message {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}
impl tracing::Subscriber for Logs {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0
            .lock()
            .unwrap()
            .push((*event.metadata().level(), message.0));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[derive(Default)]
struct App {
    parents: Vec<(proto::MessageKey, Option<proto::Message>, bool)>,
    asked: Vec<Value>,
    /// The lookup queries the server through this socket first.
    probe: Option<Socket>,
}
/// The generator's `sameKey`: chat, id and fromMe, and the sender unless ours.
fn same_key(a: &proto::MessageKey, b: &proto::MessageKey) -> bool {
    let mine = |k: &proto::MessageKey| k.from_me == Some(true);
    a.remote_jid == b.remote_jid
        && a.id == b.id
        && mine(a) == mine(b)
        && (mine(a)
            || a.participant.as_deref().unwrap_or("") == b.participant.as_deref().unwrap_or(""))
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
/// A socket whose server only answers queries, and the app's parents.
async fn connected(
    auth: SqliteAuthStore,
    decrypt_addons: bool,
) -> (
    Socket,
    tokio::sync::broadcast::Receiver<Event>,
    Arc<Mutex<App>>,
    tokio::task::JoinHandle<()>,
) {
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
        get_message: relay::MessageLookup::new(move |key| {
            let lookup = lookup.clone();
            async move {
                // Answered after a yield, as an app's store would.
                tokio::task::yield_now().await;
                let probe = lookup.lock().unwrap().probe.clone();
                if let Some(socket) = probe {
                    socket
                        .query(
                            BinaryNode::new("iq").attr("type", "get").with_content(
                                NodeContent::Children(vec![BinaryNode::new("lookup_probe")]),
                            ),
                            None,
                        )
                        .await
                        .map_err(|e| relay::Error::Patch(e.to_string()))?;
                }
                let mut app = lookup.lock().unwrap();
                app.asked.push(key_json(&key));
                match app.parents.iter().find(|(k, _, _)| same_key(k, &key)) {
                    Some((_, _, true)) => Err(relay::Error::Recipient),
                    Some((_, message, _)) => Ok(message.clone()),
                    None => Ok(None),
                }
            }
        }),
        ..Default::default()
    };
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        // The server gives our LID on every login.
        peer.send(BinaryNode::new("success").attr("lid", ME_LID))
            .await;
        loop {
            let node = peer.read().await;
            if node.tag == "iq" {
                peer.result(&node).await;
            }
        }
    });
    let (socket, events) = Socket::connect(config, auth).await.unwrap();
    socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
    (socket, events, app, server)
}
/// The upstream JSON of the message events received so far.
fn message_events(events: &mut tokio::sync::broadcast::Receiver<Event>) -> Vec<Value> {
    let mut out = vec![];
    while let Ok(event) = events.try_recv() {
        for (name, data) in event.upstream().unwrap() {
            if name.starts_with("messages.") {
                out.push(json!({"name": name, "data": numbers::canonical(&data)}));
            }
        }
    }
    out
}

/// Plaintexts prost refuses (see tests/message_addon_events.rs).
const DECODE_DEVIATIONS: &[&str] = &[
    "reaction, invalid UTF-8 text",
    "reaction, wrong wire type",
    "comment, invalid UTF-8",
];

/// Valid poll option additions (see tests/message_addon_events.rs): upstream
/// master also emits their `messages.update` (#3226, parked here).
const ADD_OPTION_EVENTS_PARKED: &[&str] = &[
    "pollAddOption: option with the poll key",
    "pollAddOption: option name of 2500 units",
    "pollAddOption: option name of 1250 emoji",
    "pollAddOption: poll key in another 1:1 chat",
    "pollAddOption: group, poll key in the group",
    "pollAddOption: group, poll key without a chat",
];

#[tokio::test]
async fn corpus_through_the_socket_matches_upstream_buffered_events() {
    timeout(Duration::from_secs(60), async {
        let fixture: Value =
            serde_json::from_str(include_str!("fixtures/message_addon_events.json")).unwrap();
        let auth = account();
        let pairs: Vec<Mapping> = fixture["lidMap"]
            .as_object()
            .unwrap()
            .iter()
            .filter(|(pn, _)| !pn.starts_with("100@"))
            .map(|(pn, lid)| Mapping {
                pn: pn.clone(),
                lid: text(lid).unwrap(),
            })
            .collect();
        direct::Repository::new(auth.clone())
            .lid_mapping()
            .store_mappings(&pairs)
            .unwrap();
        let (socket, mut events, app, server) = connected(auth.clone(), true).await;
        let logs = Logs::default();
        let _logs = tracing::subscriber::set_default(logs.clone());
        let store = Store::new(auth.clone());
        let mut compared = 0;
        for case in fixture["cases"].as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            // A socket refuses a message without a chat before any effect.
            if case["me"]["lid"].is_null()
                || name == "add-on from an empty chat"
                || DECODE_DEVIATIONS.contains(&name)
            {
                continue;
            }
            let ids = auth.message_secret_ids().unwrap();
            auth.delete_message_secrets(&ids).unwrap();
            for s in case["stored"].as_array().unwrap() {
                let parent =
                    proto::Message::decode(hex(s["message"].as_str().unwrap()).as_slice()).unwrap();
                store.remember(
                    &key(&s["key"]),
                    Some(&parent),
                    s["timestampS"].as_u64(),
                    None,
                    Some(ME),
                );
            }
            {
                let mut app = app.lock().unwrap();
                app.asked.clear();
                app.parents = case["app"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|a| match a["message"].as_str() {
                        Some("throw") => (key(&a["key"]), None, true),
                        None => (key(&a["key"]), None, false),
                        Some(m) => (
                            key(&a["key"]),
                            Some(proto::Message::decode(hex(m).as_slice()).unwrap()),
                            false,
                        ),
                    })
                    .collect();
            }
            let message =
                proto::WebMessageInfo::decode(hex(case["message"].as_str().unwrap()).as_slice())
                    .unwrap();
            let envelope = messages::Envelope {
                message,
                key_metadata: KeyMetadata {
                    participant_alt: text(&case["alt"]["participantAlt"]),
                    remote_jid_alt: text(&case["alt"]["remoteJidAlt"]),
                    ..Default::default()
                },
                category: None,
                retry_count: None,
                author: String::new(),
                sender: String::new(),
                protobuf: false,
                status: Default::default(),
            };
            message_events(&mut events);
            logs.take("");
            socket.forget_processed_messages();
            socket.buffer_events();
            socket
                .upsert_message(&envelope, own::UpsertKind::Notify)
                .await
                .unwrap();
            socket.flush_events().unwrap();
            let expected: Vec<Value> = case["buffered"]["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| json!({"name": e["name"], "data": numbers::canonical(&e["data"])}))
                .collect();
            let actual = message_events(&mut events);
            if ADD_OPTION_EVENTS_PARKED.contains(&name) {
                // The envelope's own upsert only, and no failure.
                assert_eq!(expected[1]["name"], "messages.update", "{name}");
                assert_eq!(actual, expected[..1], "{name}: events");
                assert!(
                    logs.take("could not decrypt message addon").is_empty(),
                    "{name}"
                );
                compared += 1;
                continue;
            }
            assert_eq!(actual, expected, "{name}: events");
            assert_eq!(
                json!(app.lock().unwrap().asked),
                case["buffered"]["app"],
                "{name}: app lookups"
            );
            // The level of the one line upstream logs about a failure.
            let failed = logs.take("could not decrypt message addon");
            let upstream: Vec<_> = case["buffered"]["logs"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|l| l["msg"] == "could not decrypt message addon")
                .map(|l| l["level"].as_str().unwrap().to_uppercase())
                .collect();
            let ours: Vec<_> = failed.iter().map(|l| l.to_string()).collect();
            assert_eq!(ours, upstream, "{name}: failure log");
            // A decrypted comment's secret is kept.
            for id in case["buffered"]["secrets"].as_array().unwrap() {
                let kept = auth.message_secret_ids().unwrap();
                assert!(
                    kept.contains(&text(id).unwrap()),
                    "{name}: {id} not kept in {kept:?}"
                );
            }
            compared += 1;
        }
        assert!(compared >= 100, "{compared}");
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

/// Handle a stanza, its events flushed when it returns.
async fn deliver(socket: &Socket, node: &BinaryNode) {
    socket.buffer_events();
    socket.handle_message(node).await.unwrap();
    socket.flush_events().unwrap();
}
/// A received `<message>` with plaintext content.
fn stanza(id: &str, from: &str, content: &proto::Message) -> BinaryNode {
    BinaryNode::new("message")
        .attr("id", id)
        .attr("from", from)
        .attr("t", "1700000000")
        .attr("type", "text")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("plaintext").with_content(NodeContent::Bytes(content.encode_to_vec())),
        ]))
}
const SECRET: [u8; 32] = [7; 32];
const IV: [u8; 12] = [9; 12];
/// The parent as the sender sees it: our message, in their chat with us.
fn their_view(id: &str) -> proto::MessageKey {
    proto::MessageKey {
        remote_jid: Some("100@s.whatsapp.net".into()),
        from_me: Some(false),
        id: Some(id.into()),
        participant: None,
    }
}
fn our_key(id: &str) -> proto::MessageKey {
    proto::MessageKey {
        remote_jid: Some(CHAT.into()),
        from_me: Some(true),
        id: Some(id.into()),
        participant: None,
    }
}
fn sealed(plain: &[u8], parent: &str, use_case: UseCase, tamper: bool) -> Vec<u8> {
    let mut payload = secret_crypto::encrypt_addon(
        plain,
        &SECRET,
        &IV,
        parent,
        AddonPair {
            original_sender: "100@s.whatsapp.net",
            addon_sender: CHAT,
        },
        use_case,
    )
    .unwrap();
    if tamper {
        payload[0] ^= 1;
    }
    payload
}
fn vote(tamper: bool) -> proto::Message {
    vote_at(tamper, Some(1_700_000_000_123))
}
fn vote_at(tamper: bool, sender_timestamp_ms: Option<i64>) -> proto::Message {
    let plain = proto::message::PollVoteMessage {
        selected_options: vec![vec![1; 32]],
    };
    proto::Message {
        poll_update_message: Some(proto::message::PollUpdateMessage {
            poll_creation_message_key: Some(their_view("POLL")),
            vote: Some(proto::message::PollEncValue {
                enc_payload: Some(sealed(
                    &plain.encode_to_vec(),
                    "POLL",
                    UseCase::PollVote,
                    tamper,
                )),
                enc_iv: Some(IV.to_vec()),
            }),
            sender_timestamp_ms,
            ..Default::default()
        }),
        ..Default::default()
    }
}
fn our_poll() -> proto::Message {
    proto::Message {
        poll_creation_message_v3: Some(Box::new(proto::message::PollCreationMessage {
            name: Some("Lunch?".into()),
            ..Default::default()
        })),
        message_context_info: Some(proto::MessageContextInfo {
            message_secret: Some(SECRET.to_vec()),
            ..Default::default()
        }),
        ..Default::default()
    }
}
/// The updates' entries of one field, from upstream JSON.
fn entries<'a>(events: &'a [Value], field: &str) -> Vec<&'a Value> {
    events
        .iter()
        .filter(|e| e["name"] == "messages.update")
        .flat_map(|e| e["data"].as_array().unwrap())
        .filter(|u| u["update"].get(field).is_some())
        .collect()
}

#[tokio::test]
async fn a_vote_on_our_poll_is_emitted_only_with_the_flag() {
    timeout(Duration::from_secs(20), async {
        for flag in [true, false] {
            let auth = account();
            Store::new(auth.clone()).remember(
                &our_key("POLL"),
                Some(&our_poll()),
                Some(now()),
                None,
                Some(ME),
            );
            let (socket, mut events, app, server) = connected(auth, flag).await;
            let logs = Logs::default();
            let _logs = tracing::subscriber::set_default(logs.clone());
            deliver(&socket, &stanza("VOTE", CHAT, &vote(false))).await;
            let seen = message_events(&mut events);
            let votes = entries(&seen, "pollUpdates");
            if flag {
                assert_eq!(votes.len(), 1, "{seen:?}");
                assert_eq!(
                    votes[0]["key"],
                    json!({"remoteJid": CHAT, "fromMe": true, "id": "POLL", "participant": ""})
                );
                let update = &votes[0]["update"]["pollUpdates"][0];
                assert_eq!(update["pollUpdateMessageKey"]["id"], "VOTE");
                assert_eq!(
                    update["vote"]["selectedOptions"],
                    json!(["AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="])
                );
                assert_eq!(update["senderTimestampMs"], json!(1_700_000_000_123f64));
                // The store had the parent: the app was not asked.
                assert!(app.lock().unwrap().asked.is_empty());
            } else {
                assert!(votes.is_empty(), "{seen:?}");
                assert!(logs.take("could not decrypt message addon").is_empty());
            }
            // The envelope is upserted first, either way.
            assert_eq!(seen[0]["name"], "messages.upsert", "{seen:?}");
            socket.close().await.unwrap();
            server.abort();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_tampered_vote_and_a_missing_parent_emit_nothing() {
    timeout(Duration::from_secs(20), async {
        let auth = account();
        Store::new(auth.clone()).remember(
            &our_key("POLL"),
            Some(&our_poll()),
            Some(now()),
            None,
            Some(ME),
        );
        let (socket, mut events, app, server) = connected(auth.clone(), true).await;
        let logs = Logs::default();
        let _logs = tracing::subscriber::set_default(logs.clone());
        deliver(&socket, &stanza("VOTE1", CHAT, &vote(true))).await;
        let seen = message_events(&mut events);
        assert!(entries(&seen, "pollUpdates").is_empty(), "{seen:?}");
        assert_eq!(
            logs.take("could not decrypt message addon"),
            [tracing::Level::WARN]
        );
        // Without the parent, in the store or the app (which is asked under
        // the key and its alternate).
        let ids = auth.message_secret_ids().unwrap();
        auth.delete_message_secrets(&ids).unwrap();
        deliver(&socket, &stanza("VOTE2", CHAT, &vote(false))).await;
        let seen = message_events(&mut events);
        assert!(entries(&seen, "pollUpdates").is_empty(), "{seen:?}");
        assert_eq!(
            logs.take("could not decrypt message addon"),
            [tracing::Level::DEBUG]
        );
        let mut asked = our_key("POLL");
        asked.participant = Some(String::new());
        assert_eq!(app.lock().unwrap().asked, [key_json(&asked)]);
        // The app's parent is used when the store has none, the app's lookup
        // using the socket meanwhile.
        app.lock().unwrap().parents = vec![(our_key("POLL"), Some(our_poll()), false)];
        app.lock().unwrap().probe = Some(socket.clone());
        deliver(&socket, &stanza("VOTE3", CHAT, &vote(false))).await;
        let seen = message_events(&mut events);
        assert_eq!(entries(&seen, "pollUpdates").len(), 1, "{seen:?}");
        app.lock().unwrap().probe = None;
        // A failing app lookup is a miss.
        app.lock().unwrap().parents = vec![(our_key("POLL"), None, true)];
        deliver(&socket, &stanza("VOTE4", CHAT, &vote(false))).await;
        let seen = message_events(&mut events);
        assert!(entries(&seen, "pollUpdates").is_empty(), "{seen:?}");
        assert_eq!(
            logs.take("addon: parent lookup failed"),
            [tracing::Level::WARN]
        );
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

fn comment() -> proto::Message {
    let plain = proto::Message {
        conversation: Some("nice".into()),
        message_context_info: Some(proto::MessageContextInfo {
            message_secret: Some(vec![3; 32]),
            ..Default::default()
        }),
        ..Default::default()
    };
    proto::Message {
        enc_comment_message: Some(proto::message::EncCommentMessage {
            target_message_key: Some(their_view("POST")),
            enc_payload: Some(sealed(
                &plain.encode_to_vec(),
                "POST",
                UseCase::EncComment,
                false,
            )),
            enc_iv: Some(IV.to_vec()),
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn an_encrypted_comment_is_upserted_decrypted_and_its_secret_kept() {
    timeout(Duration::from_secs(20), async {
        for flag in [true, false] {
            let auth = account();
            Store::new(auth.clone()).remember(
                &our_key("POST"),
                Some(&our_poll()),
                Some(now()),
                None,
                Some(ME),
            );
            let (socket, mut events, _app, server) = connected(auth.clone(), flag).await;
            deliver(&socket, &stanza("COMMENT", CHAT, &comment())).await;
            let mut upserts = vec![];
            while let Ok(event) = events.try_recv() {
                if let Event::MessagesUpserted(upsert) = event {
                    // The durable-inbox receipt of the envelope survives the merge.
                    assert!(!upsert.receipt.is_empty());
                    upserts.extend(upsert.messages);
                }
            }
            // One upsert: the buffer merges the comment's into the envelope's,
            // which has the same key, as upstream's does.
            assert_eq!(upserts.len(), 1, "{upserts:?}");
            let upserted = &upserts[0];
            let content = upserted.message.as_ref().unwrap();
            let stored =
                Store::new(auth.clone()).get(upserted.key.as_ref().unwrap(), Some(ME), now());
            if flag {
                assert_eq!(content.conversation.as_deref(), Some("nice"));
                assert_eq!(
                    upserted
                        .comment_metadata
                        .as_ref()
                        .unwrap()
                        .comment_parent_key,
                    Some(our_key("POST")).map(|mut k| {
                        k.participant = Some(String::new());
                        k
                    })
                );
                assert_eq!(stored.unwrap().message_secret, vec![3; 32]);
            } else {
                // The envelope as received: its parent key from the sender's side.
                assert_eq!(
                    content
                        .enc_comment_message
                        .as_ref()
                        .unwrap()
                        .target_message_key,
                    Some(their_view("POST"))
                );
                assert!(upserted.comment_metadata.is_none());
                assert!(stored.is_none());
            }
            socket.close().await.unwrap();
            server.abort();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn flag_off_reactions_keep_todays_events() {
    timeout(Duration::from_secs(20), async {
        let plain = proto::message::ReactionMessage {
            text: Some("👍".into()),
            sender_timestamp_ms: Some(5),
            ..Default::default()
        };
        let reaction = proto::Message {
            enc_reaction_message: Some(proto::message::EncReactionMessage {
                target_message_key: Some(their_view("MSG")),
                enc_payload: Some(sealed(
                    &plain.encode_to_vec(),
                    "MSG",
                    UseCase::EncReaction,
                    false,
                )),
                enc_iv: Some(IV.to_vec()),
            }),
            ..Default::default()
        };
        let mut seen = vec![];
        for flag in [false, true] {
            let auth = account();
            Store::new(auth.clone()).remember(
                &our_key("MSG"),
                Some(&our_poll()),
                Some(now()),
                None,
                Some(ME),
            );
            let (socket, mut events, _app, server) = connected(auth, flag).await;
            deliver(&socket, &stanza("REACT", CHAT, &reaction)).await;
            seen.push(message_events(&mut events));
            socket.close().await.unwrap();
            server.abort();
        }
        let (off, on) = (&seen[0], &seen[1]);
        // Off: only the envelope, its target key as the sender wrote it.
        assert_eq!(off.len(), 1, "{off:?}");
        assert_eq!(off[0]["name"], "messages.upsert");
        let target =
            &off[0]["data"]["messages"][0]["message"]["encReactionMessage"]["targetMessageKey"];
        assert_eq!(
            target,
            &json!({"remoteJid": "100@s.whatsapp.net", "fromMe": false, "id": "MSG"})
        );
        // On: the target key moved into our perspective, and the reaction.
        let target =
            &on[0]["data"]["messages"][0]["message"]["encReactionMessage"]["targetMessageKey"];
        assert_eq!(
            target,
            &json!({"remoteJid": CHAT, "fromMe": true, "id": "MSG", "participant": ""})
        );
        let reactions: Vec<_> = on
            .iter()
            .filter(|e| e["name"] == "messages.reaction")
            .collect();
        assert_eq!(reactions.len(), 1, "{on:?}");
        assert_eq!(reactions[0]["data"][0]["reaction"]["text"], "👍");
        assert_eq!(reactions[0]["data"][0]["reaction"]["key"]["id"], "REACT");
    })
    .await
    .unwrap();
}

/// Upstream master #3275: a vote without a time leaves `senderTimestampMs`
/// unset, but an explicit 0 on the wire is a truthy protobufjs Long and is
/// kept as 0.
#[tokio::test]
async fn a_vote_keeps_an_explicit_zero_time_and_leaves_an_absent_one_unset() {
    timeout(Duration::from_secs(20), async {
        for ms in [Some(0), None] {
            let auth = account();
            Store::new(auth.clone()).remember(
                &our_key("POLL"),
                Some(&our_poll()),
                Some(now()),
                None,
                Some(ME),
            );
            let (socket, mut events, _app, server) = connected(auth, true).await;
            deliver(&socket, &stanza("VOTE", CHAT, &vote_at(false, ms))).await;
            let seen = message_events(&mut events);
            let votes = entries(&seen, "pollUpdates");
            assert_eq!(votes.len(), 1, "{seen:?}");
            let update = &votes[0]["update"]["pollUpdates"][0];
            match ms {
                Some(ms) => assert_eq!(update["senderTimestampMs"], json!(ms as f64), "{update}"),
                None => assert!(update.get("senderTimestampMs").is_none(), "{update}"),
            }
            socket.close().await.unwrap();
            server.abort();
        }
    })
    .await
    .unwrap();
}

/// Upstream master #3615: a vote's `pollUpdateMessageKey` is `message.key`.
/// A received vote's key is the plain decoded key, so its `device` shows; our
/// own sent vote's is a protobufjs `MessageKey`, whose JSON drops it.
#[tokio::test]
async fn our_own_vote_key_has_no_device_in_its_json_a_received_one_does() {
    timeout(Duration::from_secs(20), async {
        let auth = account();
        Store::new(auth.clone()).remember(
            &our_key("POLL"),
            Some(&our_poll()),
            Some(now()),
            None,
            Some(ME),
        );
        let (socket, mut events, _app, server) = connected(auth, true).await;
        deliver(&socket, &stanza("VOTE", CHAT, &vote(false))).await;
        let seen = message_events(&mut events);
        let votes = entries(&seen, "pollUpdates");
        assert_eq!(votes.len(), 1, "{seen:?}");
        assert_eq!(
            votes[0]["update"]["pollUpdates"][0]["pollUpdateMessageKey"]["device"].as_f64(),
            Some(0.0)
        );
        let plain = proto::message::PollVoteMessage {
            selected_options: vec![vec![1; 32]],
        };
        let payload = secret_crypto::encrypt_addon(
            &plain.encode_to_vec(),
            &SECRET,
            &IV,
            "POLL",
            AddonPair {
                original_sender: "100@s.whatsapp.net",
                addon_sender: "100@s.whatsapp.net",
            },
            UseCase::PollVote,
        )
        .unwrap();
        let own_vote = proto::Message {
            poll_update_message: Some(proto::message::PollUpdateMessage {
                poll_creation_message_key: Some(our_key("POLL")),
                vote: Some(proto::message::PollEncValue {
                    enc_payload: Some(payload),
                    enc_iv: Some(IV.to_vec()),
                }),
                sender_timestamp_ms: Some(1_700_000_000_456),
                ..Default::default()
            }),
            ..Default::default()
        };
        let envelope = messages::Envelope {
            message: proto::WebMessageInfo {
                key: Some(our_key("OWNVOTE")),
                message_timestamp: Some(1_700_000_000),
                message: Some(own_vote),
                ..Default::default()
            },
            key_metadata: messages::KeyMetadata {
                device: Some(7),
                ..Default::default()
            },
            category: None,
            retry_count: None,
            author: ME.into(),
            sender: CHAT.into(),
            protobuf: true,
            status: Default::default(),
        };
        socket.buffer_events();
        socket
            .upsert_message(&envelope, messages::own::UpsertKind::Append)
            .await
            .unwrap();
        socket.flush_events().unwrap();
        let seen = message_events(&mut events);
        let votes = entries(&seen, "pollUpdates");
        assert_eq!(votes.len(), 1, "{seen:?}");
        let key = &votes[0]["update"]["pollUpdates"][0]["pollUpdateMessageKey"];
        assert_eq!(key["id"], "OWNVOTE");
        assert!(key.get("device").is_none(), "{key}");
        let upsert = seen
            .iter()
            .find(|e| e["name"] == "messages.upsert")
            .unwrap();
        assert!(upsert["data"]["messages"][0]["key"].get("device").is_none());
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

/// A reaction our phone sent arrives decoded (a plain key): its own key keeps
/// `device: 0`, unlike one this socket sent (upstream #3615).
#[tokio::test]
async fn a_reaction_our_phone_sent_keeps_device_zero_on_its_key() {
    timeout(Duration::from_secs(20), async {
        let (socket, mut events, _app, server) = connected(account(), false).await;
        let reaction = proto::Message {
            reaction_message: Some(proto::message::ReactionMessage {
                key: Some(their_view("TARGET")),
                text: Some("👍".into()),
                sender_timestamp_ms: Some(1_700_000_000_000),
                ..Default::default()
            }),
            ..Default::default()
        };
        let node =
            stanza("PHONE_REACTION", "100@s.whatsapp.net", &reaction).attr("recipient", CHAT);
        deliver(&socket, &node).await;
        let seen = message_events(&mut events);
        let reactions: Vec<_> = seen
            .iter()
            .filter(|e| e["name"] == "messages.reaction")
            .collect();
        assert_eq!(reactions.len(), 1, "{seen:?}");
        let key = &reactions[0]["data"][0]["reaction"]["key"];
        assert_eq!(key["fromMe"], json!(true), "{key}");
        assert_eq!(key["device"].as_f64(), Some(0.0), "{key}");
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

/// A received event response's `eventResponseMessageKey`: the 7.0.2 path
/// (`decrypt_addons` off) writes the same JSON as the add-on path, which is
/// checked against upstream's generator: the received key with its runtime
/// properties (upstream emits `message.key`, a plain decoded key).
#[tokio::test]
async fn an_event_response_key_is_the_same_on_both_paths() {
    timeout(Duration::from_secs(20), async {
        let event = proto::Message {
            event_message: Some(Box::new(proto::message::EventMessage {
                name: Some("Dinner".into()),
                start_time: Some(1_800_000_000),
                ..Default::default()
            })),
            message_context_info: Some(proto::MessageContextInfo {
                message_secret: Some(SECRET.to_vec()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let plain = proto::message::EventResponseMessage {
            response: Some(1),
            timestamp_ms: Some(1_700_000_000_789),
            ..Default::default()
        };
        let response = proto::Message {
            enc_event_response_message: Some(proto::message::EncEventResponseMessage {
                event_creation_message_key: Some(their_view("EVENT")),
                enc_payload: Some(sealed(
                    &plain.encode_to_vec(),
                    "EVENT",
                    UseCase::EventResponse,
                    false,
                )),
                enc_iv: Some(IV.to_vec()),
            }),
            ..Default::default()
        };
        let mut keys = vec![];
        for flag in [false, true] {
            let auth = account();
            Store::new(auth.clone()).remember(
                &our_key("EVENT"),
                Some(&event),
                Some(now()),
                None,
                Some(ME),
            );
            let (socket, mut events, app, server) = connected(auth, flag).await;
            app.lock()
                .unwrap()
                .parents
                .push((their_view("EVENT"), Some(event.clone()), false));
            app.lock()
                .unwrap()
                .parents
                .push((our_key("EVENT"), Some(event.clone()), false));
            deliver(&socket, &stanza("RESPONSE", CHAT, &response)).await;
            let seen = message_events(&mut events);
            let responses = entries(&seen, "eventResponses");
            assert_eq!(responses.len(), 1, "flag {flag}: {seen:?}");
            keys.push(
                responses[0]["update"]["eventResponses"][0]["eventResponseMessageKey"].clone(),
            );
            socket.close().await.unwrap();
            server.abort();
        }
        assert_eq!(keys[0], keys[1]);
        assert_eq!(keys[0]["device"].as_f64(), Some(0.0), "{}", keys[0]);
        assert_eq!(keys[0]["addressingMode"], "pn", "{}", keys[0]);
    })
    .await
    .unwrap();
}

/// Upstream master 3398k: through the socket, a plain edit of a message held
/// in the same buffer goes out as its own `messages.update`, with its
/// `editTimestampMs`, and the held upsert keeps the original content.
#[tokio::test]
async fn a_buffered_edit_of_a_buffered_message_stays_apart_through_the_socket() {
    timeout(Duration::from_secs(20), async {
        let (socket, mut events, _app, server) = connected(account(), false).await;
        message_events(&mut events);
        let original = proto::Message {
            conversation: Some("first".into()),
            ..Default::default()
        };
        let edit = proto::Message {
            protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                key: Some(proto::MessageKey {
                    remote_jid: Some(CHAT.into()),
                    from_me: Some(false),
                    id: Some("ORIG".into()),
                    participant: None,
                }),
                r#type: Some(proto::message::protocol_message::Type::MessageEdit as i32),
                edited_message: Some(Box::new(proto::Message {
                    conversation: Some("second".into()),
                    ..Default::default()
                })),
                timestamp_ms: Some(1_700_000_001_000),
                ..Default::default()
            })),
            ..Default::default()
        };
        socket.buffer_events();
        socket
            .handle_message(&stanza("ORIG", CHAT, &original))
            .await
            .unwrap();
        socket
            .handle_message(&stanza("EDIT", CHAT, &edit))
            .await
            .unwrap();
        // A second edit of the same message stays a second entry, after it.
        let mut second = edit.clone();
        let protocol = second.protocol_message.as_mut().unwrap();
        protocol.edited_message.as_mut().unwrap().conversation = Some("third".into());
        protocol.timestamp_ms = Some(1_700_000_002_000);
        socket
            .handle_message(&stanza("EDIT2", CHAT, &second))
            .await
            .unwrap();
        socket.flush_events().unwrap();
        let out = message_events(&mut events);
        let upserts: Vec<_> = out
            .iter()
            .filter(|e| e["name"] == "messages.upsert")
            .flat_map(|e| e["data"]["messages"].as_array().unwrap().clone())
            .collect();
        let original = upserts
            .iter()
            .find(|m| m["key"]["id"] == "ORIG")
            .unwrap_or_else(|| panic!("{out:?}"));
        assert_eq!(original["message"]["conversation"], "first", "{original}");
        assert!(original.get("editTimestampMs").is_none(), "{original}");
        let edits: Vec<_> = out
            .iter()
            .filter(|e| e["name"] == "messages.update")
            .flat_map(|e| e["data"].as_array().unwrap().clone())
            .filter(|u| u["key"]["id"] == "ORIG")
            .collect();
        assert_eq!(edits.len(), 2, "{out:?}");
        // (`message_events` compares numbers as floats.)
        for (edit, (text, ms)) in edits.iter().zip([
            ("second", 1_700_000_001_000.0),
            ("third", 1_700_000_002_000.0),
        ]) {
            assert_eq!(
                edit["update"]["message"]["editedMessage"]["message"]["conversation"], text,
                "{edit}"
            );
            assert_eq!(
                edit["update"]["editTimestampMs"].as_f64(),
                Some(ms),
                "{edit}"
            );
        }
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

/// Upstream master 3398k, on the path phones use: with add-on decryption on,
/// an encrypted edit of a message held in the same buffer goes out as its own
/// `messages.update`, with its `editTimestampMs`, and the held upsert keeps
/// the original content.
#[tokio::test]
async fn a_buffered_encrypted_edit_of_a_buffered_message_stays_apart() {
    timeout(Duration::from_secs(20), async {
        let (socket, mut events, _app, server) = connected(account(), true).await;
        message_events(&mut events);
        let original = proto::Message {
            conversation: Some("first".into()),
            message_context_info: Some(proto::MessageContextInfo {
                message_secret: Some(SECRET.to_vec()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let plain = proto::Message {
            protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                edited_message: Some(Box::new(proto::Message {
                    conversation: Some("second".into()),
                    ..Default::default()
                })),
                timestamp_ms: Some(1_700_000_001_000),
                ..Default::default()
            })),
            ..Default::default()
        };
        let payload = secret_crypto::encrypt_addon(
            &plain.encode_to_vec(),
            &SECRET,
            &IV,
            "ORIG",
            AddonPair {
                original_sender: CHAT,
                addon_sender: CHAT,
            },
            UseCase::MessageEdit,
        )
        .unwrap();
        let edit = proto::Message {
            secret_encrypted_message: Some(proto::message::SecretEncryptedMessage {
                target_message_key: Some(proto::MessageKey {
                    remote_jid: Some("100@s.whatsapp.net".into()),
                    from_me: Some(true),
                    id: Some("ORIG".into()),
                    participant: None,
                }),
                enc_payload: Some(payload),
                enc_iv: Some(IV.to_vec()),
                secret_enc_type: Some(
                    proto::message::secret_encrypted_message::SecretEncType::MessageEdit as i32,
                ),
                ..Default::default()
            }),
            ..Default::default()
        };
        socket.buffer_events();
        socket
            .handle_message(&stanza("ORIG", CHAT, &original))
            .await
            .unwrap();
        socket
            .handle_message(&stanza("EDIT", CHAT, &edit))
            .await
            .unwrap();
        socket.flush_events().unwrap();
        let out = message_events(&mut events);
        let original = out
            .iter()
            .filter(|e| e["name"] == "messages.upsert")
            .flat_map(|e| e["data"]["messages"].as_array().unwrap().clone())
            .find(|m| m["key"]["id"] == "ORIG")
            .unwrap_or_else(|| panic!("{out:?}"));
        assert_eq!(original["message"]["conversation"], "first", "{original}");
        let edits: Vec<_> = out
            .iter()
            .filter(|e| e["name"] == "messages.update")
            .flat_map(|e| e["data"].as_array().unwrap().clone())
            .filter(|u| u["key"]["id"] == "ORIG")
            .collect();
        assert_eq!(edits.len(), 1, "{out:?}");
        assert_eq!(
            edits[0]["update"]["message"]["editedMessage"]["message"]["conversation"], "second",
            "{}",
            edits[0]
        );
        // (`message_events` compares numbers as floats.)
        assert_eq!(
            edits[0]["update"]["editTimestampMs"].as_f64(),
            Some(1_700_000_001_000.0),
            "{}",
            edits[0]
        );
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}
