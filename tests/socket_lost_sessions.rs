#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    messages, proto,
    signal::direct,
    socket::{Config, RelayOptions, Socket},
};
use prost::Message as _;
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};
fn hex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn store(temp: &tempfile::TempDir) -> SqliteAuthStore {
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
fn receiver() -> (SqliteAuthStore, direct::Repository, direct::Bundle) {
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
    (store.clone(), direct::Repository::new(store), bundle)
}
async fn listener() -> (TcpListener, Config) {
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
        query_timeout: Duration::from_secs(2),
        initialize_session: false,
        ..Default::default()
    };
    (listener, config)
}
fn options(id: &str) -> RelayOptions {
    RelayOptions {
        message_id: Some(id.into()),
        ..Default::default()
    }
}
fn plaintext(repo: &direct::Repository, me: &str, enc: &BinaryNode) -> proto::Message {
    let kind = if enc.attrs["type"] == "pkmsg" {
        direct::MessageType::PreKey
    } else {
        direct::MessageType::Signal
    };
    let Some(NodeContent::Bytes(bytes)) = &enc.content else {
        panic!("missing bytes")
    };
    let bytes = repo.decrypt(me, kind, bytes).unwrap();
    proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap()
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
/// The server's answer to a pre-key fetch, with `creds`' signed pre-key.
fn bundle_reply(query: &BinaryNode, creds: &Credentials, jid: &str) -> BinaryNode {
    let buffer =
        |tag: &str, bytes: Vec<u8>| BinaryNode::new(tag).with_content(NodeContent::Bytes(bytes));
    let signed = &creds.signed_pre_key;
    let key = |k: &[u8; 32]| baileys_rs::crypto::signal_public_key(k).unwrap()[1..].to_vec();
    let user = BinaryNode::new("user")
        .attr("jid", jid)
        .with_content(NodeContent::Children(vec![
            buffer(
                "registration",
                u32::from(creds.registration_id).to_be_bytes().to_vec(),
            ),
            buffer("identity", key(&creds.signed_identity_key.public)),
            BinaryNode::new("skey").with_content(NodeContent::Children(vec![
                buffer("id", signed.key_id.to_be_bytes()[1..].to_vec()),
                buffer("value", key(&signed.key_pair.public)),
                buffer("signature", signed.signature.clone()),
            ])),
        ]));
    BinaryNode::new("iq")
        .attr("id", &query.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("list").with_content(NodeContent::Children(vec![user])),
        ]))
}

fn group_query_result(request: &BinaryNode) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("group")
                .attr("id", "group")
                .attr("subject", "Synthetic")
                .attr("addressing_mode", "lid")
                .attr("creation", "0")
                .attr("s_t", "0")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("participant").attr("jid", "800@lid"),
                    BinaryNode::new("ephemeral").attr("expiration", "60"),
                ])),
        ]))
}

fn asked(query: &BinaryNode) -> Vec<String> {
    assert_eq!(query.attrs["xmlns"], "encrypt", "{query:?}");
    let mut asked = query
        .child("key")
        .unwrap()
        .children("user")
        .map(|u| u.attrs["jid"].clone())
        .collect::<Vec<_>>();
    asked.sort();
    asked
}

/// Upstream master #3458: a device whose session was there when the send
/// looked, but is gone at the encryption, gets it set up again and still
/// gets the message; a device the server had no keys for is not asked again.
#[tokio::test]
async fn a_session_gone_during_a_send_is_set_up_again() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let me = store
            .load_credentials()
            .unwrap()
            .me_id()
            .unwrap()
            .to_owned();
        let (bob1_store, bob1, bundle1) = receiver();
        let (bob2_store, bob2, _) = receiver();
        direct::Repository::new(store.clone())
            .inject_session("800:1@lid", &bundle1)
            .unwrap();
        let (listener, mut config) = listener().await;
        let device = |jid: &str| {
            baileys_rs::devices::Device::from(baileys_rs::jid::Jid::parse(jid).unwrap())
        };
        config.devices.store = Some(baileys_rs::devices::ExternalStore::new(FixedDevices(
            [
                ("987654@lid".to_owned(), vec![device("987654:7@lid")]),
                (
                    "800@lid".to_owned(),
                    vec![
                        device("800:1@lid"),
                        device("800:2@lid"),
                        device("800:3@lid"),
                    ],
                ),
            ]
            .into(),
        )));
        let server_store = store.clone();
        let (sent_tx, sent_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let mut queries = vec![];
            let message = loop {
                let node = peer.read().await;
                if node.tag == "message" {
                    break node;
                }
                if node.attrs.get("xmlns").map(String::as_str) == Some("encrypt") {
                    let jids = asked(&node);
                    let reply = if queries.is_empty() {
                        // 800:1 loses its session while the send waits here.
                        direct::Repository::new(server_store.clone())
                            .delete_sessions(&["800:1@lid".to_owned()])
                            .unwrap();
                        bundle_reply(&node, &bob2_store.load_credentials().unwrap(), "800:2@lid")
                    } else {
                        bundle_reply(&node, &bob1_store.load_credentials().unwrap(), "800:1@lid")
                    };
                    queries.push(jids);
                    peer.send(reply).await;
                    continue;
                }
                peer.result(&node).await;
            };
            sent_tx.send((queries, message)).unwrap();
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        socket
            .relay_message(
                "800@lid",
                proto::Message {
                    conversation: Some("hello".into()),
                    ..Default::default()
                },
                options("GONE"),
            )
            .await
            .unwrap();
        let (queries, message) = sent_rx.await.unwrap();
        // The device without keys costs no second query.
        assert_eq!(
            queries,
            [vec!["800:2@lid", "800:3@lid"], vec!["800:1@lid"]],
            "{queries:?}"
        );
        let to = message
            .child("participants")
            .unwrap()
            .children("to")
            .map(|to| (to.attrs["jid"].clone(), to.child("enc").unwrap().clone()))
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(to.len(), 2, "{message:?}");
        assert!(message.child("device-identity").is_some(), "{message:?}");
        for (jid, bob) in [("800:1@lid", &bob1), ("800:2@lid", &bob2)] {
            assert_eq!(to[jid].attrs["type"], "pkmsg");
            assert_eq!(
                plaintext(bob, &me, &to[jid]).conversation.as_deref(),
                Some("hello")
            );
        }
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// The same for the sender key of a group send.
#[tokio::test]
async fn a_session_gone_during_a_group_send_is_set_up_again() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let me = store
            .load_credentials()
            .unwrap()
            .me_id()
            .unwrap()
            .to_owned();
        let (bob1_store, bob1, bundle1) = receiver();
        let (bob2_store, bob2, _) = receiver();
        direct::Repository::new(store.clone())
            .inject_session("800:1@lid", &bundle1)
            .unwrap();
        let (listener, mut config) = listener().await;
        let device = |jid: &str| {
            baileys_rs::devices::Device::from(baileys_rs::jid::Jid::parse(jid).unwrap())
        };
        config.devices.store = Some(baileys_rs::devices::ExternalStore::new(FixedDevices(
            [
                ("987654@lid".to_owned(), vec![device("987654:7@lid")]),
                (
                    "800@lid".to_owned(),
                    vec![
                        device("800:1@lid"),
                        device("800:2@lid"),
                        device("800:3@lid"),
                    ],
                ),
            ]
            .into(),
        )));
        let server_store = store.clone();
        let (sent_tx, sent_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let mut queries = vec![];
            let message = loop {
                let node = peer.read().await;
                if node.tag == "message" {
                    break node;
                }
                if node.attrs.get("xmlns").map(String::as_str) == Some("encrypt") {
                    let jids = asked(&node);
                    let reply = if queries.is_empty() {
                        // 800:1 loses its session while the send waits here.
                        direct::Repository::new(server_store.clone())
                            .delete_sessions(&["800:1@lid".to_owned()])
                            .unwrap();
                        bundle_reply(&node, &bob2_store.load_credentials().unwrap(), "800:2@lid")
                    } else {
                        bundle_reply(&node, &bob1_store.load_credentials().unwrap(), "800:1@lid")
                    };
                    queries.push(jids);
                    peer.send(reply).await;
                    continue;
                }
                peer.result(&node).await;
            };
            sent_tx.send((queries, message)).unwrap();
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut group = options("GGONE");
        group.cached_group_metadata = Some(
            baileys_rs::groups::extract_metadata(&group_query_result(
                &BinaryNode::new("iq").attr("id", "cached"),
            ))
            .unwrap(),
        );
        socket
            .relay_message(
                "group@g.us",
                proto::Message {
                    conversation: Some("hello".into()),
                    ..Default::default()
                },
                group,
            )
            .await
            .unwrap();
        let (queries, message) = sent_rx.await.unwrap();
        // The device without keys costs no second query.
        assert_eq!(
            queries,
            [vec!["800:2@lid", "800:3@lid"], vec!["800:1@lid"]],
            "{queries:?}"
        );
        let to = message
            .child("participants")
            .unwrap()
            .children("to")
            .map(|to| (to.attrs["jid"].clone(), to.child("enc").unwrap().clone()))
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(to.len(), 2, "{message:?}");
        assert!(message.child("device-identity").is_some(), "{message:?}");
        for (jid, bob) in [("800:1@lid", &bob1), ("800:2@lid", &bob2)] {
            assert_eq!(to[jid].attrs["type"], "pkmsg");
            assert!(
                plaintext(bob, &me, &to[jid])
                    .sender_key_distribution_message
                    .is_some()
            );
        }
        assert_eq!(message.child("enc").unwrap().attrs["type"], "skmsg");
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
