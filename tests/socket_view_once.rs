//! Messages WhatsApp keeps off linked devices reach a companion as
//! `<unavailable>` without content. Upstream master #3271 upserts each as a
//! stub naming the reason and acks it without asking the phone.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    socket::{Config, Event, Socket},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};

async fn setup() -> (TcpListener, Config, SqliteAuthStore) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        initialize_session: false,
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        query_timeout: Duration::from_secs(3),
        ..Default::default()
    };
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: "100:5@s.whatsapp.net".into(),
        ..Default::default()
    });
    store.save_credentials(&creds).unwrap();
    (listener, config, store)
}

fn view_once(id: &str, kind: &str) -> BinaryNode {
    BinaryNode::new("message")
        .attr("id", id)
        .attr("from", "200@s.whatsapp.net")
        .attr("type", "media")
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("unavailable").attr("type", kind),
        ]))
}

/// Upstream 7.2.2 (#3127): a "Restricted chat" message is kept off linked
/// devices, so its placeholder names the reason and the phone is not asked,
/// however old the message is.
#[tokio::test]
async fn a_restricted_chat_message_is_upserted_with_its_reason() {
    timeout(Duration::from_secs(10), async {
        for old in [false, true] {
            let (listener, config, store) = setup().await;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                let age = if old { 30 * 86400 } else { 0 };
                let mut message = view_once("RESTRICTED", "sender_drop");
                message.attrs.insert("t".into(), (now - age).to_string());
                peer.send(message).await;
                let ack = peer.read().await;
                assert_eq!(ack.tag, "ack");
                assert_eq!(ack.attrs["id"], "RESTRICTED");
                assert!(!ack.attrs.contains_key("error"));
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, store).await.unwrap();
            let upsert = loop {
                if let Event::MessagesUpserted(upsert) = events.recv().await.unwrap() {
                    break upsert;
                }
            };
            assert_eq!(
                upsert.messages[0].message_stub_parameters,
                ["Message absent from node", "sender_drop"]
            );
            assert!(
                !socket
                    .has_pending_placeholder_resend("RESTRICTED")
                    .await
                    .unwrap()
            );
            socket.close().await.unwrap();
            server.await.unwrap();
        }
    })
    .await
    .unwrap();
}

/// Upstream master #3271: every message
/// WhatsApp keeps off linked devices is upserted as a stub naming the reason
/// and acked without a receipt or a resend request; view-once ones also get
/// `is_view_once`. The reason is the listed type over `hosted="true"`, and a
/// `<bot>` child is bot fanout.
#[tokio::test]
async fn withheld_messages_are_upserted_as_stubs_with_their_reason() {
    timeout(Duration::from_secs(20), async {
        type Case = (
            &'static str,
            Vec<(&'static str, &'static str)>,
            bool,
            &'static str,
            bool,
        );
        let cases: [Case; 10] = [
            ("VO", vec![("type", "view_once")], false, "view_once", true),
            (
                "VOF",
                vec![("type", "view_once_unavailable_fanout")],
                false,
                "view_once_unavailable_fanout",
                true,
            ),
            (
                "ACP",
                vec![("type", "acp_unavailable_fanout")],
                false,
                "acp_unavailable_fanout",
                false,
            ),
            (
                "BOTF",
                vec![("type", "bot_unavailable_fanout")],
                false,
                "bot_unavailable_fanout",
                false,
            ),
            ("BOT", vec![], true, "bot_unavailable_fanout", false),
            (
                "HOSTED",
                vec![("type", "hosted_unavailable_fanout"), ("hosted", "true")],
                false,
                "hosted_unavailable_fanout",
                false,
            ),
            ("HTRUE", vec![("hosted", "true")], false, "hosted", false),
            ("HTYPE", vec![("type", "hosted")], false, "hosted", false),
            (
                "BOTO",
                vec![("type", "other")],
                true,
                "bot_unavailable_fanout",
                false,
            ),
            (
                "SD",
                vec![("type", "sender_drop")],
                false,
                "sender_drop",
                false,
            ),
        ];
        for (id, attrs, bot, reason, is_view_once) in cases {
            let (listener, config, store) = setup().await;
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                let mut unavailable = BinaryNode::new("unavailable");
                for (name, value) in attrs {
                    unavailable = unavailable.attr(name, value);
                }
                let mut children = vec![unavailable];
                if bot {
                    children.push(BinaryNode::new("bot"));
                }
                peer.send(
                    BinaryNode::new("message")
                        .attr("id", id)
                        .attr("from", "200@s.whatsapp.net")
                        .attr("type", "media")
                        .attr("t", "1700000000")
                        .with_content(NodeContent::Children(children)),
                )
                .await;
                let ack = peer.read().await;
                assert_eq!(ack.tag, "ack", "{id}: {ack:?}");
                assert_eq!(ack.attrs["id"], id);
                assert!(!ack.attrs.contains_key("error"), "{id}");
                let probe = peer.read().await;
                assert_eq!(probe.attrs["xmlns"], "probe", "{id}: {probe:?}");
                peer.result(&probe).await;
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, store).await.unwrap();
            let upsert = loop {
                if let Event::MessagesUpserted(upsert) = events.recv().await.unwrap() {
                    break upsert;
                }
            };
            let message = &upsert.messages[0];
            assert_eq!(message.key.as_ref().unwrap().id.as_deref(), Some(id));
            assert!(message.message.is_none(), "{id}");
            assert_eq!(
                message.message_stub_parameters,
                ["Message absent from node", reason],
                "{id}"
            );
            let metadata = &upsert.metadata[0].key_metadata;
            assert_eq!(metadata.is_view_once, is_view_once, "{id}");
            socket
                .query(
                    BinaryNode::new("iq")
                        .attr("type", "get")
                        .attr("xmlns", "probe"),
                    None,
                )
                .await
                .unwrap();
            assert!(
                !socket.has_pending_placeholder_resend(id).await.unwrap(),
                "{id}"
            );
            socket.close().await.unwrap();
            server.await.unwrap();
        }
    })
    .await
    .unwrap();
}
