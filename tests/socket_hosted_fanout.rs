//! Hosted devices on the wire (roadmap track 1, upstream 7.1.0's 0f964dd and
//! 893e534 as in 7.3.1): a contact's device 99 is fetched and encrypted for on
//! the hosted server even when USync doesn't mark it `is_hosted`, and a hosted
//! device of a LID user on `hosted.lid`.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::{Credentials, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    proto,
    socket::{Config, RelayOptions, Socket},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};

const ME: &str = "987654@lid";
const PN_CONTACT_LID: &str = "18000000000009@lid";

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
/// A `<user>` of a pre-key fetch reply carrying a fresh receiver's bundle.
fn bundle_user(jid: &str) -> BinaryNode {
    let store = SqliteAuthStore::in_memory().unwrap();
    let c = store.load_credentials().unwrap();
    let buffer =
        |tag: &str, bytes: Vec<u8>| BinaryNode::new(tag).with_content(NodeContent::Bytes(bytes));
    let key_id = c.signed_pre_key.key_id.to_be_bytes()[1..].to_vec();
    BinaryNode::new("user")
        .attr("jid", jid)
        .with_content(NodeContent::Children(vec![
            buffer(
                "registration",
                u32::from(c.registration_id).to_be_bytes().to_vec(),
            ),
            buffer(
                "identity",
                crypto::signal_public_key(&c.signed_identity_key.public).unwrap()[1..].to_vec(),
            ),
            BinaryNode::new("skey").with_content(NodeContent::Children(vec![
                buffer("id", key_id),
                buffer(
                    "value",
                    crypto::signal_public_key(&c.signed_pre_key.key_pair.public).unwrap()[1..]
                        .to_vec(),
                ),
                buffer("signature", c.signed_pre_key.signature.clone()),
            ])),
        ]))
}
#[allow(dead_code)]
fn refused_user(jid: &str) -> BinaryNode {
    BinaryNode::new("user")
        .attr("jid", jid)
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("error")
                .attr("code", "406")
                .attr("text", "not-acceptable"),
        ]))
}
/// A `<user>` of a USync device reply: `(id, is_hosted)` per device.
fn device_list(user: &str, ids: &[(&str, Option<&str>)]) -> BinaryNode {
    let devices = ids
        .iter()
        .map(|(id, hosted)| {
            let mut device = BinaryNode::new("device").attr("id", *id);
            if *id != "0" {
                device = device.attr("key-index", "1");
            }
            if let Some(hosted) = hosted {
                device = device.attr("is_hosted", *hosted);
            }
            device
        })
        .collect();
    BinaryNode::new("user")
        .attr("jid", user)
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("devices").with_content(NodeContent::Children(vec![
                BinaryNode::new("device-list").with_content(NodeContent::Children(devices)),
            ])),
        ]))
}

/// Send one text to `destination`, whose devices the server lists as
/// `listed`. Returns the jids the pre-key fetch asked for and the jids the
/// stanza was encrypted for.
async fn send(
    destination: &str,
    listed: Vec<(&'static str, Option<&'static str>)>,
) -> (Vec<String>, Vec<String>) {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        query_timeout: Duration::from_secs(2),
        initialize_session: false,
        ..Default::default()
    };
    let contact = destination.to_owned();
    let (stanza_tx, stanza_rx) = tokio::sync::oneshot::channel::<Vec<String>>();
    let (fetch_tx, fetch_rx) = tokio::sync::oneshot::channel::<Vec<String>>();
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
            .await;
        let (mut stanza_tx, mut fetch_tx) = (Some(stanza_tx), Some(fetch_tx));
        let mut fetched = Vec::new();
        while stanza_tx.is_some() {
            let node = peer.read().await;
            if node.tag == "message" {
                let to = node
                    .child("participants")
                    .map(|p| {
                        p.all_children()
                            .iter()
                            .map(|n| n.attrs["jid"].clone())
                            .collect()
                    })
                    .unwrap_or_default();
                stanza_tx.take().unwrap().send(to).unwrap();
                fetched.retain(|jid: &String| !jid.starts_with("987654"));
                fetched.sort();
                fetch_tx
                    .take()
                    .unwrap()
                    .send(std::mem::take(&mut fetched))
                    .unwrap();
                continue;
            }
            if node.tag != "iq" {
                continue;
            }
            if node.child("usync").is_some() {
                let mut user = device_list(&contact, &listed);
                if contact.ends_with("@s.whatsapp.net")
                    && let Some(NodeContent::Children(children)) = &mut user.content
                {
                    children.push(BinaryNode::new("lid").attr("val", PN_CONTACT_LID));
                }
                let lists = vec![device_list(ME, &[("0", None), ("7", None)]), user];
                let list = BinaryNode::new("list").with_content(NodeContent::Children(lists));
                peer.send(
                    BinaryNode::new("iq")
                        .attr("id", &node.attrs["id"])
                        .attr("type", "result")
                        .with_content(NodeContent::Children(vec![
                            BinaryNode::new("usync")
                                .with_content(NodeContent::Children(vec![list])),
                        ])),
                )
                .await;
            } else if node.attrs.get("xmlns").is_some_and(|x| x == "encrypt")
                && node.child("key").is_some()
            {
                let asked: Vec<_> = node
                    .child("key")
                    .unwrap()
                    .children("user")
                    .map(|u| u.attrs["jid"].clone())
                    .collect();
                let users = asked.iter().map(|jid| bundle_user(jid)).collect();
                fetched.extend(asked);
                peer.send(
                    BinaryNode::new("iq")
                        .attr("id", &node.attrs["id"])
                        .attr("type", "result")
                        .with_content(NodeContent::Children(vec![
                            BinaryNode::new("list").with_content(NodeContent::Children(users)),
                        ])),
                )
                .await;
            } else {
                peer.result(&node).await;
            }
        }
        peer.closed().await;
    });
    let (socket, _events) = Socket::connect(config, store).await.unwrap();
    socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
    socket
        .relay_message(
            destination,
            proto::Message {
                conversation: Some("hello".into()),
                ..Default::default()
            },
            RelayOptions {
                message_id: Some("HOSTED".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let to = stanza_rx.await.unwrap();
    let fetched = fetch_rx.await.unwrap();
    socket.close().await.unwrap();
    server.await.unwrap();
    (fetched, to)
}

#[tokio::test]
async fn device_99_without_is_hosted_is_reached_on_the_hosted_server() {
    timeout(Duration::from_secs(10), async {
        let (fetched, mut to) = send(
            "5511900000001@s.whatsapp.net",
            vec![("0", None), ("99", None), ("2", None)],
        )
        .await;
        to.retain(|jid| !jid.starts_with("987654"));
        to.sort();
        // The stanza names the number's devices, device 99 on hosted; the
        // reply maps the number to its LID, so their sessions are fetched
        // (and kept) under the LID, device 99 on hosted.lid.
        assert_eq!(
            to,
            [
                "5511900000001:2@s.whatsapp.net",
                "5511900000001:99@hosted",
                "5511900000001@s.whatsapp.net",
            ]
        );
        assert_eq!(
            fetched,
            [
                "18000000000009:2@lid",
                "18000000000009:99@hosted.lid",
                "18000000000009@lid",
            ]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn hosted_devices_of_a_lid_user_are_reached_on_hosted_lid() {
    timeout(Duration::from_secs(10), async {
        let (fetched, mut to) = send(
            "18000000000001@lid",
            vec![("0", None), ("99", None), ("3", Some("true")), ("4", None)],
        )
        .await;
        to.retain(|jid| !jid.starts_with("987654"));
        to.sort();
        let expected = [
            "18000000000001:3@hosted.lid",
            "18000000000001:4@lid",
            "18000000000001:99@hosted.lid",
            "18000000000001@lid",
        ];
        assert_eq!(fetched, expected);
        assert_eq!(to, expected);
    })
    .await
    .unwrap();
}
