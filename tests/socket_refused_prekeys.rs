//! Upstream 7.2.1 (#3089): when WhatsApp refuses the pre-keys of one device of
//! a contact (a removed companion still in the device list), the message still
//! goes to the devices that have a session; the send fails with the refusal
//! only when no device is left. Upstream 7.2.2 (#3101): nor does it fail when
//! none of our own other devices can be reached, unless they are the
//! destination.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::{Credentials, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    proto, relay,
    signal::direct,
    socket::{Config, RelayOptions, Socket},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};

const PRIMARY: &str = "800@lid";
const REMOVED_COMPANION: &str = "800:5@lid";
const ME: &str = "987654@lid";
const OWN_COMPANION: &str = "987654:9@lid";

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
fn refused_user(jid: &str) -> BinaryNode {
    BinaryNode::new("user")
        .attr("jid", jid)
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("error")
                .attr("code", "406")
                .attr("text", "not-acceptable"),
        ]))
}
fn device_list(user: &str, ids: &[&str]) -> BinaryNode {
    let devices = ids
        .iter()
        .map(|id| {
            let device = BinaryNode::new("device").attr("id", *id);
            // Companions carry a key index; without one they are not listed.
            if *id == "0" {
                device
            } else {
                device.attr("key-index", "1")
            }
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

/// Send one text to 800@lid, whose primary and companion 5 are listed, with
/// the pre-keys of `refused` refused. Returns the send result and the jids
/// the stanza was encrypted for.
async fn send_with_refused(refused: &[&str]) -> (Result<String, String>, Vec<String>) {
    send(
        PRIMARY,
        &["7"],
        &[REMOVED_COMPANION, PRIMARY],
        refused,
        Default::default(),
    )
    .await
}
/// As `send_with_refused`, to `destination`, with our own devices `own` listed
/// (7 is this one). `fetched` are the jids the pre-key fetch must ask for.
async fn send(
    destination: &str,
    own: &[&str],
    fetched: &[&str],
    refused: &[&str],
    patch: relay::MessagePatch,
) -> (Result<String, String>, Vec<String>) {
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
        patch_message_before_sending: patch,
        ..Default::default()
    };
    let strings = |list: &[&str]| list.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let (own, fetched, refused) = (strings(own), strings(fetched), strings(refused));
    let to_contact = destination == PRIMARY;
    let (stanza_tx, stanza_rx) = tokio::sync::oneshot::channel::<Vec<String>>();
    let (done, mut finish) = tokio::sync::oneshot::channel::<()>();
    let (drained_tx, drained) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
            .await;
        let mut stanza_tx = Some(stanza_tx);
        let mut fetches = 0;
        let mut finished = false;
        loop {
            // After the client is done, nodes already on the wire are still
            // read; the loop ends once the peer has been quiet for 300 ms.
            let node = if finished {
                match timeout(Duration::from_millis(300), peer.read()).await {
                    Ok(node) => node,
                    Err(_) => break,
                }
            } else {
                tokio::select! {
                    biased;
                    node = peer.read() => node,
                    _ = &mut finish => {
                        finished = true;
                        continue;
                    }
                }
            };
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
                if let Some(tx) = stanza_tx.take() {
                    tx.send(to).unwrap();
                }
                continue;
            }
            if node.tag != "iq" {
                continue;
            }
            if node.child("usync").is_some() {
                let own: Vec<_> = own.iter().map(String::as_str).collect();
                let mut lists = vec![device_list(ME, &own)];
                if to_contact {
                    lists.push(device_list(PRIMARY, &["0", "5"]));
                }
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
                fetches += 1;
                let mut asked: Vec<_> = node
                    .child("key")
                    .unwrap()
                    .children("user")
                    .map(|u| u.attrs["jid"].clone())
                    .collect();
                asked.sort();
                assert_eq!(asked, fetched);
                let users = node
                    .child("key")
                    .unwrap()
                    .children("user")
                    .map(|u| {
                        let jid = u.attrs["jid"].as_str();
                        if refused.iter().any(|r| r == jid) {
                            refused_user(jid)
                        } else {
                            bundle_user(jid)
                        }
                    })
                    .collect();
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
        assert_eq!(fetches, 1, "one pre-key fetch");
        if let Some(tx) = stanza_tx.take() {
            tx.send(vec![]).ok();
        }
        drained_tx.send(()).unwrap();
        peer.closed().await;
    });
    let (socket, _events) = Socket::connect(config, store).await.unwrap();
    socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
    let result = socket
        .relay_message(
            destination,
            proto::Message {
                conversation: Some("hello".into()),
                ..Default::default()
            },
            RelayOptions {
                message_id: Some("REFUSED".into()),
                ..Default::default()
            },
        )
        .await
        .map_err(|e| e.to_string());
    done.send(()).unwrap();
    drained.await.unwrap();
    socket.close().await.unwrap();
    server.await.unwrap();
    let to = stanza_rx.await.unwrap_or_default();
    (result, to)
}

#[tokio::test]
async fn a_send_goes_to_the_devices_whose_pre_keys_were_not_refused() {
    timeout(Duration::from_secs(10), async {
        let (result, to) = send_with_refused(&[REMOVED_COMPANION]).await;
        assert_eq!(result.unwrap(), "REFUSED");
        assert_eq!(to, [PRIMARY]);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_send_fails_with_the_refusal_when_no_device_can_be_reached() {
    timeout(Duration::from_secs(10), async {
        let (result, to) = send_with_refused(&[PRIMARY, REMOVED_COMPANION]).await;
        let error = result.unwrap_err();
        assert!(error.contains("not-acceptable"), "{error}");
        assert!(to.is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_send_reaches_the_contact_when_none_of_our_other_devices_can_be_reached() {
    timeout(Duration::from_secs(10), async {
        let (result, to) = send(
            PRIMARY,
            &["7", "9"],
            &[REMOVED_COMPANION, PRIMARY, OWN_COMPANION],
            &[REMOVED_COMPANION, OWN_COMPANION],
            Default::default(),
        )
        .await;
        assert_eq!(result.unwrap(), "REFUSED");
        assert_eq!(to, [PRIMARY]);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_send_fails_when_the_patch_hook_fails_for_our_other_devices() {
    // The second error looks like a failed encryption, but is still the hook's.
    for lookalike in [false, true] {
        timeout(Duration::from_secs(10), async {
            let patch = relay::MessagePatch::new(move |message, recipients| {
                if recipients.is_some_and(|r| r.iter().any(|jid| jid == OWN_COMPANION)) {
                    return Err(if lookalike {
                        relay::Error::AllEncryptionsFailed { failures: vec![] }
                    } else {
                        relay::Error::Patch("patch failed".into())
                    });
                }
                Ok(relay::Patch::Shared(Box::new(message.clone())))
            });
            let (result, to) = send(
                PRIMARY,
                &["7", "9"],
                &[REMOVED_COMPANION, PRIMARY, OWN_COMPANION],
                &[],
                patch,
            )
            .await;
            result.unwrap_err();
            assert!(to.is_empty());
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn a_message_to_ourselves_fails_with_the_refusal_when_it_reaches_no_device() {
    timeout(Duration::from_secs(10), async {
        let (result, to) = send(
            ME,
            &["7", "9"],
            &[OWN_COMPANION],
            &[OWN_COMPANION],
            Default::default(),
        )
        .await;
        let error = result.unwrap_err();
        assert!(error.contains("not-acceptable"), "{error}");
        assert!(to.is_empty());
    })
    .await
    .unwrap();
}

#[test]
fn a_refused_user_does_not_keep_the_others_from_being_injected() {
    let store = SqliteAuthStore::in_memory().unwrap();
    let repository = direct::Repository::new(store);
    let reply = BinaryNode::new("iq").with_content(NodeContent::Children(vec![
        BinaryNode::new("list").with_content(NodeContent::Children(vec![
            refused_user(REMOVED_COMPANION),
            bundle_user(PRIMARY),
        ])),
    ]));
    let error = baileys_rs::signal::wire::inject_session_bundles(&reply, &repository).unwrap_err();
    assert_eq!(error.status_code(), Some(406));
    assert!(repository.validate_session(PRIMARY).unwrap());
    assert!(!repository.validate_session(REMOVED_COMPANION).unwrap());
}

/// Upstream master #3415 (55eea4a5): a bundle that can't be used (here one
/// without its signed key, or without a JID) doesn't keep the other users'
/// bundles from being injected; its error is returned after them.
#[test]
fn a_malformed_bundle_does_not_keep_the_others_from_being_injected() {
    for broken in [BinaryNode::new("user").attr("jid", REMOVED_COMPANION), {
        let mut user = bundle_user(REMOVED_COMPANION);
        user.attrs.shift_remove("jid");
        user
    }] {
        let store = SqliteAuthStore::in_memory().unwrap();
        let repository = direct::Repository::new(store);
        let reply = BinaryNode::new("iq").with_content(NodeContent::Children(vec![
            BinaryNode::new("list")
                .with_content(NodeContent::Children(vec![broken, bundle_user(PRIMARY)])),
        ]));
        assert!(baileys_rs::signal::wire::inject_session_bundles(&reply, &repository).is_err());
        assert!(repository.validate_session(PRIMARY).unwrap());
        assert!(!repository.validate_session(REMOVED_COMPANION).unwrap());
    }
}

/// Upstream master #3285 (7604d413): keys for a PN device with no known LID
/// (the lookup finds none) are asked for by the PN, and its session is used
/// under that same address; a mapped device is still asked for by its LID.
#[tokio::test]
async fn a_pn_device_without_a_lid_is_asked_for_by_its_number() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        direct::Repository::new(store.clone())
            .lid_mapping()
            .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                lid: "400@lid".into(),
                pn: "400@s.whatsapp.net".into(),
            }])
            .unwrap();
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
        let (asked_tx, asked_rx) = tokio::sync::oneshot::channel::<Vec<String>>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            let mut asked_tx = Some(asked_tx);
            loop {
                let node = peer.read().await;
                if node.tag != "iq" {
                    continue;
                }
                if node.child("usync").is_some() {
                    // The LID lookup finds nobody.
                    peer.send(
                        BinaryNode::new("iq")
                            .attr("id", &node.attrs["id"])
                            .attr("type", "result")
                            .with_content(NodeContent::Children(vec![
                                BinaryNode::new("usync").with_content(NodeContent::Children(vec![
                                    BinaryNode::new("list"),
                                ])),
                            ])),
                    )
                    .await;
                } else if node.attrs.get("xmlns").is_some_and(|x| x == "encrypt")
                    && node.child("key").is_some()
                {
                    let mut asked: Vec<_> = node
                        .child("key")
                        .unwrap()
                        .children("user")
                        .map(|u| u.attrs["jid"].clone())
                        .collect();
                    asked.sort();
                    let users = asked.iter().map(|jid| bundle_user(jid)).collect();
                    peer.send(
                        BinaryNode::new("iq")
                            .attr("id", &node.attrs["id"])
                            .attr("type", "result")
                            .with_content(NodeContent::Children(vec![
                                BinaryNode::new("list").with_content(NodeContent::Children(users)),
                            ])),
                    )
                    .await;
                    asked_tx.take().unwrap().send(asked).unwrap();
                    break;
                } else {
                    peer.result(&node).await;
                }
            }
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        socket
            .assert_sessions(
                &["300:2@s.whatsapp.net".into(), "400:3@s.whatsapp.net".into()],
                false,
            )
            .await
            .unwrap();
        assert_eq!(
            asked_rx.await.unwrap(),
            ["300:2@s.whatsapp.net", "400:3@lid"]
        );
        let repository = direct::Repository::new(store);
        assert!(repository.validate_session("300:2@s.whatsapp.net").unwrap());
        assert!(repository.validate_session("400:3@s.whatsapp.net").unwrap());
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master #3415: a bundle a session can't be built from (here a bad
/// signature on its signed key) leaves the others; a store that can't open a
/// session row (an encrypted store whose seal fails) stops the setup.
#[test]
fn an_unusable_bundle_leaves_the_others_and_a_store_error_stops() {
    let mut forged = bundle_user(REMOVED_COMPANION);
    let NodeContent::Children(children) = forged.content.as_mut().unwrap() else {
        unreachable!()
    };
    let skey = children.iter_mut().find(|c| c.tag == "skey").unwrap();
    let NodeContent::Children(parts) = skey.content.as_mut().unwrap() else {
        unreachable!()
    };
    parts
        .iter_mut()
        .find(|c| c.tag == "signature")
        .unwrap()
        .content = Some(NodeContent::Bytes(vec![7; 64]));
    let reply = |first: BinaryNode| {
        BinaryNode::new("iq").with_content(NodeContent::Children(vec![
            BinaryNode::new("list")
                .with_content(NodeContent::Children(vec![first, bundle_user(PRIMARY)])),
        ]))
    };
    let repository = direct::Repository::new(SqliteAuthStore::in_memory().unwrap());
    assert!(baileys_rs::signal::wire::inject_session_bundles(&reply(forged), &repository).is_err());
    assert!(repository.validate_session(PRIMARY).unwrap());
    assert!(!repository.validate_session(REMOVED_COMPANION).unwrap());

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sealed.sqlite3");
    let sealed = SqliteAuthStore::open_file_with_key(&path, &[7; 32]).unwrap();
    let repository = direct::Repository::new(sealed.clone());
    repository
        .inject_session(REMOVED_COMPANION, &{
            baileys_rs::signal::wire::parse_session_bundles(&reply(bundle_user(REMOVED_COMPANION)))
                .unwrap()
                .0
                .remove(0)
                .bundle
        })
        .unwrap();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE signal_keys SET data=x'00' WHERE category='session'",
            [],
        )
        .unwrap();
    let error = baileys_rs::signal::wire::inject_session_bundles(
        &reply(bundle_user(REMOVED_COMPANION)),
        &repository,
    )
    .unwrap_err();
    assert!(
        matches!(error, baileys_rs::signal::Error::Auth(_)),
        "{error:?}"
    );
    assert!(!repository.validate_session(PRIMARY).unwrap());
}
