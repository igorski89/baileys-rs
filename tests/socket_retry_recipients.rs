//! Upstream 7.3.1 (60f09cf7, GHSA-x2pr-g2wh-m7pq): a group, status or
//! reaction message is resent only to someone it was meant for. Scenarios
//! follow upstream's retry-recipient-authorization tests.
// Shared with tests that read the login payload.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    groups, proto,
    signal::direct,
    socket::{Config, RelayOptions, Socket},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::collections::BTreeMap;
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::{Duration, timeout},
};

const GROUP: &str = "group@g.us";
const ALICE: &str = "800@lid";
const ALICE_PN: &str = "555@s.whatsapp.net";
const ALICE_DEVICE: &str = "800:1@lid";
const ALICE_PN_DEVICE: &str = "555:1@s.whatsapp.net";
const BOB: &str = "801@lid";
const BOB_DEVICE: &str = "801:1@lid";
const MALLORY: &str = "777@lid";
const MALLORY_DEVICE: &str = "777:1@lid";
/// A member known only by phone number on the list; no mapping is stored.
const CAROL: &str = "802@lid";
const CAROL_PN: &str = "556@s.whatsapp.net";
const CAROL_PN_DEVICE: &str = "556:1@s.whatsapp.net";
/// On a status list, without devices.
const CAROL_DEVICE: &str = "802:1@lid";
/// On a status list by phone number; its only device is hosted.
const DAVE_PN: &str = "557@s.whatsapp.net";
const DAVE_HOSTED_DEVICE: &str = "557:99@hosted";
const ME_LID: &str = "987654:7@lid";
const ME_OTHER: &str = "987654:2@lid";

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

/// A device store that always answers with fixed lists.
struct FixedDevices(std::collections::HashMap<String, Vec<baileys_rs::devices::Device>>);
impl baileys_rs::devices::Store for FixedDevices {
    fn get<'a>(
        &'a self,
        user: &'a str,
    ) -> futures_util::future::BoxFuture<'a, Option<Vec<baileys_rs::devices::Device>>> {
        Box::pin(async move { Some(self.0.get(user).cloned().unwrap_or_default()) })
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

/// What the server answers to a group lookup.
#[derive(Clone)]
enum Lookup {
    /// Members as (LID, phone number).
    Members(Vec<(&'static str, Option<&'static str>)>),
    Fails,
}

enum Step {
    /// Read one stanza the socket sent and hand it back.
    ReadSent(oneshot::Sender<BinaryNode>),
    /// Send this stanza to the socket.
    Push(BinaryNode),
    /// Send a retry receipt for `id` in `chat` from `device`; answer group
    /// lookups; report who got a resend and how many lookups were made.
    Receipt {
        chat: &'static str,
        id: &'static str,
        device: &'static str,
        lookup: Option<Lookup>,
        reply: oneshot::Sender<(Vec<String>, usize)>,
    },
}

fn group_result(request: &BinaryNode, lookup: &Lookup) -> BinaryNode {
    let Lookup::Members(members) = lookup else {
        return BinaryNode::new("iq")
            .attr("id", &request.attrs["id"])
            .attr("type", "error")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("error").attr("code", "500"),
            ]));
    };
    let participants = members
        .iter()
        .map(|(lid, pn)| {
            let node = BinaryNode::new("participant").attr("jid", *lid);
            match pn {
                Some(pn) => node.attr("phone_number", *pn),
                None => node,
            }
        })
        .collect();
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
                .with_content(NodeContent::Children(participants)),
        ]))
}

struct Rig {
    socket: Socket,
    store: SqliteAuthStore,
    /// Whether each resend carried a sender-key distribution, in order.
    distributions: std::sync::Arc<std::sync::Mutex<Vec<bool>>>,
    steps: mpsc::UnboundedSender<Step>,
    server: tokio::task::JoinHandle<()>,
}
impl Rig {
    async fn start(temp: &tempfile::TempDir) -> Self {
        Self::start_with(temp, false).await
    }
    /// With `app_store`, `get_message` still has every message, as an app's
    /// store that keeps revoked messages.
    async fn start_with(temp: &tempfile::TempDir, app_store: bool) -> Self {
        Self::start_scoped(temp, app_store, None).await
    }
    async fn start_scoped(
        temp: &tempfile::TempDir,
        app_store: bool,
        scope: Option<baileys_rs::retry::GroupReconnectScope>,
    ) -> Self {
        Self::start_full(temp, app_store, scope).await
    }
    async fn start_full(
        temp: &tempfile::TempDir,
        app_store: bool,
        scope: Option<baileys_rs::retry::GroupReconnectScope>,
    ) -> Self {
        let store = store(temp);
        let me = store
            .load_credentials()
            .unwrap()
            .me_id()
            .unwrap()
            .to_owned();
        // Every device that may get a resend already has a session, made from
        // the requester's own bundle so the receipt's registration id matches.
        let bob_store = SqliteAuthStore::in_memory().unwrap();
        let mut bob_creds = bob_store.load_credentials().unwrap();
        bob_creds.account = Some(Default::default());
        let bundle = direct::Bundle {
            registration_id: bob_creds.registration_id.into(),
            identity: crypto::signal_public_key(&bob_creds.signed_identity_key.public)
                .unwrap()
                .to_vec(),
            signed: direct::PublicPreKey {
                id: bob_creds.signed_pre_key.key_id,
                public: crypto::signal_public_key(&bob_creds.signed_pre_key.key_pair.public)
                    .unwrap()
                    .to_vec(),
            },
            signature: bob_creds.signed_pre_key.signature.clone(),
            pre_key: None,
        };
        let repo = direct::Repository::new(store.clone());
        for device in [
            ALICE_DEVICE,
            ALICE_PN_DEVICE,
            BOB_DEVICE,
            MALLORY_DEVICE,
            ME_OTHER,
            CAROL_DEVICE,
            CAROL_PN_DEVICE,
            DAVE_HOSTED_DEVICE,
        ] {
            repo.inject_session(device, &bundle).unwrap();
        }
        repo.lid_mapping()
            .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                pn: ALICE_PN.into(),
                lid: ALICE.into(),
            }])
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let device = |jid: &str| {
            baileys_rs::devices::Device::from(baileys_rs::jid::Jid::parse(jid).unwrap())
        };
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
            ..Default::default()
        };
        config.devices.store = Some(baileys_rs::devices::ExternalStore::new(FixedDevices(
            [
                (ALICE.to_owned(), vec![device(ALICE_DEVICE)]),
                (BOB.to_owned(), vec![device(BOB_DEVICE)]),
                (DAVE_PN.to_owned(), vec![device(DAVE_HOSTED_DEVICE)]),
            ]
            .into(),
        )));
        config.group_reconnect_scope = scope;
        let distributions = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
        let seen = distributions.clone();
        let bob = direct::Repository::new(bob_store.clone());
        if app_store {
            config.get_message = baileys_rs::relay::MessageLookup::new(|key| async move {
                Ok(Some(text(&format!(
                    "app copy of {}",
                    key.id.unwrap_or_default()
                ))))
            });
        }
        let (steps, mut rx) = mpsc::unbounded_channel::<Step>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", ME_LID))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            while let Some(step) = rx.recv().await {
                match step {
                    Step::ReadSent(reply) => reply.send(peer.read().await).unwrap(),
                    Step::Push(node) => peer.send(node).await,
                    Step::Receipt {
                        chat,
                        id,
                        device,
                        lookup,
                        reply,
                    } => {
                        let incoming = BinaryNode::new("message")
                            .attr("id", id)
                            .attr("from", chat)
                            .attr("participant", device)
                            .attr("t", "1700000000");
                        let mut receipt = baileys_rs::retry::request::receipt(
                            &incoming, id, 1, &bob_creds, None, None,
                        )
                        .unwrap();
                        receipt.attrs.shift_remove("to");
                        receipt.attrs.insert("from".into(), chat.into());
                        // A 1:1 receipt comes from the device, with no participant.
                        if chat != device {
                            receipt.attrs.insert("participant".into(), device.into());
                        }
                        peer.send(receipt).await;
                        let mut resent = vec![];
                        let mut lookups = 0;
                        loop {
                            let node = peer.read().await;
                            match node.tag.as_str() {
                                "ack" => break,
                                "iq" if node.attrs.get("xmlns").is_some_and(|x| x == "w:g2") => {
                                    lookups += 1;
                                    let lookup = lookup.as_ref().expect("unexpected group lookup");
                                    peer.send(group_result(&node, lookup)).await;
                                }
                                // A phone number without a stored LID is looked up first.
                                "iq" if node.attrs.get("xmlns").is_some_and(|x| x == "usync") => {
                                    let sid = node.child("usync").unwrap().attrs["sid"].clone();
                                    peer.send(
                                        BinaryNode::new("iq")
                                            .attr("id", &node.attrs["id"])
                                            .attr("type", "result")
                                            .with_content(NodeContent::Children(vec![
                                                BinaryNode::new("usync")
                                                    .attr("sid", sid)
                                                    .with_content(NodeContent::Children(vec![
                                                        BinaryNode::new("list"),
                                                    ])),
                                            ])),
                                    )
                                    .await;
                                }
                                "message" => {
                                    assert_eq!(node.attrs["id"], id);
                                    if let Some(enc) = node.child("enc")
                                        && let Some(NodeContent::Bytes(bytes)) = &enc.content
                                    {
                                        let kind = if enc.attrs["type"] == "pkmsg" {
                                            direct::MessageType::PreKey
                                        } else {
                                            direct::MessageType::Signal
                                        };
                                        if let Ok(plain) = bob.decrypt(&me, kind, bytes)
                                            && let Ok(message) =
                                                <proto::Message as prost::Message>::decode(
                                                    baileys_rs::messages::unpad(&plain).unwrap(),
                                                )
                                        {
                                            seen.lock().unwrap().push(
                                                message.sender_key_distribution_message.is_some(),
                                            );
                                        }
                                    }
                                    resent.push(
                                        node.attrs
                                            .get("participant")
                                            .unwrap_or(&node.attrs["to"])
                                            .clone(),
                                    );
                                }
                                _ => panic!("unexpected {node:?}"),
                            }
                        }
                        reply.send((resent, lookups)).unwrap();
                    }
                }
            }
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        Self {
            socket,
            store,
            distributions,
            steps,
            server,
        }
    }
    async fn read_sent(&self) -> BinaryNode {
        let (tx, rx) = oneshot::channel();
        self.steps.send(Step::ReadSent(tx)).unwrap();
        rx.await.unwrap()
    }
    async fn retry(
        &self,
        chat: &'static str,
        id: &'static str,
        device: &'static str,
        lookup: Option<Lookup>,
    ) -> (Vec<String>, usize) {
        let (reply, rx) = oneshot::channel();
        self.steps
            .send(Step::Receipt {
                chat,
                id,
                device,
                lookup,
                reply,
            })
            .unwrap();
        rx.await.unwrap()
    }
    async fn send(&self, chat: &str, id: &str, message: proto::Message, options: RelayOptions) {
        let options = RelayOptions {
            message_id: Some(id.into()),
            ..options
        };
        self.socket
            .relay_message(chat, message, options)
            .await
            .unwrap();
        let sent = self.read_sent().await;
        assert_eq!(sent.tag, "message", "{sent:?}");
    }
    fn sender_key_memory(&self) -> Option<BTreeMap<String, bool>> {
        match self
            .store
            .get(KeyCategory::SenderKeyMemory, &[GROUP.into()])
            .unwrap()
            .remove(GROUP)
        {
            Some(KeyValue::SenderKeyMemory(memory)) => Some(memory),
            None => None,
            _ => panic!(),
        }
    }
    fn cached(&self, chat: &str, id: &str) -> bool {
        self.socket
            .message_retry_manager()
            .unwrap()
            .get_recent_message(chat, id)
            .unwrap()
            .is_some()
    }
    async fn stop(self) {
        self.socket.close().await.unwrap();
        drop(self.steps);
        self.server.await.unwrap();
    }
}

fn text(body: &str) -> proto::Message {
    proto::Message {
        conversation: Some(body.into()),
        ..Default::default()
    }
}
fn metadata(members: &[(&str, Option<&str>)]) -> groups::Metadata {
    let lookup = Lookup::Members(
        members
            .iter()
            .map(|(l, p)| {
                (
                    &*Box::leak(l.to_string().into_boxed_str()),
                    p.map(|p| &*Box::leak(p.to_string().into_boxed_str())),
                )
            })
            .collect(),
    );
    groups::extract_metadata(&group_result(
        &BinaryNode::new("iq").attr("id", "x"),
        &lookup,
    ))
    .unwrap()
}
fn with_metadata(members: &[(&str, Option<&str>)]) -> RelayOptions {
    RelayOptions {
        cached_group_metadata: Some(metadata(members)),
        ..Default::default()
    }
}

/// A group message goes again only to members and our own devices. A refused
/// request injects no keys, leaves the sender-key markers alone, and is acked.
#[tokio::test]
async fn a_group_retry_from_a_non_member_is_refused_without_touching_keys() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start(&temp).await;
        rig.send(
            GROUP,
            "G1",
            text("hello"),
            with_metadata(&[(ALICE, Some(ALICE_PN)), (CAROL, Some(CAROL_PN))]),
        )
        .await;
        let memory = rig.sender_key_memory();
        assert!(memory.is_some());
        // Not on the caller's list, nor on the server's.
        let members = Lookup::Members(vec![(ALICE, Some(ALICE_PN))]);
        assert_eq!(
            rig.retry(GROUP, "G1", MALLORY_DEVICE, Some(members)).await,
            (vec![], 1)
        );
        assert_eq!(rig.sender_key_memory(), memory);
        // The member by LID, by phone number (mapped, and only on the list),
        // and our own other device.
        for device in [ALICE_DEVICE, ALICE_PN_DEVICE, CAROL_PN_DEVICE, ME_OTHER] {
            let (resent, lookups) = rig.retry(GROUP, "G1", device, None).await;
            assert_eq!((resent, lookups), (vec![device.to_owned()], 0), "{device}");
        }
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// The same for a reaction sent in a group.
#[tokio::test]
async fn a_group_reaction_retry_from_a_non_member_is_refused() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start(&temp).await;
        let reaction = proto::Message {
            reaction_message: Some(proto::message::ReactionMessage {
                key: Some(proto::MessageKey {
                    remote_jid: Some(GROUP.into()),
                    id: Some("TARGET".into()),
                    participant: Some(ALICE.into()),
                    from_me: Some(false),
                }),
                text: Some("👍".into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        rig.send(GROUP, "R1", reaction, with_metadata(&[(ALICE, None)]))
            .await;
        let members = Lookup::Members(vec![(ALICE, None)]);
        assert_eq!(
            rig.retry(GROUP, "R1", MALLORY_DEVICE, Some(members)).await,
            (vec![], 1)
        );
        assert_eq!(
            rig.retry(GROUP, "R1", ALICE_DEVICE, None).await,
            (vec![ALICE_DEVICE.to_owned()], 0)
        );
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// A member list that came with the send can be out of date: someone it
/// misses is checked with the server. A list the socket fetched itself is not.
#[tokio::test]
async fn a_member_the_callers_list_misses_is_checked_with_the_server() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start(&temp).await;
        rig.send(GROUP, "S1", text("stale"), with_metadata(&[(ALICE, None)]))
            .await;
        let now = Lookup::Members(vec![(ALICE, None), (BOB, None)]);
        assert_eq!(
            rig.retry(GROUP, "S1", BOB_DEVICE, Some(now.clone())).await,
            (vec![BOB_DEVICE.to_owned()], 1)
        );
        assert_eq!(
            rig.retry(GROUP, "S1", MALLORY_DEVICE, Some(now)).await,
            (vec![], 1)
        );
        // Fetched by the socket: the record is the server's list, so no lookup.
        let send = {
            let socket = rig.socket.clone();
            tokio::spawn(async move {
                socket
                    .relay_message(
                        GROUP,
                        text("fresh"),
                        RelayOptions {
                            message_id: Some("F1".into()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap()
            })
        };
        let query = rig.read_sent().await;
        assert_eq!(query.attrs["xmlns"], "w:g2", "{query:?}");
        rig.steps
            .send(Step::Push(group_result(
                &query,
                &Lookup::Members(vec![(ALICE, None)]),
            )))
            .unwrap();
        send.await.unwrap();
        assert_eq!(rig.read_sent().await.tag, "message");
        assert_eq!(rig.retry(GROUP, "F1", BOB_DEVICE, None).await, (vec![], 0));
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// After a restart nothing records who got a group message, so the server is
/// asked; a failed lookup refuses.
#[tokio::test]
async fn without_a_record_group_membership_is_asked_of_the_server() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start(&temp).await;
        rig.socket
            .message_retry_manager()
            .unwrap()
            .add_recent_message(GROUP, "OLD", text("before the restart"))
            .unwrap();
        let members = Lookup::Members(vec![(ALICE, Some(ALICE_PN))]);
        let memory = rig.sender_key_memory();
        assert_eq!(
            rig.retry(GROUP, "OLD", MALLORY_DEVICE, Some(members.clone()))
                .await,
            (vec![], 1)
        );
        assert_eq!(rig.sender_key_memory(), memory);
        assert_eq!(
            rig.retry(GROUP, "OLD", ALICE_DEVICE, Some(Lookup::Fails))
                .await,
            (vec![], 1)
        );
        assert_eq!(
            rig.retry(GROUP, "OLD", ALICE_PN_DEVICE, Some(members))
                .await,
            (vec![ALICE_PN_DEVICE.to_owned()], 1)
        );
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// A status goes again only to its audience and our own devices, and stays
/// cached for the rest of the audience.
#[tokio::test]
async fn a_status_retry_from_outside_its_audience_is_refused_and_the_status_kept() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start(&temp).await;
        let status = "status@broadcast";
        rig.send(
            status,
            "ST1",
            text("my status"),
            RelayOptions {
                status_jid_list: vec![ALICE.into(), CAROL.into(), DAVE_PN.into()],
                ..Default::default()
            },
        )
        .await;
        assert_eq!(
            rig.retry(status, "ST1", MALLORY_DEVICE, None).await,
            (vec![], 0)
        );
        assert!(rig.cached(status, "ST1"));
        // Carol has no devices, so only the list names her; Dave's hosted
        // device is named only by the fan-out.
        for device in [ALICE_DEVICE, CAROL_DEVICE, DAVE_HOSTED_DEVICE, ME_OTHER] {
            assert_eq!(
                rig.retry(status, "ST1", device, None).await,
                (vec![device.to_owned()], 0)
            );
            assert!(rig.cached(status, "ST1"), "{device}");
        }
        rig.stop().await;
    })
    .await
    .unwrap();
}

fn revoke(id: &str) -> proto::Message {
    proto::Message {
        protocol_message: Some(Box::new(proto::message::ProtocolMessage {
            r#type: Some(proto::message::protocol_message::Type::Revoke as i32),
            key: Some(proto::MessageKey {
                remote_jid: Some(GROUP.into()),
                id: Some(id.into()),
                from_me: Some(true),
                participant: None,
            }),
            ..Default::default()
        })),
        ..Default::default()
    }
}
fn status_reaction(participant: Option<&str>, from_me: bool) -> proto::Message {
    proto::Message {
        reaction_message: Some(proto::message::ReactionMessage {
            key: Some(proto::MessageKey {
                remote_jid: Some("status@broadcast".into()),
                id: Some("THEIR_STATUS".into()),
                participant: participant.map(Into::into),
                from_me: Some(from_me),
            }),
            text: Some("💚".into()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A status reaction goes only to the status poster and our own devices, even
/// with no record (loaded after a restart).
#[tokio::test]
async fn a_status_reaction_goes_again_only_to_the_poster() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start(&temp).await;
        let status = "status@broadcast";
        let manager = rig.socket.message_retry_manager().unwrap();
        manager
            .add_recent_message(status, "SR1", status_reaction(Some(ALICE), false))
            .unwrap();
        manager
            .add_recent_message(status, "SR2", status_reaction(None, true))
            .unwrap();
        assert_eq!(
            rig.retry(status, "SR1", MALLORY_DEVICE, None).await,
            (vec![], 0)
        );
        for device in [ALICE_PN_DEVICE, ME_OTHER] {
            assert_eq!(
                rig.retry(status, "SR1", device, None).await,
                (vec![device.to_owned()], 0)
            );
        }
        // A reaction to our own status: only our own devices.
        assert_eq!(
            rig.retry(status, "SR2", ALICE_DEVICE, None).await,
            (vec![], 0)
        );
        assert_eq!(
            rig.retry(status, "SR2", ME_OTHER, None).await,
            (vec![ME_OTHER.to_owned()], 0)
        );
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// Once a revoke is sent, a retry receipt can't get the revoked message back
/// (upstream 7.2.0, c10793fa).
#[tokio::test]
async fn a_revoked_message_is_not_resent() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start(&temp).await;
        rig.send(
            GROUP,
            "GONE1",
            text("oops"),
            with_metadata(&[(ALICE, None)]),
        )
        .await;
        assert!(rig.cached(GROUP, "GONE1"));
        rig.send(
            GROUP,
            "REV1",
            revoke("GONE1"),
            with_metadata(&[(ALICE, None)]),
        )
        .await;
        assert!(!rig.cached(GROUP, "GONE1"));
        assert_eq!(
            rig.retry(GROUP, "GONE1", ALICE_DEVICE, None).await,
            (vec![], 0)
        );
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// With no record (after a restart), a status or a direct message goes again
/// to whoever asks: nothing says who got it (upstream documents that an app
/// sending statuses to selected people should check in `get_message`).
#[tokio::test]
async fn without_a_record_a_status_or_direct_message_goes_again() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start(&temp).await;
        let manager = rig.socket.message_retry_manager().unwrap();
        manager
            .add_recent_message("status@broadcast", "OLDST", text("old status"))
            .unwrap();
        manager
            .add_recent_message(MALLORY, "OLDDM", text("old direct"))
            .unwrap();
        assert_eq!(
            rig.retry("status@broadcast", "OLDST", MALLORY_DEVICE, None)
                .await,
            (vec![MALLORY_DEVICE.to_owned()], 0)
        );
        assert_eq!(
            rig.retry(MALLORY, "OLDDM", MALLORY_DEVICE, None).await,
            (vec![MALLORY_DEVICE.to_owned()], 0)
        );
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// A revoke also drops who the message went to: an app store that still
/// returns it makes the socket ask the server again.
#[tokio::test]
async fn a_revoke_drops_the_record_of_its_recipients() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start_with(&temp, true).await;
        rig.send(
            GROUP,
            "GONE2",
            text("oops"),
            with_metadata(&[(ALICE, None)]),
        )
        .await;
        assert_eq!(
            rig.retry(GROUP, "GONE2", ALICE_DEVICE, None).await,
            (vec![ALICE_DEVICE.to_owned()], 0)
        );
        rig.send(
            GROUP,
            "REV2",
            revoke("GONE2"),
            with_metadata(&[(ALICE, None)]),
        )
        .await;
        let members = Lookup::Members(vec![(ALICE, None)]);
        assert_eq!(
            rig.retry(GROUP, "GONE2", ALICE_DEVICE, Some(members)).await,
            (vec![ALICE_DEVICE.to_owned()], 1)
        );
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// A 1:1 receipt names the device that asked; the message is cached under the
/// chat it was sent to, by LID or by phone number.
#[tokio::test]
async fn a_direct_message_goes_again_to_the_device_that_asked() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start(&temp).await;
        let manager = rig.socket.message_retry_manager().unwrap();
        manager
            .add_recent_message(ALICE, "DMLID", text("to the lid"))
            .unwrap();
        manager
            .add_recent_message(ALICE_PN, "DMPN", text("to the number"))
            .unwrap();
        assert_eq!(
            rig.retry(ALICE_DEVICE, "DMLID", ALICE_DEVICE, None).await,
            (vec![ALICE_DEVICE.to_owned()], 0)
        );
        assert_eq!(
            rig.retry(ALICE_DEVICE, "DMPN", ALICE_DEVICE, None).await,
            (vec![ALICE_DEVICE.to_owned()], 0)
        );
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// Someone else's device asking for a direct message finds nothing.
#[tokio::test]
async fn a_direct_message_is_not_found_for_another_account() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start(&temp).await;
        let manager = rig.socket.message_retry_manager().unwrap();
        manager
            .add_recent_message(ALICE, "DMONLY", text("for alice"))
            .unwrap();
        assert_eq!(
            rig.retry(MALLORY_DEVICE, "DMONLY", MALLORY_DEVICE, None)
                .await,
            (vec![], 0)
        );
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// Upstream master #3125: with a group reconnect scope, a later socket of the
/// same account still has a group message the earlier one sent, and resends
/// it only to a member, checked against the server's list since the later
/// socket has no record of who got it. Without the scope it has nothing.
#[tokio::test]
async fn a_group_message_kept_across_sockets_is_resent_only_to_members() {
    timeout(Duration::from_secs(20), async {
        let temp = tempfile::tempdir().unwrap();
        let scope = baileys_rs::retry::GroupReconnectScope::new();
        let first = Rig::start_scoped(&temp, false, Some(scope.clone())).await;
        first
            .send(
                GROUP,
                "G1",
                text("hello"),
                with_metadata(&[(ALICE, Some(ALICE_PN))]),
            )
            .await;
        first.stop().await;
        let second = Rig::start_scoped(&temp, false, Some(scope.clone())).await;
        assert!(second.cached(GROUP, "G1"));
        let members = || Some(Lookup::Members(vec![(ALICE, Some(ALICE_PN))]));
        assert_eq!(
            second.retry(GROUP, "G1", MALLORY_DEVICE, members()).await,
            (vec![], 1)
        );
        assert_eq!(
            second.retry(GROUP, "G1", ALICE_DEVICE, members()).await,
            (vec![ALICE_DEVICE.to_owned()], 1)
        );
        second.stop().await;
        let unscoped = Rig::start_scoped(&temp, false, None).await;
        assert!(!unscoped.cached(GROUP, "G1"));
        unscoped.stop().await;
    })
    .await
    .unwrap();
}

/// Upstream 53e1d2bc (with #3298):
/// the device that asked forgets the key only after the resends, so a member
/// listed as holding it still gets it with the resend; one not listed doesn't.
#[tokio::test]
async fn a_group_resend_carries_the_key_before_the_device_forgets_it() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start_full(&temp, false, None).await;
        rig.send(
            GROUP,
            "S1",
            text("first"),
            with_metadata(&[(ALICE, None), (BOB, None)]),
        )
        .await;
        assert_eq!(
            rig.sender_key_memory().unwrap().get(ALICE_DEVICE),
            Some(&true)
        );
        assert_eq!(
            rig.retry(GROUP, "S1", ALICE_DEVICE, None).await,
            (vec![ALICE_DEVICE.to_owned()], 0)
        );
        // forgotten after the resend, and still listed (upstream v7.4.0, f041281633)
        assert_eq!(
            rig.sender_key_memory().unwrap().get(ALICE_DEVICE),
            Some(&false)
        );
        // no longer a holder: a second request gets no key
        assert_eq!(
            rig.retry(GROUP, "S1", ALICE_DEVICE, None).await,
            (vec![ALICE_DEVICE.to_owned()], 0)
        );
        assert_eq!(*rig.distributions.lock().unwrap(), [true, false]);
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// Upstream master #3298: a key
/// made by a real send is the one replaced when a member leaves, and the next
/// send makes a new one and gives it to every member again.
#[tokio::test]
async fn a_departure_replaces_the_key_a_send_made() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start_full(&temp, false, None).await;
        let own_keys = |rig: &Rig| -> Vec<(String, Vec<u8>)> {
            let ids = rig
                .store
                .transaction(|tx| tx.key_ids(KeyCategory::SenderKey))
                .unwrap();
            let mut keys: Vec<_> = rig
                .store
                .get(KeyCategory::SenderKey, &ids)
                .unwrap()
                .into_iter()
                .filter(|(id, _)| id.starts_with(GROUP))
                .map(|(id, value)| match value {
                    KeyValue::SenderKey(bytes) => (id, bytes),
                    _ => panic!(),
                })
                .collect();
            keys.sort();
            keys
        };
        let members = [(ALICE, None), (BOB, None)];
        rig.socket
            .relay_message(
                GROUP,
                text("first"),
                RelayOptions {
                    message_id: Some("K1".into()),
                    ..with_metadata(&members)
                },
            )
            .await
            .unwrap();
        let first = loop {
            let sent = rig.read_sent().await;
            if sent.tag == "message" {
                break sent;
            }
        };
        assert!(first.child("participants").is_some(), "{first:?}");
        let made = own_keys(&rig);
        assert_eq!(made.len(), 1, "{made:?}");
        rig.socket
            .handle_notification(
                &BinaryNode::new("notification")
                    .attr("id", "N1")
                    .attr("type", "w:gp2")
                    .attr("from", GROUP)
                    .attr("t", "1700000000")
                    .attr("participant", ALICE)
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("remove").with_content(NodeContent::Children(vec![
                            BinaryNode::new("participant").attr("jid", BOB),
                        ])),
                    ])),
            )
            .await
            .unwrap();
        assert!(own_keys(&rig).is_empty());
        assert_eq!(rig.sender_key_memory(), None);
        rig.socket
            .relay_message(
                GROUP,
                text("second"),
                RelayOptions {
                    message_id: Some("K2".into()),
                    ..with_metadata(&[(ALICE, None)])
                },
            )
            .await
            .unwrap();
        let second = loop {
            let sent = rig.read_sent().await;
            if sent.tag == "message" {
                break sent;
            }
        };
        let keyed: Vec<_> = second
            .child("participants")
            .unwrap()
            .children("to")
            .map(|to| to.attrs["jid"].clone())
            .collect();
        assert!(keyed.contains(&ALICE_DEVICE.to_owned()), "{keyed:?}");
        let new = own_keys(&rig);
        assert_eq!(new.len(), 1);
        assert_eq!(new[0].0, made[0].0);
        assert_ne!(new[0].1, made[0].1);
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// Upstream master #3651: with the retry chat taken without its device and a
/// hosted domain as the plain one, a group message still goes again only to
/// someone it was meant for: a hosted device of a non-member is refused.
#[tokio::test]
async fn a_group_retry_from_a_non_members_hosted_device_is_refused() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start(&temp).await;
        rig.send(
            GROUP,
            "H1",
            text("hello"),
            with_metadata(&[(ALICE, Some(ALICE_PN)), (CAROL, Some(CAROL_PN))]),
        )
        .await;
        let members = Lookup::Members(vec![(ALICE, Some(ALICE_PN))]);
        assert_eq!(
            rig.retry(GROUP, "H1", "777:99@hosted.lid", Some(members))
                .await,
            (vec![], 1)
        );
        // A member's own device still gets it.
        let (resent, _) = rig.retry(GROUP, "H1", ALICE_DEVICE, None).await;
        assert_eq!(resent, vec![ALICE_DEVICE.to_owned()]);
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// Our own sender key for `GROUP`, as (id, bytes).
fn own_group_keys(rig: &Rig) -> Vec<(String, Vec<u8>)> {
    let ids = rig
        .store
        .transaction(|tx| tx.key_ids(KeyCategory::SenderKey))
        .unwrap();
    let mut keys: Vec<_> = rig
        .store
        .get(KeyCategory::SenderKey, &ids)
        .unwrap()
        .into_iter()
        .filter(|(id, _)| id.starts_with(GROUP))
        .map(|(id, value)| match value {
            KeyValue::SenderKey(bytes) => (id, bytes),
            _ => panic!(),
        })
        .collect();
    keys.sort();
    keys
}

/// The key id and signing key of each stored key: the chain moves on with
/// every message, the key stays the same.
fn own_group_key_ids(rig: &Rig) -> Vec<(String, serde_json::Value)> {
    own_group_keys(rig)
        .into_iter()
        .map(|(id, bytes)| {
            let states: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            let state = states.as_array().unwrap().last().unwrap().clone();
            (
                id,
                serde_json::json!([state["senderKeyId"], state["senderSigningKey"]["public"]]),
            )
        })
        .collect()
}

/// Sends `id` to the group and returns the devices given the key with it.
async fn send_and_read(rig: &Rig, id: &str, members: &[(&str, Option<&str>)]) -> Vec<String> {
    rig.socket
        .relay_message(
            GROUP,
            text(id),
            RelayOptions {
                message_id: Some(id.into()),
                ..with_metadata(members)
            },
        )
        .await
        .unwrap();
    let sent = loop {
        let sent = rig.read_sent().await;
        if sent.tag == "message" {
            break sent;
        }
    };
    let mut keyed: Vec<_> = sent
        .child("participants")
        .map(|p| p.children("to").map(|to| to.attrs["jid"].clone()).collect())
        .unwrap_or_default();
    keyed.sort();
    keyed
}

/// Upstream v7.4.0 (f041281633, group-sender-key-rotation.test.ts:1070-1089
/// "makes a new key when the member leaves", retry-budget.test.ts:290-295):
/// a device that asked for a message again stays listed with `false`, so
/// when it then leaves, the key is replaced. Before, it was dropped from the
/// memory and kept reading later messages with the old key.
#[tokio::test]
async fn a_device_that_asked_again_and_then_leaves_replaces_the_key() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start_full(&temp, false, None).await;
        let members = [(ALICE, None), (BOB, None)];
        send_and_read(&rig, "AG1", &members).await;
        let first = own_group_key_ids(&rig);
        assert_eq!(first.len(), 1);
        rig.retry(GROUP, "AG1", ALICE_DEVICE, None).await;
        let memory = rig.sender_key_memory().unwrap();
        assert_eq!(memory.get(ALICE_DEVICE), Some(&false), "{memory:?}");
        assert_eq!(memory.get(BOB_DEVICE), Some(&true), "{memory:?}");
        // asking again changes nothing (upstream's "saves only what changes")
        rig.retry(GROUP, "AG1", ALICE_DEVICE, None).await;
        assert_eq!(rig.sender_key_memory().unwrap(), memory);
        rig.socket
            .handle_notification(
                &BinaryNode::new("notification")
                    .attr("id", "AGN")
                    .attr("type", "w:gp2")
                    .attr("from", GROUP)
                    .attr("t", "1700000000")
                    .attr("participant", ALICE)
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("leave").with_content(NodeContent::Children(vec![
                            BinaryNode::new("participant").attr("jid", ALICE),
                        ])),
                    ])),
            )
            .await
            .unwrap();
        assert!(own_group_keys(&rig).is_empty());
        assert_eq!(rig.sender_key_memory(), None);
        let keyed = send_and_read(&rig, "AG2", &[(BOB, None)]).await;
        assert_eq!(keyed, [BOB_DEVICE]);
        let second = own_group_key_ids(&rig);
        assert_eq!(second.len(), 1);
        assert_ne!(second[0].1, first[0].1);
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// Upstream v7.4.0 (group-sender-key-rotation.test.ts:1091-1104 "keeps the
/// key while nobody leaves"): the next message gives the device the same
/// key again, and it counts as a holder again.
#[tokio::test]
async fn a_device_that_asked_again_gets_the_same_key_with_the_next_message() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start_full(&temp, false, None).await;
        let members = [(ALICE, None), (BOB, None)];
        send_and_read(&rig, "KP1", &members).await;
        let first = own_group_key_ids(&rig);
        rig.retry(GROUP, "KP1", ALICE_DEVICE, None).await;
        assert_eq!(send_and_read(&rig, "KP2", &members).await, [ALICE_DEVICE]);
        assert_eq!(own_group_key_ids(&rig), first);
        let memory = rig.sender_key_memory().unwrap();
        assert!(memory.values().all(|has| *has), "{memory:?}");
        assert_eq!(memory.get(ALICE_DEVICE), Some(&true));
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// Upstream v7.4.0 (retry-budget.test.ts:316-321 "is forgotten for everyone
/// when the device cannot be matched"): everyone stays listed with `false`,
/// where before the memory was deleted, so a later departure still replaces
/// the key (group-sender-key-rotation.test.ts:1143-1157).
#[tokio::test]
async fn an_unmatched_device_lists_everyone_as_getting_the_key_again() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start_full(&temp, false, None).await;
        let members = [(ALICE, Some(ALICE_PN)), (CAROL, Some(CAROL_PN))];
        send_and_read(&rig, "EV1", &members).await;
        let before = rig.sender_key_memory().unwrap();
        assert!(
            !before.is_empty() && before.values().all(|has| *has),
            "{before:?}"
        );
        rig.retry(GROUP, "EV1", CAROL_PN_DEVICE, None).await;
        let after = rig.sender_key_memory().unwrap();
        assert_eq!(
            after.keys().collect::<Vec<_>>(),
            before.keys().collect::<Vec<_>>()
        );
        assert!(after.values().all(|has| !*has), "{after:?}");
        rig.stop().await;
    })
    .await
    .unwrap();
}

/// Upstream v7.4.0 (retry-budget.test.ts:312-314 "stays as it is when the
/// device was not in it"): a device we can match but that isn't listed
/// changes nothing; it gets the key with the next message anyway.
#[tokio::test]
async fn a_matched_device_that_is_not_listed_changes_nothing() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let rig = Rig::start_full(&temp, false, None).await;
        send_and_read(&rig, "NL1", &[(ALICE, None), (BOB, None)]).await;
        let only_bob: BTreeMap<String, bool> = [(BOB_DEVICE.to_owned(), true)].into();
        rig.store
            .set(&[KeyMutation::put(
                GROUP,
                KeyValue::SenderKeyMemory(only_bob.clone()),
            )])
            .unwrap();
        rig.retry(GROUP, "NL1", ALICE_DEVICE, None).await;
        assert_eq!(rig.sender_key_memory(), Some(only_bob));
        rig.stop().await;
    })
    .await
    .unwrap();
}
