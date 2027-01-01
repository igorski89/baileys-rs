//! Upstream master #3298 (with 53e1d2bc): our group sender key is replaced when
//! a member who holds it leaves or is removed, removes a device, reinstalls
//! WhatsApp or changes their number.
#![allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    signal::{SenderKeyName, mapping::Store},
    socket::{Config, Socket},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};

const ME_LID: &str = "100000000000001:1@lid";
const ME_PN: &str = "15550000001:1@s.whatsapp.net";

type Answer = std::sync::Arc<dyn Fn(&BinaryNode) -> Option<BinaryNode> + Send + Sync>;

struct Harness {
    socket: Socket,
    server: tokio::task::JoinHandle<()>,
    auth: SqliteAuthStore,
    _temp: tempfile::TempDir,
}
impl Harness {
    /// A logged-in socket whose server answers every IQ with a 500.
    async fn new(devices: Option<baileys_rs::devices::ExternalStore>) -> Self {
        Self::with_answers(devices, None).await
    }
    /// As [`Self::new`], with `answer` replying to the IQs it knows.
    async fn with_answers(
        devices: Option<baileys_rs::devices::ExternalStore>,
        answer: Option<Answer>,
    ) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let auth = SqliteAuthStore::open(temp.path()).unwrap();
        let mut creds = auth.load_credentials().unwrap();
        creds.me = Some(Contact {
            id: ME_PN.into(),
            lid: Some(ME_LID.into()),
            name: Some("Test User".into()),
            ..Default::default()
        });
        auth.save_credentials(&creds).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = Config {
            fire_init_queries: false,
            announce_presence_on_connect: false,
            url: format!("ws://{}", listener.local_addr().unwrap()),
            noise: baileys_rs::noise::Config {
                certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
                ..Default::default()
            },
            initialize_session: false,
            query_timeout: Duration::from_secs(2),
            ..Default::default()
        };
        if let Some(devices) = devices {
            config.devices.store = Some(devices);
        }
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", ME_LID))
                .await;
            loop {
                let node = tokio::select! {
                    node = peer.read() => node,
                };
                if node.tag == "iq" {
                    if let Some(reply) = answer.as_ref().and_then(|answer| answer(&node)) {
                        peer.send(reply).await;
                        continue;
                    }
                    peer.send(
                        BinaryNode::new("iq")
                            .attr("id", &node.attrs["id"])
                            .attr("type", "error")
                            .with_content(NodeContent::Children(vec![
                                BinaryNode::new("error").attr("code", "500"),
                            ])),
                    )
                    .await;
                }
            }
        });
        let (socket, _) = Socket::connect(config, auth.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        Self {
            socket,
            server,
            auth,
            _temp: temp,
        }
    }
    /// A group whose memory lists `holders`, with our own key under both addresses.
    fn group(&self, group: &str, holders: &[&str]) {
        let mut mutations = vec![KeyMutation::put(
            group,
            KeyValue::SenderKeyMemory(holders.iter().map(|j| (j.to_string(), true)).collect()),
        )];
        for own in [ME_LID, ME_PN] {
            mutations.push(KeyMutation::put(
                SenderKeyName::new(group, own).unwrap().to_string(),
                KeyValue::SenderKey(b"own".to_vec()),
            ));
        }
        self.auth.set(&mutations).unwrap();
    }
    /// Whether the group still has its memory and our own keys.
    fn kept(&self, group: &str) -> bool {
        let memory = self
            .auth
            .get(KeyCategory::SenderKeyMemory, &[group.into()])
            .unwrap()
            .contains_key(group);
        let own: Vec<String> = [ME_LID, ME_PN]
            .iter()
            .map(|own| SenderKeyName::new(group, own).unwrap().to_string())
            .collect();
        let keys = self.auth.get(KeyCategory::SenderKey, &own).unwrap().len();
        assert_eq!(
            memory,
            keys == 2,
            "{group}: memory {memory}, own keys {keys}"
        );
        memory
    }
    fn memory(&self, group: &str) -> Vec<String> {
        match self
            .auth
            .get(KeyCategory::SenderKeyMemory, &[group.into()])
            .unwrap()
            .remove(group)
        {
            Some(KeyValue::SenderKeyMemory(memory)) => memory.into_keys().collect(),
            _ => vec![],
        }
    }
    async fn notify(&self, node: BinaryNode) {
        self.socket.handle_notification(&node).await.unwrap();
    }
    async fn end(self) {
        self.socket.close().await.unwrap();
        self.server.abort();
    }
}
fn gp2(group: &str, child: BinaryNode) -> BinaryNode {
    BinaryNode::new("notification")
        .attr("id", "N1")
        .attr("type", "w:gp2")
        .attr("from", group)
        .attr("t", "1700000000")
        .attr("participant", "905@lid")
        .with_content(NodeContent::Children(vec![child]))
}
fn participants(tag: &str, list: &[(&str, &str)]) -> BinaryNode {
    BinaryNode::new(tag).with_content(NodeContent::Children(
        list.iter()
            .map(|(name, jid)| BinaryNode::new("participant").attr(*name, *jid))
            .collect(),
    ))
}
fn pair(auth: &SqliteAuthStore, lid: &str, pn: &str) {
    Store::new(auth.clone())
        .store_mappings(&[baileys_rs::signal::mapping::Mapping {
            lid: lid.into(),
            pn: pn.into(),
        }])
        .unwrap();
}

#[tokio::test]
async fn a_member_who_leaves_takes_our_key_with_them() {
    timeout(Duration::from_secs(10), async {
        {
            let t = Harness::new(None).await;
            t.group("1@g.us", &["800:1@lid", "801:2@lid"]);
            t.group("2@g.us", &["800:1@lid"]);
            t.group("3@g.us", &["801:2@lid"]);
            t.group("4@g.us", &["801:2@lid"]);
            // removed by its LID: only that group's key goes
            t.notify(gp2("1@g.us", participants("remove", &[("jid", "800@lid")])))
                .await;
            assert!(!t.kept("1@g.us"));
            assert!(t.kept("2@g.us"));
            // left, named by its number only, with a known pair
            pair(&t.auth, "801@lid", "15551@s.whatsapp.net");
            t.notify(gp2(
                "3@g.us",
                participants("leave", &[("phone_number", "15551@s.whatsapp.net")]),
            ))
            .await;
            assert!(!t.kept("3@g.us"));
            // a member who doesn't hold the key changes nothing
            t.notify(gp2("4@g.us", participants("remove", &[("jid", "999@lid")])))
                .await;
            assert!(t.kept("4@g.us"));
            // named by its number with its LID beside it, and no pair stored
            t.group("5@g.us", &["802:1@lid"]);
            t.notify(gp2(
                "5@g.us",
                BinaryNode::new("remove").with_content(NodeContent::Children(vec![
                    BinaryNode::new("participant")
                        .attr("jid", "15552@s.whatsapp.net")
                        .attr("lid", "802@lid"),
                ])),
            ))
            .await;
            assert!(!t.kept("5@g.us"));
            // a device listed with `false` counts: it asked for a message
            // again and may have the key all the same (upstream v7.4.0,
            // f041281633; before, it didn't count)
            t.auth
                .set(&[KeyMutation::put(
                    "6@g.us",
                    KeyValue::SenderKeyMemory([("803:1@lid".to_string(), false)].into()),
                )])
                .unwrap();
            t.notify(gp2("6@g.us", participants("remove", &[("jid", "803@lid")])))
                .await;
            assert!(t.memory("6@g.us").is_empty(), "{:?}", t.memory("6@g.us"));
            t.end().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_leave_without_a_list_and_our_own_leave_and_a_number_change() {
    timeout(Duration::from_secs(10), async {
        let t = Harness::new(None).await;
        t.group("1@g.us", &["800:1@lid"]);
        t.group("2@g.us", &["900:1@lid"]);
        t.group("3@g.us", &["900:1@lid"]);
        // no <participant>: the notification's own participant left
        let mut node = gp2("1@g.us", BinaryNode::new("leave"));
        node.attrs.insert("participant".into(), "800@lid".into());
        t.notify(node).await;
        assert!(!t.kept("1@g.us"));
        // we left: a new key when we are back, though nobody else left
        t.notify(gp2("2@g.us", participants("remove", &[("jid", ME_LID)])))
            .await;
        assert!(!t.kept("2@g.us"));
        // a member changed their number
        t.notify(gp2("3@g.us", BinaryNode::new("modify"))).await;
        assert!(!t.kept("3@g.us"));
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_removed_device_replaces_the_key_only_where_that_device_has_it() {
    timeout(Duration::from_secs(10), async {
        let t = Harness::new(None).await;
        t.group("1@g.us", &["800:1@lid"]);
        t.group("2@g.us", &["800:2@lid"]);
        t.group("3@g.us", &["801:1@lid"]);
        t.notify(
            BinaryNode::new("notification")
                .attr("id", "D1")
                .attr("type", "devices")
                .attr("from", "800@lid")
                .attr("t", "1700000000")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("remove").with_content(NodeContent::Children(vec![
                        BinaryNode::new("device").attr("jid", "800:1@lid"),
                    ])),
                ])),
        )
        .await;
        assert!(!t.kept("1@g.us"));
        assert!(t.kept("2@g.us"));
        assert!(t.kept("3@g.us"));
        t.end().await;
    })
    .await
    .unwrap();
}

fn identity(from: &str, offline: bool) -> BinaryNode {
    let mut node = BinaryNode::new("notification")
        .attr("id", "I1")
        .attr("type", "encrypt")
        .attr("from", from)
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![BinaryNode::new("identity")]));
    if offline {
        node.attrs.insert("offline".into(), "1".into());
    }
    node
}

#[tokio::test]
async fn a_reinstall_replaces_the_key_and_offline_forgets_the_session() {
    timeout(Duration::from_secs(10), async {
        // online: every device of the user
        let t = Harness::new(None).await;
        t.group("1@g.us", &["800:1@lid"]);
        t.group("2@g.us", &["800@lid"]);
        t.group("3@g.us", &["801@lid"]);
        t.notify(identity("800@lid", false)).await;
        assert!(!t.kept("1@g.us"));
        assert!(!t.kept("2@g.us"));
        assert!(t.kept("3@g.us"));
        t.end().await;
        // offline: the primary device only, and its session goes
        let t = Harness::new(None).await;
        t.group("1@g.us", &["800:1@lid"]);
        t.group("2@g.us", &["800@lid"]);
        t.auth
            .set(&[KeyMutation::put(
                "800_1.0",
                KeyValue::Session(serde_json::json!({"_sessions": {}, "version": "v1"})),
            )])
            .unwrap();
        t.notify(identity("800@lid", true)).await;
        assert!(t.kept("1@g.us"));
        assert!(!t.kept("2@g.us"));
        assert!(
            t.auth
                .get(KeyCategory::Session, &["800_1.0".into()])
                .unwrap()
                .is_empty()
        );
        t.end().await;
    })
    .await
    .unwrap();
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

fn metadata(group: &str, members: &[&str]) -> baileys_rs::groups::Metadata {
    metadata_of(group, members, false)
}
fn metadata_of(
    group: &str,
    members: &[&str],
    community_announce: bool,
) -> baileys_rs::groups::Metadata {
    let mut children: Vec<BinaryNode> = members
        .iter()
        .map(|m| BinaryNode::new("participant").attr("jid", *m))
        .collect();
    if community_announce {
        children.push(BinaryNode::new("default_sub_group"));
    }
    let node = BinaryNode::new("iq")
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("group")
                .attr("id", group.trim_end_matches("@g.us"))
                .attr("subject", "g")
                .attr("addressing_mode", "lid")
                .attr("creation", "0")
                .attr("s_t", "0")
                .with_content(NodeContent::Children(children)),
        ]));
    baileys_rs::groups::extract_metadata(&node).unwrap()
}

/// A send whose session fetch fails: what matters is what it did to the key first.
async fn try_send(t: &Harness, group: &str, members: &[&str]) {
    let mut options = baileys_rs::socket::RelayOptions {
        message_id: Some("SEND".into()),
        ..Default::default()
    };
    options.cached_group_metadata = Some(metadata(group, members));
    let _ = t
        .socket
        .relay_message(
            group,
            baileys_rs::proto::Message {
                conversation: Some("hi".into()),
                ..Default::default()
            },
            options,
        )
        .await;
}

#[tokio::test]
async fn a_change_of_a_user_known_by_one_address_is_checked_by_the_next_send() {
    timeout(Duration::from_secs(10), async {
        let device = |jid: &str| {
            baileys_rs::devices::Device::from(baileys_rs::jid::Jid::parse(jid).unwrap())
        };
        let devices = baileys_rs::devices::ExternalStore::new(FixedDevices(
            [("800@lid".to_owned(), vec![device("800:1@lid")])].into(),
        ));
        let t = Harness::new(Some(devices)).await;
        t.group("1@g.us", &["800:1@lid"]);
        // the memory lists the LID, the notice names the number, and no pair is known yet
        t.notify(
            BinaryNode::new("notification")
                .attr("id", "D1")
                .attr("type", "devices")
                .attr("from", "15551@s.whatsapp.net")
                .attr("t", "1700000000")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("remove").with_content(NodeContent::Children(vec![
                        BinaryNode::new("device").attr("jid", "15551:1@s.whatsapp.net"),
                    ])),
                ])),
        )
        .await;
        assert!(t.kept("1@g.us"));
        pair(&t.auth, "800@lid", "15551@s.whatsapp.net");
        try_send(&t, "1@g.us", &["800@lid"]).await;
        assert!(!t.kept("1@g.us"), "{:?}", t.memory("1@g.us"));
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_departure_known_by_one_address_is_checked_by_the_next_send() {
    timeout(Duration::from_secs(10), async {
        let t = Harness::new(None).await;
        t.group("1@g.us", &["800:1@lid"]);
        t.notify(gp2(
            "1@g.us",
            participants("leave", &[("phone_number", "15551@s.whatsapp.net")]),
        ))
        .await;
        assert!(t.kept("1@g.us"));
        // still unknown at a first send: kept, and still waiting
        try_send(&t, "1@g.us", &["801@lid"]).await;
        assert!(t.kept("1@g.us"));
        pair(&t.auth, "800@lid", "15551@s.whatsapp.net");
        try_send(&t, "1@g.us", &["801@lid"]).await;
        assert!(!t.kept("1@g.us"), "{:?}", t.memory("1@g.us"));
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_send_without_a_change_keeps_the_key() {
    timeout(Duration::from_secs(10), async {
        let t = Harness::new(None).await;
        t.group("1@g.us", &["800:1@lid"]);
        t.group("2@g.us", &["801:1@lid"]);
        // a change elsewhere: this group's memory doesn't hold the user
        t.notify(identity("801@lid", false)).await;
        assert!(!t.kept("2@g.us"));
        try_send(&t, "1@g.us", &["800@lid"]).await;
        assert!(t.kept("1@g.us"));
        t.end().await;
    })
    .await
    .unwrap();
}

/// In a community announcement group (known from the last send) a departure
/// only forgets the members who left, as upstream's `forgetNow`.
#[tokio::test]
async fn a_community_announcement_group_only_forgets_who_left() {
    timeout(Duration::from_secs(10), async {
        let t = Harness::new(None).await;
        t.group("1@g.us", &["800:1@lid", "801:1@lid"]);
        let mut options = baileys_rs::socket::RelayOptions {
            message_id: Some("SEND".into()),
            ..Default::default()
        };
        options.cached_group_metadata = Some(metadata_of("1@g.us", &["800@lid", "801@lid"], true));
        let _ = t
            .socket
            .relay_message(
                "1@g.us",
                baileys_rs::proto::Message {
                    conversation: Some("hi".into()),
                    ..Default::default()
                },
                options,
            )
            .await;
        t.notify(gp2("1@g.us", participants("remove", &[("jid", "801@lid")])))
            .await;
        assert!(t.kept("1@g.us"));
        assert_eq!(t.memory("1@g.us"), ["800:1@lid"]);
        t.end().await;
    })
    .await
    .unwrap();
}

/// The server's answer to a pre-key fetch for `jid`, from `creds`.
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

/// Upstream master #3298 (`messages-recv.ts:2083-2086`): after an online
/// identity change refreshed the session, the key goes again from groups
/// where the user got it in the meantime, as a message sent before the
/// refresh gave the new key to the old session.
#[tokio::test]
async fn a_refreshed_session_replaces_the_key_again() {
    timeout(Duration::from_secs(10), async {
        let contact = baileys_rs::auth::Credentials::generate().unwrap();
        let holder: std::sync::Arc<std::sync::Mutex<Option<SqliteAuthStore>>> = Default::default();
        let refreshing = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let answer: Answer = {
            let holder = holder.clone();
            let refreshing = refreshing.clone();
            std::sync::Arc::new(move |node: &BinaryNode| {
                (node.attrs.get("xmlns").map(String::as_str) == Some("encrypt")
                    && node.child("key").is_some())
                .then(|| {
                    // a send that raced the refresh gave the key to the old session
                    if refreshing.load(std::sync::atomic::Ordering::SeqCst)
                        && let Some(auth) = holder.lock().unwrap().as_ref()
                    {
                        auth.set(&[KeyMutation::put(
                            "1@g.us",
                            KeyValue::SenderKeyMemory([("800@lid".to_string(), true)].into()),
                        )])
                        .unwrap();
                    }
                    bundle_reply(node, &contact, "800@lid")
                })
            })
        };
        let t = Harness::with_answers(None, Some(answer)).await;
        *holder.lock().unwrap() = Some(t.auth.clone());
        // a session to refresh
        assert!(
            t.socket
                .assert_sessions(&["800@lid".into()], true)
                .await
                .unwrap()
        );
        assert!(
            !t.auth
                .get(KeyCategory::Session, &["800_1.0".into()])
                .unwrap()
                .is_empty()
        );
        t.group("1@g.us", &["800@lid"]);
        refreshing.store(true, std::sync::atomic::Ordering::SeqCst);
        t.notify(identity("800@lid", false)).await;
        assert!(!t.kept("1@g.us"), "{:?}", t.memory("1@g.us"));
        t.end().await;
    })
    .await
    .unwrap();
}

/// A rotation that fails to save leaves the group to the next send, which
/// replaces the key first (upstream master #3298's `unsaved`).
#[tokio::test]
async fn a_failed_rotation_is_done_by_the_next_send() {
    timeout(Duration::from_secs(10), async {
        let t = Harness::new(None).await;
        t.group("1@g.us", &["800:1@lid"]);
        let database = rusqlite::Connection::open(t.auth.path().unwrap()).unwrap();
        for event in ["INSERT", "UPDATE", "DELETE"] {
            let row = if event == "INSERT" { "NEW" } else { "OLD" };
            database
                .execute_batch(&format!(
                    "CREATE TRIGGER no_sender_keys_{event} BEFORE {event} ON signal_keys \
                     WHEN {row}.category IN ('sender-key-memory', 'sender-key') \
                     BEGIN SELECT RAISE(ABORT, 'full'); END;"
                ))
                .unwrap();
        }
        t.notify(gp2("1@g.us", participants("remove", &[("jid", "800@lid")])))
            .await;
        assert!(t.kept("1@g.us"));
        for event in ["INSERT", "UPDATE", "DELETE"] {
            database
                .execute_batch(&format!("DROP TRIGGER no_sender_keys_{event};"))
                .unwrap();
        }
        try_send(&t, "1@g.us", &["801@lid"]).await;
        assert!(!t.kept("1@g.us"), "{:?}", t.memory("1@g.us"));
        t.end().await;
    })
    .await
    .unwrap();
}

/// Upstream master #3298 replaces the key per child before it handles one,
/// so a `w:gp2` notification whose other child fails to parse still does.
#[tokio::test]
async fn a_notification_that_fails_to_parse_still_replaces_the_key() {
    timeout(Duration::from_secs(10), async {
        {
            let t = Harness::new(None).await;
            t.group("1@g.us", &["800:1@lid"]);
            let node = BinaryNode::new("notification")
                .attr("id", "G1")
                .attr("type", "w:gp2")
                .attr("from", "1@g.us")
                .attr("participant", "900@lid")
                .attr("t", "1700000000")
                .with_content(NodeContent::Children(vec![
                    // a create without its group: an error
                    BinaryNode::new("create"),
                    participants("remove", &[("jid", "800@lid")]),
                ]));
            // Upstream v7.4.0 (#3395): the malformed action is logged and its
            // sibling still runs.
            let steps = baileys_rs::notifications::process(&node, ME_PN, None)
                .unwrap()
                .steps;
            assert!(steps.iter().any(|s| matches!(
                s,
                baileys_rs::notifications::Step::Failed { tag, .. } if tag == "create"
            )));
            let _ = t.socket.handle_notification(&node).await;
            assert!(!t.kept("1@g.us"));
            t.end().await;
        }
    })
    .await
    .unwrap();
}

/// Upstream v7.4.0 (e639c90a54, `rotateForParticipants`' `isUnsure`): a
/// member who leaves, named by a number whose saved rows disagree, may hold
/// the key under an address we don't know, so it is replaced. A confirmed
/// pair that doesn't hold the key still keeps it.
#[tokio::test]
async fn a_departure_with_conflicting_rows_replaces_the_key() {
    timeout(Duration::from_secs(10), async {
        let t = Harness::new(None).await;
        t.group("7@g.us", &["810:1@lid"]);
        t.group("8@g.us", &["810:1@lid"]);
        t.auth
            .set(&[
                KeyMutation::put("15557", KeyValue::LidMapping("811".into())),
                KeyMutation::put("811_reverse", KeyValue::LidMapping("15558".into())),
            ])
            .unwrap();
        pair(&t.auth, "812@lid", "15559@s.whatsapp.net");
        t.notify(gp2(
            "7@g.us",
            participants("remove", &[("phone_number", "15557@s.whatsapp.net")]),
        ))
        .await;
        assert!(!t.kept("7@g.us"));
        t.notify(gp2(
            "8@g.us",
            participants("remove", &[("phone_number", "15559@s.whatsapp.net")]),
        ))
        .await;
        assert!(t.kept("8@g.us"));
        t.end().await;
    })
    .await
    .unwrap();
}

fn device_removed(from: &str, device: &str) -> BinaryNode {
    BinaryNode::new("notification")
        .attr("id", "D9")
        .attr("type", "devices")
        .attr("from", from)
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("remove").with_content(NodeContent::Children(vec![
                BinaryNode::new("device").attr("jid", device),
            ])),
        ]))
}

/// Upstream v7.4.0 (557878e85b, `rotateForUser`'s `lastDroppedChange`): a
/// device change of a member whose saved rows disagree may concern a group
/// that lists them under an address we don't know, so each group's next
/// send replaces the key. Without the conflict, an unknown member's change
/// keeps it.
#[tokio::test]
async fn a_change_of_a_member_with_conflicting_rows_replaces_every_key() {
    timeout(Duration::from_secs(10), async {
        {
            let t = Harness::new(None).await;
            t.group("9@g.us", &["830:1@lid"]);
            t.auth
                .set(&[
                    KeyMutation::put("820_reverse", KeyValue::LidMapping("15560".into())),
                    KeyMutation::put("15560", KeyValue::LidMapping("821".into())),
                ])
                .unwrap();
            t.notify(device_removed("820@lid", "820:1@lid")).await;
            assert!(t.kept("9@g.us"));
            try_send(&t, "9@g.us", &["830@lid"]).await;
            assert!(!t.kept("9@g.us"), "{:?}", t.memory("9@g.us"));
            t.end().await;
        }
        {
            let t = Harness::new(None).await;
            t.group("9@g.us", &["830:1@lid"]);
            t.notify(device_removed("822@lid", "822:1@lid")).await;
            try_send(&t, "9@g.us", &["830@lid"]).await;
            assert!(t.kept("9@g.us"), "{:?}", t.memory("9@g.us"));
            t.end().await;
        }
    })
    .await
    .unwrap();
}
