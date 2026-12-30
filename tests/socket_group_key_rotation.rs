//! Upstream master #3298 (with 53e1d2bc), behind
//! `Config::rotate_group_sender_keys`: our group sender key is replaced when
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

struct Harness {
    socket: Socket,
    server: tokio::task::JoinHandle<()>,
    auth: SqliteAuthStore,
    _temp: tempfile::TempDir,
}
impl Harness {
    /// A logged-in socket whose server answers every IQ with a 500.
    async fn new(rotate: bool, devices: Option<baileys_rs::devices::ExternalStore>) -> Self {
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
            rotate_group_sender_keys: rotate,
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
        for rotate in [false, true] {
            let t = Harness::new(rotate, None).await;
            t.group("1@g.us", &["800:1@lid", "801:2@lid"]);
            t.group("2@g.us", &["800:1@lid"]);
            t.group("3@g.us", &["801:2@lid"]);
            t.group("4@g.us", &["801:2@lid"]);
            // removed by its LID: only that group's key goes
            t.notify(gp2("1@g.us", participants("remove", &[("jid", "800@lid")])))
                .await;
            assert_eq!(t.kept("1@g.us"), !rotate);
            assert!(t.kept("2@g.us"));
            // left, named by its number only, with a known pair
            pair(&t.auth, "801@lid", "15551@s.whatsapp.net");
            t.notify(gp2(
                "3@g.us",
                participants("leave", &[("phone_number", "15551@s.whatsapp.net")]),
            ))
            .await;
            assert_eq!(t.kept("3@g.us"), !rotate);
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
            assert_eq!(t.kept("5@g.us"), !rotate);
            // a device listed as not holding the key doesn't count
            t.auth
                .set(&[KeyMutation::put(
                    "6@g.us",
                    KeyValue::SenderKeyMemory([("803:1@lid".to_string(), false)].into()),
                )])
                .unwrap();
            t.notify(gp2("6@g.us", participants("remove", &[("jid", "803@lid")])))
                .await;
            assert_eq!(t.memory("6@g.us"), ["803:1@lid"]);
            t.end().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_leave_without_a_list_and_our_own_leave_and_a_number_change() {
    timeout(Duration::from_secs(10), async {
        let t = Harness::new(true, None).await;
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
        let t = Harness::new(true, None).await;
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
        let t = Harness::new(true, None).await;
        t.group("1@g.us", &["800:1@lid"]);
        t.group("2@g.us", &["800@lid"]);
        t.group("3@g.us", &["801@lid"]);
        t.notify(identity("800@lid", false)).await;
        assert!(!t.kept("1@g.us"));
        assert!(!t.kept("2@g.us"));
        assert!(t.kept("3@g.us"));
        t.end().await;
        // offline: the primary device only, and its session goes
        let t = Harness::new(true, None).await;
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
        // with the flag off nothing changes, and the session stays
        let t = Harness::new(false, None).await;
        t.group("2@g.us", &["800@lid"]);
        t.auth
            .set(&[KeyMutation::put(
                "800_1.0",
                KeyValue::Session(serde_json::json!({"_sessions": {}, "version": "v1"})),
            )])
            .unwrap();
        t.notify(identity("800@lid", true)).await;
        assert!(t.kept("2@g.us"));
        assert_eq!(
            t.auth
                .get(KeyCategory::Session, &["800_1.0".into()])
                .unwrap()
                .len(),
            1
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
        let t = Harness::new(true, Some(devices)).await;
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
        let t = Harness::new(true, None).await;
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
        let t = Harness::new(true, None).await;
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
        let t = Harness::new(true, None).await;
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
