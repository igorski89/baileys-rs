//! Upstream master #3284: LID-PN pairs are learned from group metadata,
//! participant results, `w:gp2` and `devices` notifications, each new
//! contact's session moved to its LID first.
#![allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    groups::ParticipantAction,
    signal::mapping::Store,
    socket::{Config, Event, Socket},
};
use serde_json::{Value, json};
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    sync::{broadcast::Receiver, mpsc},
    time::{Duration, timeout},
};

const ME_LID: &str = "100000000000001:1@lid";
type Reply = Box<dyn FnOnce(&BinaryNode) -> BinaryNode + Send>;

struct Harness {
    socket: Socket,
    events: Receiver<Event>,
    server: tokio::task::JoinHandle<()>,
    auth: SqliteAuthStore,
    requests: mpsc::UnboundedReceiver<BinaryNode>,
    _temp: tempfile::TempDir,
    /// `lid-mapping.update` as upstream's JSON.
    contacts: Vec<(&'static str, Value)>,
}
impl Harness {
    /// A logged-in socket whose server answers its IQs with `replies`, in order.
    async fn new(replies: Vec<Reply>) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let auth = SqliteAuthStore::open(temp.path()).unwrap();
        let mut creds = auth.load_credentials().unwrap();
        creds.me = Some(Contact {
            id: "15550000001:1@s.whatsapp.net".into(),
            lid: Some(ME_LID.into()),
            name: Some("Test User".into()),
            ..Default::default()
        });
        auth.save_credentials(&creds).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Config {
            fire_init_queries: false,
            announce_presence_on_connect: false,
            url: format!("ws://{}", listener.local_addr().unwrap()),
            noise: baileys_rs::noise::Config {
                certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
                ..Default::default()
            },
            initialize_session: false,
            query_timeout: Duration::from_secs(2),
            should_ignore_jid: baileys_rs::socket::presence::IgnoreJid::new(|jid| {
                jid.ends_with("@broadcast")
            }),
            ..Default::default()
        };
        let (sent, requests) = mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", ME_LID))
                .await;
            for reply in replies {
                let request = loop {
                    let node = peer.read().await;
                    if node.tag == "iq" {
                        break node;
                    }
                };
                let _ = sent.send(request.clone());
                peer.send(reply(&request)).await;
            }
            peer.closed().await;
        });
        let (socket, events) = Socket::connect(config, auth.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        Self {
            socket,
            events,
            server,
            auth,
            requests,
            _temp: temp,
            contacts: vec![],
        }
    }
    fn collect(&mut self) {
        while let Ok(event) = self.events.try_recv() {
            for (name, value) in event.upstream().unwrap() {
                if name == "lid-mapping.update" {
                    self.contacts.push((name, value));
                }
            }
        }
    }
    /// The contact events since the last call.
    fn take(&mut self) -> Vec<Value> {
        self.collect();
        std::mem::take(&mut self.contacts)
            .into_iter()
            .map(|(_, value)| value)
            .collect()
    }
    async fn message(&mut self, node: BinaryNode) {
        self.socket.forget_processed_messages();
        self.socket.buffer_events();
        self.socket.handle_message(&node).await.unwrap();
        self.socket.flush_events().unwrap();
    }
    async fn notify(&mut self, node: BinaryNode) {
        self.socket.buffer_events();
        self.socket.handle_notification(&node).await.unwrap();
        self.socket.flush_events().unwrap();
    }
    fn me_username(&self) -> Option<Option<String>> {
        self.auth
            .load_credentials()
            .unwrap()
            .me
            .clone()
            .unwrap()
            .username
    }
    async fn end(self) {
        self.socket.close().await.unwrap();
        self.server.await.unwrap();
    }
}
fn result(request: &BinaryNode, content: Vec<BinaryNode>) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(content))
}

/// An open libsignal session row, from the migration fixtures.
fn session() -> Value {
    let fixtures: Value = serde_json::from_str(include_str!("fixtures/migration.json")).unwrap();
    fixtures["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "device-list-wins-over-the-index")
        .unwrap()["data"]["session"]["100.1"]
        .clone()
}
fn seed_session(auth: &SqliteAuthStore, id: &str) {
    auth.set(&[KeyMutation::put(id, KeyValue::Session(session()))])
        .unwrap();
}
fn sessions(auth: &SqliteAuthStore) -> Vec<String> {
    let mut ids = auth
        .transaction(|tx| tx.key_ids(KeyCategory::Session))
        .unwrap();
    ids.sort();
    ids
}
fn lid_of(auth: &SqliteAuthStore, pn: &str) -> Option<String> {
    Store::new(auth.clone()).get_lid_for_pn(pn).unwrap()
}
fn pair(lid: &str, pn: &str) -> Value {
    json!({"pn": pn, "lid": lid})
}
fn group_reply(participants: Vec<BinaryNode>) -> Reply {
    Box::new(move |r| {
        result(
            r,
            vec![
                BinaryNode::new("group")
                    .attr("id", "123")
                    .attr("subject", "g")
                    .attr("creator", "905@lid")
                    .attr("creator_pn", "15551@s.whatsapp.net")
                    .with_content(NodeContent::Children(participants)),
            ],
        )
    })
}

#[tokio::test]
async fn group_metadata_teaches_its_pairs_and_moves_sessions() {
    timeout(Duration::from_secs(10), async {
        let participants = vec![
            BinaryNode::new("participant")
                .attr("jid", "905@lid")
                .attr("phone_number", "15551@s.whatsapp.net"),
            BinaryNode::new("participant")
                .attr("jid", "906@lid")
                .attr("phone_number", "15552@s.whatsapp.net"),
            // a PN member with its LID, hosted kinds included
            BinaryNode::new("participant")
                .attr("jid", "15553@hosted")
                .attr("lid", "907@hosted.lid"),
            // one number listed under two LIDs: the last wins, and its
            // session moves only there
            BinaryNode::new("participant")
                .attr("jid", "930@lid")
                .attr("phone_number", "15580@s.whatsapp.net"),
            BinaryNode::new("participant")
                .attr("jid", "931@lid")
                .attr("phone_number", "15580@s.whatsapp.net"),
        ];
        let mut t = Harness::new(vec![
            group_reply(participants.clone()),
            group_reply(participants),
        ])
        .await;
        // The login saves our own pair, and tells it as upstream does.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            t.take(),
            [pair("100000000000001@lid", "15550000001@s.whatsapp.net")]
        );
        // Only the first member has a session under its number.
        seed_session(&t.auth, "15551.0");
        seed_session(&t.auth, "15580.0");
        let metadata = t.socket.group_metadata("123@g.us").await.unwrap();
        assert_eq!(
            metadata.participants[2].lid.as_deref(),
            Some("907@hosted.lid")
        );
        assert_eq!(
            lid_of(&t.auth, "15551@s.whatsapp.net").as_deref(),
            Some("905@lid")
        );
        assert_eq!(
            lid_of(&t.auth, "15552@s.whatsapp.net").as_deref(),
            Some("906@lid")
        );
        assert_eq!(
            lid_of(&t.auth, "15580@s.whatsapp.net").as_deref(),
            Some("931@lid")
        );
        assert_eq!(sessions(&t.auth), ["905_1.0", "931_1.0"]);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            t.take(),
            // each moved session's pair right after its move, then the rest
            [
                pair("905@lid", "15551@s.whatsapp.net"),
                pair("931@lid", "15580@s.whatsapp.net"),
                pair("906@lid", "15552@s.whatsapp.net"),
                pair("907@hosted.lid", "15553@hosted"),
            ]
        );
        // Known pairs: nothing again.
        t.socket.group_metadata("123@g.us").await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(t.take(), Vec::<Value>::new());
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn participant_results_and_notifications_teach_their_pairs() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new(vec![Box::new(|r| {
            result(
                r,
                vec![
                    BinaryNode::new("add").with_content(NodeContent::Children(vec![
                        BinaryNode::new("participant")
                            .attr("jid", "910@lid")
                            .attr("phone_number", "15560@s.whatsapp.net"),
                    ])),
                ],
            )
        })])
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        t.take();
        seed_session(&t.auth, "15561.0");
        t.socket
            .group_participants_update(
                "123@g.us",
                &["15560@s.whatsapp.net".into()],
                ParticipantAction::Add,
            )
            .await
            .unwrap();
        assert_eq!(
            lid_of(&t.auth, "15560@s.whatsapp.net").as_deref(),
            Some("910@lid")
        );
        // A w:gp2 add: the acting admin's pair and the added member's.
        t.notify(
            BinaryNode::new("notification")
                .attr("id", "N1")
                .attr("type", "w:gp2")
                .attr("from", "123@g.us")
                .attr("t", "1700000000")
                .attr("participant", "911@lid")
                .attr("participant_pn", "15561@s.whatsapp.net")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("add").with_content(NodeContent::Children(vec![
                        BinaryNode::new("participant")
                            .attr("jid", "912@lid")
                            .attr("phone_number", "15562@s.whatsapp.net"),
                    ])),
                ])),
        )
        .await;
        assert_eq!(
            lid_of(&t.auth, "15561@s.whatsapp.net").as_deref(),
            Some("911@lid")
        );
        assert_eq!(
            lid_of(&t.auth, "15562@s.whatsapp.net").as_deref(),
            Some("912@lid")
        );
        // The admin's session moved with its pair.
        assert_eq!(sessions(&t.auth), ["911_1.0"]);
        // A devices notification names the LID of its sender and devices.
        seed_session(&t.auth, "15563.4");
        t.notify(
            BinaryNode::new("notification")
                .attr("id", "N2")
                .attr("type", "devices")
                .attr("from", "15563@s.whatsapp.net")
                .attr("lid", "913@lid")
                .attr("t", "1700000000")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("add").with_content(NodeContent::Children(vec![
                        BinaryNode::new("device").attr("jid", "15563:4@s.whatsapp.net"),
                    ])),
                ])),
        )
        .await;
        assert_eq!(
            lid_of(&t.auth, "15563@s.whatsapp.net").as_deref(),
            Some("913@lid")
        );
        // The named device's session moved although no device list has it.
        assert_eq!(sessions(&t.auth), ["911_1.0", "913_1.4"]);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            t.take(),
            [
                pair("910@lid", "15560@s.whatsapp.net"),
                pair("911@lid", "15561@s.whatsapp.net"),
                pair("912@lid", "15562@s.whatsapp.net"),
                pair("913@lid", "15563@s.whatsapp.net"),
            ]
        );
        t.end().await;
    })
    .await
    .unwrap();
}

fn usync_reply() -> Reply {
    Box::new(|r| {
        let query = r.child("usync").unwrap().child("query").unwrap();
        let users =
            if query.child("contact").is_some() {
                vec![
                    BinaryNode::new("user")
                        .attr("jid", "15570@s.whatsapp.net")
                        .with_content(NodeContent::Children(vec![
                            BinaryNode::new("contact").attr("type", "in"),
                            BinaryNode::new("lid").attr("val", "920@lid"),
                        ])),
                    BinaryNode::new("user")
                        .attr("jid", "15571@s.whatsapp.net")
                        .with_content(NodeContent::Children(vec![
                            BinaryNode::new("contact").attr("type", "out"),
                        ])),
                ]
            } else {
                vec![
                    // a LID answered with its number
                    BinaryNode::new("user")
                        .attr("jid", "921@lid")
                        .attr("pn_jid", "15572@s.whatsapp.net")
                        .with_content(NodeContent::Children(vec![BinaryNode::new("lid")])),
                    // a LID whose number is only stored
                    BinaryNode::new("user").attr("jid", "922@lid").with_content(
                        NodeContent::Children(vec![BinaryNode::new("lid").attr("val", "922@lid")]),
                    ),
                    // a refused LID
                    BinaryNode::new("user").attr("jid", "923@lid").with_content(
                        NodeContent::Children(vec![
                            BinaryNode::new("lid").attr("val", "923@lid").with_content(
                                NodeContent::Children(vec![
                                    BinaryNode::new("error").attr("code", "404"),
                                ]),
                            ),
                        ]),
                    ),
                ]
            };
        result(
            r,
            vec![
                BinaryNode::new("usync").with_content(NodeContent::Children(vec![
                    BinaryNode::new("list").with_content(NodeContent::Children(users)),
                ])),
            ],
        )
    })
}

/// Upstream master #3274: `onWhatsApp` takes LIDs too, asks phone numbers for
/// their LID, names each account's LID and learns the pairs; the old
/// `on_whatsapp` query is unchanged.
#[tokio::test]
async fn on_whatsapp_with_lid_answers_numbers_and_lids() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new(vec![usync_reply(), usync_reply()]).await;
        Store::new(t.auth.clone())
            .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                lid: "922@lid".into(),
                pn: "15573@s.whatsapp.net".into(),
            }])
            .unwrap();
        seed_session(&t.auth, "15572.0");
        tokio::time::sleep(Duration::from_millis(50)).await;
        t.take();
        let mut results = t
            .socket
            .on_whatsapp_with_lid(&[
                "+15570".into(),
                "15571@s.whatsapp.net".into(),
                "921@lid".into(),
                "922:3@lid".into(),
                "923@hosted.lid".into(),
            ])
            .await
            .unwrap()
            .unwrap();
        results.sort_by(|a, b| a.jid.cmp(&b.jid));
        let results: Vec<_> = results.iter().map(|r| json!(r)).collect();
        assert_eq!(
            results,
            [
                json!({"jid": "15570@s.whatsapp.net", "exists": true, "lid": "920@lid"}),
                json!({"jid": "15572@s.whatsapp.net", "exists": true, "lid": "921@lid"}),
                json!({"jid": "15573@s.whatsapp.net", "exists": true, "lid": "922@lid"}),
            ]
        );
        let mut requests = [
            t.requests.recv().await.unwrap(),
            t.requests.recv().await.unwrap(),
        ];
        requests.sort_by_key(|r| {
            r.child("usync")
                .unwrap()
                .child("query")
                .unwrap()
                .child("contact")
                .is_none()
        });
        let query = |r: &BinaryNode| {
            let usync = r.child("usync").unwrap();
            let protocols: Vec<String> = usync
                .child("query")
                .unwrap()
                .all_children()
                .iter()
                .map(|n| n.tag.clone())
                .collect();
            let users: Vec<String> = usync
                .child("list")
                .unwrap()
                .all_children()
                .iter()
                .map(|u| {
                    u.attrs
                        .get("jid")
                        .cloned()
                        .or_else(|| {
                            u.child("contact").and_then(|c| match &c.content {
                                Some(NodeContent::Text(t)) => Some(t.clone()),
                                Some(NodeContent::Bytes(b)) => {
                                    Some(String::from_utf8_lossy(b).into_owned())
                                }
                                _ => None,
                            })
                        })
                        .unwrap_or_default()
                })
                .collect();
            (protocols, users)
        };
        assert_eq!(
            query(&requests[0]),
            (
                vec!["contact".into(), "lid".into()],
                vec!["+15570".into(), "+15571".into()]
            )
        );
        assert_eq!(
            query(&requests[1]),
            (
                vec!["lid".into()],
                vec!["921@lid".into(), "922@lid".into(), "923@hosted.lid".into()]
            )
        );
        // The new pairs are learned, the session moved with its pair.
        assert_eq!(
            lid_of(&t.auth, "15570@s.whatsapp.net").as_deref(),
            Some("920@lid")
        );
        assert_eq!(
            lid_of(&t.auth, "15572@s.whatsapp.net").as_deref(),
            Some("921@lid")
        );
        assert_eq!(sessions(&t.auth), ["921_1.0"]);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            t.take(),
            // the moved session's pair is saved (and told) right after the move
            [
                pair("921@lid", "15572@s.whatsapp.net"),
                pair("920@lid", "15570@s.whatsapp.net")
            ]
        );
        t.end().await;
    })
    .await
    .unwrap();
}

fn error_reply() -> Reply {
    Box::new(|r| {
        BinaryNode::new("iq")
            .attr("id", &r.attrs["id"])
            .attr("type", "error")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("error").attr("code", "500"),
            ]))
    })
}
/// The token bytes under each `<participant>` (as `<privacy>`) or each USync
/// `<user>` (as its first child, `<tctoken>`), by the node's jid or phone.
fn tokens_in(request: &BinaryNode) -> Vec<(String, Option<Vec<u8>>)> {
    fn walk(node: &BinaryNode, out: &mut Vec<(String, Option<Vec<u8>>)>) {
        if node.tag == "participant" || node.tag == "user" {
            let name = node
                .attrs
                .get("jid")
                .cloned()
                .or_else(|| {
                    node.child("contact").and_then(|c| match &c.content {
                        Some(NodeContent::Text(t)) => Some(t.clone()),
                        Some(NodeContent::Bytes(b)) => {
                            Some(String::from_utf8_lossy(b).into_owned())
                        }
                        _ => None,
                    })
                })
                .unwrap_or_default();
            let first = node.all_children().first().cloned();
            let token = first
                .filter(|c| {
                    c.tag
                        == if node.tag == "user" {
                            "tctoken"
                        } else {
                            "privacy"
                        }
                })
                .and_then(|c| match c.content {
                    Some(NodeContent::Bytes(b)) => Some(b),
                    _ => None,
                });
            out.push((name, token));
            return;
        }
        for child in node.all_children() {
            walk(child, out);
        }
    }
    let mut out = vec![];
    walk(request, &mut out);
    out
}
/// Upstream master #3648 (fb40f327): with AB props 11261, 11262 and 40287,
/// group create, participant add and `onWhatsApp` carry each person's valid
/// privacy token, read through stored LIDs only; off (the default), none.
#[tokio::test]
async fn privacy_tokens_go_with_group_creates_adds_and_lookups_when_the_server_asks() {
    timeout(Duration::from_secs(15), async {
        let replies = (0..14).map(|_| error_reply()).collect();
        let mut t = Harness::new(replies).await;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        Store::new(t.auth.clone())
            .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                lid: "922@lid".into(),
                pn: "15573@s.whatsapp.net".into(),
            }])
            .unwrap();
        for (jid, token, timestamp) in [
            ("922@lid", vec![9, 2, 2], now),
            ("924@lid", vec![9, 2, 4], now),
            // expired: older than four weekly buckets
            ("925@lid", vec![9, 2, 5], now - 60 * 24 * 3600),
            ("926@lid", vec![], now),
        ] {
            t.auth
                .set(&[KeyMutation::put(
                    jid,
                    KeyValue::Tctoken(TcToken {
                        token,
                        timestamp: Some(timestamp.to_string().into()),
                        sender_timestamp: None,
                        extra: Default::default(),
                    }),
                )])
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        t.take();
        let people: Vec<String> = [
            "15573@s.whatsapp.net",
            "924@lid",
            "925@lid",
            "926@lid",
            "15570@s.whatsapp.net",
        ]
        .map(String::from)
        .to_vec();
        let with = vec![
            ("15573@s.whatsapp.net".to_owned(), Some(vec![9, 2, 2])),
            ("924@lid".to_owned(), Some(vec![9, 2, 4])),
            ("925@lid".to_owned(), None),
            ("926@lid".to_owned(), None),
            ("15570@s.whatsapp.net".to_owned(), None),
        ];
        let without: Vec<_> = with.iter().map(|(j, _)| (j.clone(), None)).collect();
        for enabled in [false, true] {
            let value = if enabled { "true" } else { "false" };
            t.socket
                .apply_server_props(&indexmap::IndexMap::from(
                    ["11261", "11262", "40287"].map(|c| (c.to_owned(), value.to_owned())),
                ))
                .unwrap();
            let expected = if enabled { &with } else { &without };
            let _ = t.socket.group_create("g", &people).await;
            assert_eq!(&tokens_in(&t.requests.recv().await.unwrap()), expected);
            let _ = t
                .socket
                .group_participants_update("1@g.us", &people, ParticipantAction::Add)
                .await;
            assert_eq!(&tokens_in(&t.requests.recv().await.unwrap()), expected);
            // Only an add carries them.
            let _ = t
                .socket
                .group_participants_update("1@g.us", &people, ParticipantAction::Remove)
                .await;
            assert_eq!(tokens_in(&t.requests.recv().await.unwrap()), without);
            let _ = t
                .socket
                .community_participants_update("2@g.us", &people, ParticipantAction::Add)
                .await;
            assert_eq!(&tokens_in(&t.requests.recv().await.unwrap()), expected);
            let _ = t
                .socket
                .community_create_group("c", &people, "3@g.us")
                .await;
            assert_eq!(&tokens_in(&t.requests.recv().await.unwrap()), expected);
            // `onWhatsApp`: by the JID asked for; a bare number is a PN.
            let _ = t
                .socket
                .on_whatsapp_with_lid(&["15573".into(), "924@lid".into(), "+15570".into()])
                .await;
            let mut users = vec![];
            for _ in 0..2 {
                users.extend(tokens_in(&t.requests.recv().await.unwrap()));
            }
            users.sort();
            let token = |t: Vec<u8>| enabled.then_some(t);
            assert_eq!(
                users,
                [
                    ("+15570".to_owned(), None),
                    ("+15573".to_owned(), token(vec![9, 2, 2])),
                    ("924@lid".to_owned(), token(vec![9, 2, 4])),
                ]
            );
        }
        // Nothing was cleared.
        let stored = t
            .auth
            .get(KeyCategory::Tctoken, &["925@lid".into()])
            .unwrap();
        assert!(
            matches!(stored.get("925@lid"), Some(KeyValue::Tctoken(e)) if e.token == [9, 2, 5])
        );
    })
    .await
    .unwrap();
}
