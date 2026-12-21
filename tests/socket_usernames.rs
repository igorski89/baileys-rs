//! Usernames through the socket (upstream 7.2.4, #3183, #3185): learned from
//! what WhatsApp sends, and the username queries. Scenarios of upstream's
//! `username-learning`, `username-lookup` and `username-account` tests.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    proto,
    socket::{Config, Event, Socket},
    username::{Info, Resolved, State},
};
use prost::Message as _;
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
    /// `contacts.update` / `contacts.upsert` as upstream's JSON.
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
                if name.starts_with("contacts.") {
                    self.contacts.push((name, value));
                }
            }
        }
    }
    /// The contact events since the last call.
    fn take(&mut self) -> Vec<(&'static str, Value)> {
        self.collect();
        std::mem::take(&mut self.contacts)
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
fn update(contacts: &[(&str, Option<&str>)]) -> (&'static str, Value) {
    (
        "contacts.update",
        Value::Array(
            contacts
                .iter()
                .map(|(id, username)| json!({"id": id, "username": username}))
                .collect(),
        ),
    )
}
fn plaintext(id: &str, attrs: &[(&str, &str)]) -> BinaryNode {
    let message = proto::Message {
        conversation: Some("hi".into()),
        ..Default::default()
    };
    let mut node = BinaryNode::new("message")
        .attr("id", id)
        .attr("type", "text")
        .attr("t", "1700000000");
    for (name, value) in attrs {
        node = node.attr(*name, *value);
    }
    node.with_content(NodeContent::Children(vec![
        BinaryNode::new("plaintext").with_content(NodeContent::Bytes(message.encode_to_vec())),
    ]))
}
fn mex_notification(op_name: &str, data: Value) -> BinaryNode {
    BinaryNode::new("notification")
        .attr("from", "s.whatsapp.net")
        .attr("type", "mex")
        .attr("id", format!("n-{op_name}"))
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("update")
                .attr("op_name", op_name)
                .with_content(NodeContent::Bytes(
                    json!({ "data": data }).to_string().into_bytes(),
                )),
        ]))
}
fn result(request: &BinaryNode, content: Vec<BinaryNode>) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(content))
}
fn mex_result(body: Value) -> Reply {
    Box::new(move |request| {
        result(
            request,
            vec![
                BinaryNode::new("result")
                    .with_content(NodeContent::Bytes(body.to_string().into_bytes())),
            ],
        )
    })
}
fn mex_data(path: &'static str, value: Value) -> Reply {
    mex_result(json!({ "data": { path: value } }))
}
fn mex_query(request: &BinaryNode) -> (String, Value) {
    let query = request.child("query").unwrap();
    let Some(NodeContent::Bytes(body)) = &query.content else {
        panic!("no MEX body")
    };
    let body: Value = serde_json::from_slice(body).unwrap();
    (query.attrs["query_id"].clone(), body["variables"].clone())
}

#[tokio::test]
async fn usernames_are_learned_from_messages_receipts_and_group_notifications() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new(vec![]).await;
        // A group message: the sender's username, keyed by its LID.
        let group = [
            ("from", "123@g.us"),
            ("participant", "200@s.whatsapp.net"),
            ("participant_lid", "800@lid"),
            ("addressing_mode", "pn"),
            ("participant_username", "@bob"),
        ];
        t.message(plaintext("m1", &group)).await;
        assert_eq!(t.take(), [update(&[("800@lid", Some("bob"))])]);
        // Repeated on every message, emitted once.
        t.message(plaintext("m2", &group)).await;
        assert_eq!(t.take(), []);
        // A 1:1 message from a LID with a username.
        t.message(plaintext(
            "m3",
            &[
                ("from", "900@lid"),
                ("username", "alice"),
                ("addressing_mode", "lid"),
            ],
        ))
        .await;
        let learned = t.take();
        assert_eq!(learned, [update(&[("900@lid", Some("alice"))])]);
        // Ignored jids are not learned.
        t.notify(mex_notification(
            "UsernameSetNotification",
            json!({"xwa2_notify_username_on_change": {"lid": "status@broadcast", "username": "x"}}),
        ))
        .await;
        assert_eq!(t.take(), []);
        // A group receipt carries the reader's username.
        t.socket
            .handle_receipt(
                &BinaryNode::new("receipt")
                    .attr("from", "123@g.us")
                    .attr("participant", "902@lid")
                    .attr("participant_username", "carol")
                    .attr("id", "sent-1")
                    .attr("type", "read")
                    .attr("t", "1700000001"),
            )
            .await
            .unwrap();
        assert_eq!(t.take(), [update(&[("902@lid", Some("carol"))])]);
        // A participant added to a group: keyed by its LID.
        t.notify(
            BinaryNode::new("notification")
                .attr("from", "123@g.us")
                .attr("type", "w:gp2")
                .attr("id", "n1")
                .attr("t", "1700000002")
                .attr("participant", "903@lid")
                .attr("participant_username", "actor")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("add").with_content(NodeContent::Children(vec![
                        BinaryNode::new("participant")
                            .attr("jid", "300@s.whatsapp.net")
                            .attr("lid", "904@lid")
                            .attr("participant_username", "dave"),
                    ])),
                ])),
        )
        .await;
        // The participants first, then the acting participant from the key
        // (one event once the buffer merges them).
        assert_eq!(
            t.take(),
            [update(&[
                ("904@lid", Some("dave")),
                ("903@lid", Some("actor"))
            ])]
        );
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn username_notifications_update_contacts_and_our_own_username() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new(vec![
            // The account sync without username_info fetches our username.
            mex_data(
                "xwa2_username_get",
                json!({"username_info": {"username": "@me_again", "state": "ACTIVE"}}),
            ),
        ])
        .await;
        t.notify(mex_notification(
            "UsernameSetNotification",
            json!({"xwa2_notify_username_on_change": {"lid": "900@lid", "username": "alice"}}),
        ))
        .await;
        assert_eq!(t.take(), [update(&[("900@lid", Some("alice"))])]);
        // A removal is an explicit null in our JSON (upstream: `undefined`).
        t.notify(mex_notification(
            "UsernameDeleteNotification",
            json!({"xwa2_notify_username_delete": {"lid": "900@lid"}}),
        ))
        .await;
        assert_eq!(t.take(), [update(&[("900@lid", None)])]);
        // A set notification with a null username is a removal too.
        t.notify(mex_notification(
            "UsernameSetNotification",
            json!({"xwa2_notify_username_on_change": {"lid": "908@lid", "username": null}}),
        ))
        .await;
        assert_eq!(t.take(), [update(&[("908@lid", None)])]);
        // Another account's sync is not ours.
        t.notify(mex_notification(
            "AccountSyncUsernameNotification",
            json!({"xwa2_notify_wa_user": {"lid_jid": "555@lid", "username_info": {"username": "x"}}}),
        ))
        .await;
        assert_eq!(t.take(), []);
        assert_eq!(t.me_username(), None);
        // Ours, with the new username.
        t.notify(mex_notification(
            "AccountSyncUsernameNotification",
            json!({"xwa2_notify_wa_user": {"lid_jid": "100000000000001@lid", "username_info": {"username": "me"}}}),
        ))
        .await;
        assert_eq!(t.take(), [update(&[("100000000000001@lid", Some("me"))])]);
        assert_eq!(t.me_username(), Some(Some("me".into())));
        // Ours without the username: it is fetched.
        t.notify(mex_notification(
            "AccountSyncUsernameNotification",
            json!({"xwa2_notify_wa_user": {"lid_jid": "100000000000001@lid"}}),
        ))
        .await;
        let (query_id, variables) = mex_query(&t.requests.recv().await.unwrap());
        assert_eq!((query_id.as_str(), variables), ("25347099718279209", json!({})));
        assert_eq!(t.me_username(), Some(Some("me_again".into())));
        // A contact hash only: ignored.
        t.notify(mex_notification(
            "UsernameUpdateNotification",
            json!({"xwa2_notify_username_update": {"hash": "abc"}}),
        ))
        .await;
        assert_eq!(t.take(), []);
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn own_username_reads_and_changes() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new(vec![
            mex_data(
                "xwa2_username_get",
                json!({"username_info": {"username": "@mine", "state": "RESERVED", "pin": "1234"}}),
            ),
            // set_username: reads the state first, then sets.
            mex_data(
                "xwa2_username_get",
                json!({"username_info": {"username": "mine", "state": "RESERVED"}}),
            ),
            mex_data("xwa2_username_set", json!({"result": "SUCCESS"})),
            mex_data(
                "xwa2_username_check",
                json!({"result": "TAKEN", "suggestions": ["new_name1"]}),
            ),
            mex_data("xwa2_username_set", json!({"result": "FAILURE"})),
            mex_data("xwa2_username_set", json!({"result": "SUCCESS"})),
            mex_data("xwa2_username_pin_set", json!({"result": "SUCCESS"})),
            // No username: a 404.
            mex_result(
                json!({"errors": [{"message": "not found", "extensions": {"error_code": 404}}]}),
            ),
            // No username, as an IQ error.
            Box::new(|r| {
                BinaryNode::new("iq")
                    .attr("id", &r.attrs["id"])
                    .attr("type", "error")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("error")
                            .attr("code", "404")
                            .attr("text", "item-not-found"),
                    ]))
            }),
            // WhatsApp refuses a taken username.
            mex_data("xwa2_username_get", json!(null)),
            mex_result(
                json!({"errors": [{"message": "taken", "extensions": {"error_code": 40601}}]}),
            ),
        ])
        .await;
        assert_eq!(
            t.socket.get_username().await.unwrap(),
            Info {
                username: Some("mine".into()),
                state: Some(State::Reserved),
                key: Some("1234".into())
            }
        );
        t.requests.recv().await.unwrap();
        assert_eq!(t.me_username(), Some(Some("mine".into())));

        t.socket.set_username("@new_name").await.unwrap();
        t.requests.recv().await.unwrap();
        let (query_id, set) = mex_query(&t.requests.recv().await.unwrap());
        assert_eq!(query_id, "25757341163897635");
        assert_eq!(set["input"], "new_name");
        assert_eq!(set["reserved"], true);
        assert_eq!(set["source"], "USER_INPUT");
        assert_eq!(t.me_username(), Some(Some("new_name".into())));

        let available = t.socket.check_username_availability("other").await.unwrap();
        assert!(!available.available);
        assert_eq!(available.suggestions, ["new_name1"]);
        let (query_id, check) = mex_query(&t.requests.recv().await.unwrap());
        assert_eq!(query_id, "26122779627399568");
        // One session id for the checks and the set that follows them.
        assert_eq!(check["session_id"], set["session_id"]);
        assert_eq!(set["session_id"].as_str().unwrap().len(), 36);

        // Checked before anything is sent.
        for bad in ["ab", "www.me", "my.whatsapp", "a..b"] {
            let error = t.socket.set_username(bad).await.unwrap_err();
            assert_eq!(error.status_code(), Some(400), "{bad}");
        }
        assert!(t.socket.check_username_availability("x.com").await.is_err());
        assert!(t.socket.set_username_key("12345").await.is_err());

        assert!(t.socket.remove_username().await.is_err()); // FAILURE
        let (_, removed) = mex_query(&t.requests.recv().await.unwrap());
        assert_eq!(removed, json!({}));
        assert_eq!(t.me_username(), Some(Some("new_name".into())));
        t.socket.remove_username().await.unwrap();
        t.requests.recv().await.unwrap();
        assert_eq!(t.me_username(), None);

        t.socket.set_username_key("AB12C3").await.unwrap();
        let (query_id, key) = mex_query(&t.requests.recv().await.unwrap());
        assert_eq!(
            (query_id.as_str(), key),
            ("9749436995157074", json!({"pin": "AB12C3"}))
        );

        assert_eq!(t.socket.get_username().await.unwrap(), Info::default());
        t.requests.recv().await.unwrap();
        assert_eq!(t.socket.get_username().await.unwrap(), Info::default());
        t.requests.recv().await.unwrap();

        let error = t.socket.set_username("taken_one").await.unwrap_err();
        assert_eq!(error.status_code(), Some(40601));
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn usernames_are_looked_up_and_resolved() {
    timeout(Duration::from_secs(10), async {
        let user = |jid: &str, content: Vec<BinaryNode>| {
            BinaryNode::new("user")
                .attr("jid", jid)
                .with_content(NodeContent::Children(content))
        };
        let usync = |users: Vec<BinaryNode>| {
            vec![
                BinaryNode::new("usync").with_content(NodeContent::Children(vec![
                    BinaryNode::new("list").with_content(NodeContent::Children(users)),
                ])),
            ]
        };
        let mut t = Harness::new(vec![
            Box::new(move |r| {
                result(
                    r,
                    usync(vec![
                        user(
                            "900@lid",
                            vec![
                                BinaryNode::new("username")
                                    .with_content(NodeContent::Bytes(b"alice".to_vec())),
                            ],
                        ),
                        user("901@lid", vec![BinaryNode::new("username")]),
                    ]),
                )
            }),
            Box::new(move |r| {
                result(
                    r,
                    usync(vec![user(
                        "902@lid",
                        vec![
                            BinaryNode::new("contact")
                                .attr("type", "in")
                                .attr("username", "@Bob"),
                        ],
                    )]),
                )
            }),
            Box::new(move |r| {
                result(
                    r,
                    usync(vec![BinaryNode::new("user").with_content(
                        NodeContent::Children(vec![BinaryNode::new("contact").attr("type", "in")]),
                    )]),
                )
            }),
            Box::new(move |r| {
                result(
                    r,
                    usync(vec![user(
                        "903@lid",
                        vec![BinaryNode::new("contact").attr("type", "out")],
                    )]),
                )
            }),
        ])
        .await;
        let found = t
            .socket
            .fetch_usernames(&["900@lid".into(), "901@lid".into()])
            .await
            .unwrap();
        assert_eq!(
            found,
            [
                ("900@lid".to_string(), Some("alice".to_string())),
                ("901@lid".to_string(), None)
            ]
        );
        let request = t.requests.recv().await.unwrap();
        let usync_node = request.child("usync").unwrap();
        assert_eq!(
            (
                usync_node.attrs["context"].as_str(),
                usync_node.attrs["mode"].as_str()
            ),
            ("interactive", "query")
        );
        assert!(
            usync_node
                .child("query")
                .unwrap()
                .child("username")
                .is_some()
        );
        let users: Vec<_> = usync_node
            .child("list")
            .unwrap()
            .children("user")
            .map(|u| u.attrs["jid"].clone())
            .collect();
        assert_eq!(users, ["900@lid", "901@lid"]);
        // No username is learned as a removal.
        assert_eq!(
            t.take(),
            [update(&[("900@lid", Some("alice")), ("901@lid", None)])]
        );

        let resolved = t
            .socket
            .resolve_username("@bob", Some("1234"))
            .await
            .unwrap();
        assert_eq!(
            resolved,
            Some(Resolved::Found {
                lid: "902@lid".into(),
                username: "Bob".into()
            })
        );
        let request = t.requests.recv().await.unwrap();
        let usync_node = request.child("usync").unwrap();
        assert_eq!(usync_node.attrs["context"], "interactive");
        let contact = usync_node
            .child("list")
            .unwrap()
            .child("user")
            .unwrap()
            .child("contact")
            .unwrap();
        assert_eq!(
            (
                contact.attrs["username"].as_str(),
                contact.attrs["pin"].as_str()
            ),
            ("bob", "1234")
        );
        assert_eq!(
            t.take(),
            [(
                "contacts.upsert",
                json!([{"id": "902@lid", "username": "Bob"}])
            )]
        );
        assert_eq!(
            t.socket.resolve_username("bob", None).await.unwrap(),
            Some(Resolved::KeyRequired { key_required: true })
        );
        t.requests.recv().await.unwrap();
        assert_eq!(
            t.socket.resolve_username("nobody", None).await.unwrap(),
            None
        );
        t.requests.recv().await.unwrap();
        assert_eq!(t.take(), []);
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn usernames_are_learned_from_the_blocklist_and_group_metadata() {
    timeout(Duration::from_secs(10), async {
        let mut t = Harness::new(vec![
            Box::new(|r| {
                result(
                    r,
                    vec![
                        BinaryNode::new("list").with_content(NodeContent::Children(vec![
                            BinaryNode::new("item")
                                .attr("jid", "900@lid")
                                .attr("username", "spam"),
                            BinaryNode::new("item").attr("jid", "200@s.whatsapp.net"),
                        ])),
                    ],
                )
            }),
            Box::new(|r| {
                result(
                    r,
                    vec![
                        BinaryNode::new("group")
                            .attr("id", "123")
                            .attr("subject", "g")
                            .attr("creator", "905@lid")
                            .attr("creator_username", "owner")
                            .with_content(NodeContent::Children(vec![
                                BinaryNode::new("participant")
                                    .attr("jid", "905@lid")
                                    .attr("participant_username", "owner"),
                                BinaryNode::new("participant")
                                    .attr("jid", "906@lid")
                                    .attr("participant_username", "erin"),
                            ])),
                    ],
                )
            }),
            Box::new(|r| {
                let group = |id: &str, jid: &str, name: &str| {
                    BinaryNode::new("group")
                        .attr("id", id)
                        .attr("subject", "g")
                        .with_content(NodeContent::Children(vec![
                            BinaryNode::new("participant")
                                .attr("jid", jid)
                                .attr("participant_username", name),
                        ]))
                };
                result(
                    r,
                    vec![
                        BinaryNode::new("groups").with_content(NodeContent::Children(vec![
                            group("124", "907@lid", "frank"),
                            group("125", "906@lid", "erin"),
                        ])),
                    ],
                )
            }),
        ])
        .await;
        t.socket.fetch_blocklist().await.unwrap();
        assert_eq!(t.take(), [update(&[("900@lid", Some("spam"))])]);
        t.socket.group_metadata("123@g.us").await.unwrap();
        assert_eq!(
            t.take(),
            [update(&[
                ("905@lid", Some("owner")),
                ("906@lid", Some("erin"))
            ])]
        );
        // erin is known already; frank is new.
        t.socket.group_fetch_all_participating().await.unwrap();
        assert_eq!(t.take(), [update(&[("907@lid", Some("frank"))])]);
        t.end().await;
    })
    .await
    .unwrap();
}
