//! Upstream v7.4.0 (7118f99cd5): a devices notification changes a user's
//! device lists under both addresses, and a device query's answer is not
//! cached for a list that changed while it ran. Ported by name from
//! upstream's `messages-send.usync-sessions.test.ts` ("a device notification").
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    devices::{Device, ExternalStore},
    socket::{Config, Socket},
};
use futures_util::future::BoxFuture;
use socket_peer::{Peer, ROOT_PRIVATE};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    time::{Duration, timeout},
};

const CONTACT_PN: &str = "5511888888888@s.whatsapp.net";
const CONTACT_LID: &str = "222222222222222@lid";
const OTHER_PN: &str = "5511777777777@s.whatsapp.net";
const OTHER_LID: &str = "444444444444444@lid";
const EVERYONE: [&str; 4] = [CONTACT_PN, CONTACT_LID, OTHER_PN, OTHER_LID];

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
fn with_device(jid: &str, device: u16) -> String {
    jid.replacen('@', &format!(":{device}@"), 1)
}
fn pair(auth: &SqliteAuthStore, lid: &str, pn: &str) {
    baileys_rs::signal::mapping::Store::new(auth.clone())
        .store_mappings(&[baileys_rs::signal::mapping::Mapping {
            lid: lid.into(),
            pn: pn.into(),
        }])
        .unwrap();
}
fn rows(auth: &SqliteAuthStore, rows: &[(&str, &str)]) {
    auth.set(
        &rows
            .iter()
            .map(|(k, v)| KeyMutation::put(*k, KeyValue::LidMapping((*v).into())))
            .collect::<Vec<_>>(),
    )
    .unwrap();
}

enum Control {
    Hold,
    Release,
    Stop,
}
#[derive(Default)]
struct Options {
    include_mapping: bool,
    /// The LID each asked user's answer names (upstream's `lidByUserJid`).
    lids: HashMap<String, String>,
    /// Answers wait until [`Harness::answer`].
    hold: bool,
    store: Option<ExternalStore>,
}
struct Harness {
    socket: Socket,
    lookups: Arc<Mutex<Vec<Vec<String>>>>,
    slots: Arc<Mutex<Vec<u16>>>,
    control: mpsc::UnboundedSender<Control>,
    server: tokio::task::JoinHandle<()>,
}
fn usync_reply(
    query: &BinaryNode,
    slots: &[u16],
    include_mapping: bool,
    lids: &HashMap<String, String>,
) -> BinaryNode {
    let users = query
        .child("usync")
        .unwrap()
        .child("list")
        .unwrap()
        .children("user")
        .map(|user| {
            let jid = user.attrs["jid"].clone();
            let devices = slots
                .iter()
                .map(|id| {
                    BinaryNode::new("device")
                        .attr("id", id.to_string())
                        .attr("key-index", "1")
                })
                .collect();
            let mut content = vec![
                BinaryNode::new("devices").with_content(NodeContent::Children(vec![
                    BinaryNode::new("device-list").with_content(NodeContent::Children(devices)),
                ])),
            ];
            if include_mapping {
                let lid = lids.get(&jid).map(String::as_str).unwrap_or(CONTACT_LID);
                content.push(BinaryNode::new("lid").attr("val", lid));
            }
            BinaryNode::new("user")
                .attr("jid", &jid)
                .with_content(NodeContent::Children(content))
        })
        .collect();
    BinaryNode::new("iq")
        .attr("id", &query.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("usync").with_content(NodeContent::Children(vec![
                BinaryNode::new("list").with_content(NodeContent::Children(users)),
            ])),
        ]))
}
async fn harness(auth: SqliteAuthStore, slots: &[u16], options: Options) -> Harness {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        connect_timeout: Duration::from_secs(2),
        query_timeout: Duration::from_secs(4),
        initialize_session: false,
        ..Default::default()
    };
    config.devices.store = options.store.clone();
    let lookups: Arc<Mutex<Vec<Vec<String>>>> = Default::default();
    let slots = Arc::new(Mutex::new(slots.to_vec()));
    let (control, mut control_rx) = mpsc::unbounded_channel();
    let (asked, answers) = (lookups.clone(), slots.clone());
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
            .await;
        let mut hold = options.hold;
        let mut pending = vec![];
        loop {
            tokio::select! {
                control = control_rx.recv() => match control {
                    Some(Control::Hold) => hold = true,
                    Some(Control::Release) => {
                        hold = false;
                        for reply in pending.drain(..) {
                            peer.send(reply).await;
                        }
                    }
                    _ => break,
                },
                node = peer.read() => {
                    if node.tag != "iq" {
                        continue;
                    }
                    if node.attrs.get("xmlns").map(String::as_str) == Some("usync") {
                        asked.lock().unwrap().push(
                            node.child("usync").unwrap().child("list").unwrap()
                                .children("user").map(|u| u.attrs["jid"].clone()).collect(),
                        );
                        let slots = answers.lock().unwrap().clone();
                        let reply = usync_reply(&node, &slots, options.include_mapping, &options.lids);
                        if hold {
                            pending.push(reply);
                        } else {
                            peer.send(reply).await;
                        }
                    } else {
                        peer.result(&node).await;
                    }
                }
            }
        }
        peer.closed().await;
    });
    let (socket, _events) = Socket::connect(config, auth).await.unwrap();
    socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
    Harness {
        socket,
        lookups,
        slots,
        control,
        server,
    }
}
impl Harness {
    async fn devices(&self, jid: &str) -> Vec<u16> {
        self.socket
            .get_usync_devices(&[jid.to_owned()], true, false)
            .await
            .unwrap()
            .iter()
            .map(|d| d.device.unwrap_or(0))
            .collect()
    }
    async fn notify(&self, from: &str, lid: Option<&str>, content: Vec<BinaryNode>) {
        let mut node = BinaryNode::new("notification")
            .attr("id", "N")
            .attr("type", "devices")
            .attr("from", from)
            .attr("t", "1");
        if let Some(lid) = lid {
            node = node.attr("lid", lid);
        }
        self.socket
            .handle_notification(&node.with_content(NodeContent::Children(content)))
            .await
            .unwrap();
    }
    fn lookups(&self) -> Vec<Vec<String>> {
        self.lookups.lock().unwrap().clone()
    }
    async fn end(self) {
        self.control.send(Control::Stop).unwrap();
        self.socket.close().await.unwrap();
        self.server.await.unwrap();
    }
}
fn change(tag: &str, from: &str, device: u16) -> Vec<BinaryNode> {
    vec![
        BinaryNode::new(tag).with_content(NodeContent::Children(vec![
            BinaryNode::new("device").attr("jid", with_device(from, device)),
        ])),
    ]
}
fn owned(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| (*s).to_owned()).collect()
}

#[tokio::test]
async fn changes_the_devices_cached_under_either_address() {
    for asked in [CONTACT_LID, CONTACT_PN] {
        for known in [true, false] {
            for (from, lid) in [
                (CONTACT_PN, None),
                (CONTACT_LID, None),
                (CONTACT_PN, Some(CONTACT_LID)),
            ] {
                let applied = lid.is_some() || known || asked == from;
                timeout(Duration::from_secs(10), async {
                    let temp = tempfile::tempdir().unwrap();
                    let auth = store(&temp);
                    if known {
                        pair(&auth, CONTACT_LID, CONTACT_PN);
                    }
                    let t = harness(auth, &[0, 4], Options::default()).await;
                    assert_eq!(t.devices(asked).await, [0, 4]);
                    t.notify(from, lid, change("add", from, 7)).await;
                    let case = format!("asked {asked}, from {from}, lid {lid:?}, known {known}");
                    assert_eq!(
                        t.devices(asked).await,
                        if applied { vec![0, 4, 7] } else { vec![0, 4] },
                        "{case}"
                    );
                    t.notify(from, lid, change("remove", from, 4)).await;
                    assert_eq!(
                        t.devices(asked).await,
                        if applied { vec![0, 7] } else { vec![0, 4] },
                        "{case}"
                    );
                    // Upstream also looks up the LID of a number whose session
                    // it removes ([[asked], [CONTACT_PN]] when the pair isn't
                    // known); our session removal reads the saved pairs only.
                    assert_eq!(t.lookups(), [owned(&[asked])], "{case}");
                    t.end().await;
                })
                .await
                .unwrap();
            }
        }
    }
}

/// Every list cached with the devices 0 and 4, and what changed in them.
async fn with_lists(seed: &[(&str, &str)]) -> Harness {
    with_lists_failing(seed, false).await
}
/// With `fails`, the store refuses to save a LID-PN pair.
async fn with_lists_failing(seed: &[(&str, &str)], fails: bool) -> Harness {
    let temp = tempfile::tempdir().unwrap();
    let auth = store(&temp);
    rows(&auth, seed);
    if fails {
        rusqlite::Connection::open(auth.path().unwrap())
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER no_pairs BEFORE INSERT ON signal_keys WHEN NEW.category='lid-mapping'
                 BEGIN SELECT RAISE(ABORT, 'store is down'); END;
                 CREATE TRIGGER no_pair_updates BEFORE UPDATE ON signal_keys WHEN NEW.category='lid-mapping'
                 BEGIN SELECT RAISE(ABORT, 'store is down'); END;",
            )
            .unwrap();
    }
    // The directory may go: the store keeps its open connection.
    std::mem::forget(temp);
    let t = harness(auth, &[0, 4], Options::default()).await;
    t.socket
        .get_usync_devices(&owned(&EVERYONE), true, false)
        .await
        .unwrap();
    t
}
async fn changed(t: &Harness) -> HashMap<String, Vec<u16>> {
    let before = t.lookups().len();
    let mut lists = HashMap::new();
    for jid in EVERYONE {
        let devices = t.devices(jid).await;
        if devices != [0, 4] {
            lists.insert(jid.to_owned(), devices);
        }
    }
    assert_eq!(t.lookups().len(), before, "every list stays cached");
    lists
}

#[tokio::test]
async fn leaves_out_a_saved_pair_that_was_replaced() {
    // Two pairs that share a user, with one row of the first.
    let new_lid = [
        ("5511888888888", "444444444444444"),
        ("222222222222222_reverse", "5511888888888"),
        ("444444444444444_reverse", "5511888888888"),
    ];
    let new_number = [
        ("5511888888888", "222222222222222"),
        ("222222222222222_reverse", "5511777777777"),
        ("5511777777777", "222222222222222"),
    ];
    type Case<'a> = (&'a [(&'a str, &'a str)], &'a str, &'a [&'a str]);
    let cases: [Case; 6] = [
        (&new_lid, CONTACT_LID, &[CONTACT_LID]),
        (&new_lid, CONTACT_PN, &[CONTACT_PN, OTHER_LID]),
        (&new_lid, OTHER_LID, &[CONTACT_PN, OTHER_LID]),
        (&new_number, CONTACT_PN, &[CONTACT_PN]),
        (&new_number, CONTACT_LID, &[CONTACT_LID, OTHER_PN]),
        (&new_number, OTHER_PN, &[CONTACT_LID, OTHER_PN]),
    ];
    for (seed, from, lists) in cases {
        for (tag, device, devices) in [("remove", 4, vec![0]), ("add", 7, vec![0, 4, 7])] {
            timeout(Duration::from_secs(10), async {
                let t = with_lists(seed).await;
                t.notify(from, None, change(tag, from, device)).await;
                let expected: HashMap<_, _> = lists
                    .iter()
                    .map(|jid| ((*jid).to_owned(), devices.clone()))
                    .collect();
                assert_eq!(changed(&t).await, expected, "{tag} from {from}");
                t.end().await;
            })
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn goes_by_the_lid_in_the_notification_also_when_saving_it_fails() {
    for fails in [false, true] {
        timeout(Duration::from_secs(10), async {
            let t = with_lists_failing(
                &[
                    ("5511888888888", "222222222222222"),
                    ("222222222222222_reverse", "5511888888888"),
                ],
                fails,
            )
            .await;
            t.notify(CONTACT_PN, Some(OTHER_LID), change("add", CONTACT_PN, 7))
                .await;
            assert_eq!(
                changed(&t).await,
                HashMap::from([
                    (CONTACT_PN.to_owned(), vec![0, 4, 7]),
                    (OTHER_LID.to_owned(), vec![0, 4, 7]),
                ])
            );
            t.end().await;
        })
        .await
        .unwrap();
    }
}

/// A query for `asked` that the server answers with the devices 0 and 4, but
/// only after [`Harness::answer`].
async fn with_slow_query(
    asked: &[&str],
    known: bool,
    include_mapping: bool,
    store: Option<ExternalStore>,
) -> (Harness, tokio::task::JoinHandle<Vec<u16>>) {
    slow_query(asked, known, include_mapping, store, None).await
}
async fn slow_query(
    asked: &[&str],
    known: bool,
    include_mapping: bool,
    store: Option<ExternalStore>,
    cached_first: Option<&str>,
) -> (Harness, tokio::task::JoinHandle<Vec<u16>>) {
    let temp = tempfile::tempdir().unwrap();
    let auth = store_or(&temp);
    std::mem::forget(temp);
    if known {
        pair(&auth, CONTACT_LID, CONTACT_PN);
    }
    let lids = HashMap::from([
        (CONTACT_PN.to_owned(), CONTACT_LID.to_owned()),
        (OTHER_PN.to_owned(), OTHER_LID.to_owned()),
    ]);
    let t = harness(
        auth,
        &[0, 4],
        Options {
            include_mapping,
            lids,
            hold: cached_first.is_none(),
            store,
        },
    )
    .await;
    if let Some(jid) = cached_first {
        t.devices(jid).await;
        t.lookups.lock().unwrap().clear();
        // Hold the answers from now on.
        t.control.send(Control::Hold).unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let socket = t.socket.clone();
    let asked = owned(asked);
    let use_cache = cached_first.is_none();
    let query = tokio::spawn(async move {
        socket
            .get_usync_devices(&asked, use_cache, false)
            .await
            .unwrap()
            .iter()
            .map(|d| d.device.unwrap_or(0))
            .collect()
    });
    while t.lookups().is_empty() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    (t, query)
}
fn store_or(temp: &tempfile::TempDir) -> SqliteAuthStore {
    store(temp)
}
impl Harness {
    async fn notify_with(&self, from: &str, content: Vec<BinaryNode>, devices: &[u16]) {
        *self.slots.lock().unwrap() = devices.to_vec();
        self.notify(from, None, content).await;
    }
    fn answer(&self) {
        self.control.send(Control::Release).unwrap();
    }
}

#[tokio::test]
async fn is_not_undone_by_the_answer_to_an_earlier_query() {
    for asked in [CONTACT_PN, CONTACT_LID] {
        for from in [CONTACT_PN, CONTACT_LID] {
            let cases = [
                ("add", change("add", from, 7), vec![0, 4, 7]),
                ("remove", change("remove", from, 4), vec![0]),
                ("update", change("update", from, 4), vec![0]),
                ("empty update", vec![BinaryNode::new("update")], vec![0]),
            ];
            for (tag, content, devices) in cases {
                timeout(Duration::from_secs(10), async {
                    let (t, query) = with_slow_query(&[asked, OTHER_PN], true, false, None).await;
                    t.notify_with(from, content, &devices).await;
                    t.answer();
                    query.await.unwrap();
                    let case = format!("{tag} for {from}, asked {asked}");
                    assert_eq!(t.devices(asked).await, devices, "{case}");
                    // Now it is cached, and the list of the other user always was.
                    assert_eq!(t.devices(asked).await, devices, "{case}");
                    assert_eq!(t.devices(OTHER_PN).await, [0, 4], "{case}");
                    assert_eq!(
                        t.lookups(),
                        [owned(&[asked, OTHER_PN]), owned(&[asked])],
                        "{case}"
                    );
                    t.end().await;
                })
                .await
                .unwrap();
            }
        }
    }
}

#[derive(Default)]
struct AppCache {
    lists: Mutex<HashMap<String, Vec<Device>>>,
    empty_saves: Mutex<usize>,
}
#[derive(Clone, Default)]
struct SharedCache(Arc<AppCache>);
impl baileys_rs::devices::Store for SharedCache {
    fn get<'a>(&'a self, user: &'a str) -> BoxFuture<'a, Option<Vec<Device>>> {
        Box::pin(async move { self.0.lists.lock().unwrap().get(user).cloned() })
    }
    fn set<'a>(&'a self, user: &'a str, devices: Vec<Device>) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.0
                .lists
                .lock()
                .unwrap()
                .insert(user.to_owned(), devices);
        })
    }
    fn del<'a>(&'a self, user: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.0.lists.lock().unwrap().remove(user);
        })
    }
    fn flush_all(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move { self.0.lists.lock().unwrap().clear() })
    }
    fn set_many<'a>(&'a self, entries: &'a [(String, Vec<Device>)]) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if entries.is_empty() {
                *self.0.empty_saves.lock().unwrap() += 1;
            }
            for (user, devices) in entries {
                self.0
                    .lists
                    .lock()
                    .unwrap()
                    .insert(user.clone(), devices.clone());
            }
        })
    }
}

#[tokio::test]
async fn does_not_save_an_empty_list_of_changes_in_a_cache_of_the_app() {
    timeout(Duration::from_secs(10), async {
        let cache = SharedCache::default();
        let (t, query) = with_slow_query(
            &[CONTACT_PN],
            true,
            false,
            Some(ExternalStore::new(cache.clone())),
        )
        .await;
        t.notify_with(CONTACT_PN, change("remove", CONTACT_PN, 4), &[0])
            .await;
        t.answer();
        assert_eq!(query.await.unwrap(), [0, 4]);
        assert_eq!(t.devices(CONTACT_PN).await, [0]);
        assert_eq!(cache.0.lists.lock().unwrap().len(), 1);
        assert_eq!(*cache.0.empty_saves.lock().unwrap(), 0);
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn is_not_undone_when_only_the_answer_tells_whose_lid_it_named() {
    timeout(Duration::from_secs(10), async {
        let (t, query) = with_slow_query(&[CONTACT_PN, OTHER_PN], false, true, None).await;
        t.notify_with(CONTACT_LID, change("remove", CONTACT_LID, 4), &[0])
            .await;
        t.answer();
        query.await.unwrap();
        assert_eq!(t.devices(CONTACT_PN).await, [0]);
        assert_eq!(t.devices(OTHER_PN).await, [0, 4]);
        assert_eq!(
            t.lookups(),
            [owned(&[CONTACT_PN, OTHER_PN]), owned(&[CONTACT_PN])]
        );
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn is_not_undone_when_it_names_the_user_by_a_hash() {
    timeout(Duration::from_secs(10), async {
        let (t, query) = with_slow_query(&[CONTACT_PN, OTHER_PN], false, false, None).await;
        let hash = baileys_rs::devices::contact_hash("5511888888888");
        t.notify_with(
            "s.whatsapp.net",
            vec![BinaryNode::new("update").attr("hash", hash)],
            &[0],
        )
        .await;
        t.answer();
        query.await.unwrap();
        assert_eq!(t.devices(CONTACT_PN).await, [0]);
        assert_eq!(t.devices(OTHER_PN).await, [0, 4]);
        assert_eq!(
            t.lookups(),
            [owned(&[CONTACT_PN, OTHER_PN]), owned(&[CONTACT_PN])]
        );
        t.end().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn adds_a_device_once_when_named_by_both_addresses_and_keeps_a_hosted_one_hosted() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let t = harness(store(&temp), &[0], Options::default()).await;
        t.socket
            .get_usync_devices(&owned(&[CONTACT_PN, CONTACT_LID]), false, false)
            .await
            .unwrap();
        let jids = [
            with_device(CONTACT_PN, 7),
            with_device(CONTACT_LID, 7),
            "5511888888888:99@hosted".to_owned(),
        ];
        t.notify(
            CONTACT_PN,
            Some(CONTACT_LID),
            vec![
                BinaryNode::new("add").with_content(NodeContent::Children(
                    jids.iter()
                        .map(|jid| BinaryNode::new("device").attr("jid", jid))
                        .collect(),
                )),
            ],
        )
        .await;
        let cached = |jid: &'static str| {
            let socket = t.socket.clone();
            async move {
                socket
                    .get_usync_devices(&[jid.to_owned()], true, false)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|d| d.jid)
                    .collect::<Vec<_>>()
            }
        };
        assert_eq!(
            cached(CONTACT_PN).await,
            [CONTACT_PN.to_owned(), jids[0].clone(), jids[2].clone()]
        );
        assert_eq!(
            cached(CONTACT_LID).await,
            [
                CONTACT_LID.to_owned(),
                jids[1].clone(),
                "222222222222222:99@hosted.lid".to_owned()
            ]
        );
        assert_eq!(t.lookups().len(), 1);
        t.end().await;
    })
    .await
    .unwrap();
}

/// Upstream: "the next message asks again". A list that was cached and
/// changes while a query that skips the cache runs is dropped by its answer.
#[tokio::test]
async fn a_list_that_changes_during_a_query_is_asked_again() {
    timeout(Duration::from_secs(10), async {
        let (t, query) = slow_query(&[CONTACT_PN], true, false, None, Some(CONTACT_PN)).await;
        t.notify_with(CONTACT_PN, change("add", CONTACT_PN, 7), &[0, 4, 7])
            .await;
        t.answer();
        assert_eq!(query.await.unwrap(), [0, 4]);
        assert_eq!(t.devices(CONTACT_PN).await, [0, 4, 7]);
        assert_eq!(t.lookups(), [owned(&[CONTACT_PN]), owned(&[CONTACT_PN])]);
        t.end().await;
    })
    .await
    .unwrap();
}
