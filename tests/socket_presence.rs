#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::{Contact, KeyMutation, KeyStore, KeyValue, SqliteAuthStore, TcToken},
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    signal::mapping::{Mapping, Store},
    socket::{
        Config, Event, Socket,
        presence::{self, IgnoreJid, Presence},
    },
};
use serde_json::{Value, json};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::{net::TcpListener, time::timeout};
// Numbers are compared as printed: upstream's `0` is not `0.0`.
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/presence.json")).unwrap()
}
fn node(v: &Value) -> BinaryNode {
    let mut n = BinaryNode::new(v["tag"].as_str().unwrap());
    n.attrs = serde_json::from_value(v["attrs"].clone()).unwrap();
    if let Some(c) = v["content"].as_array() {
        n.content = Some(NodeContent::Children(c.iter().map(node).collect()));
    }
    n
}
fn value(n: &BinaryNode) -> Value {
    let mut v = json!({"tag":n.tag,"attrs":n.attrs});
    if let Some(NodeContent::Children(c)) = &n.content {
        v["content"] = json!(c.iter().map(value).collect::<Vec<_>>());
    }
    v
}
#[test]
fn presence_nodes_events_and_ignore_rules_match_original() {
    for case in fixture()["cases"].as_array().unwrap() {
        if case["kind"] == "send" {
            let me: Contact = serde_json::from_value(case["input"]["me"].clone()).unwrap();
            let kind: Presence = serde_json::from_value(case["input"]["type"].clone()).unwrap();
            let result = presence::update_node(&me, kind, case["input"]["to"].as_str());
            if case["expected"]["error"] == true {
                assert!(result.is_err(), "{case}");
                continue;
            }
            let mut nodes = vec![];
            let mut events = vec![];
            {
                let n = result.unwrap();
                if kind.is_global() {
                    events.push(json!({"name":"connection.update","data":{"isOnline":kind==Presence::Available}}));
                    if kind == Presence::Available {
                        nodes.push(json!({"tag":"unified_session"}));
                    }
                }
                nodes.push(value(&n));
            }
            assert_eq!(
                json!({"nodes":nodes,"events":events}),
                case["expected"],
                "{case}"
            );
        } else {
            let ignored = case["ignored"].as_bool().unwrap();
            let result = presence::decode(&node(&case["input"]), &IgnoreJid::new(move |_| ignored));
            if case["expected"]["error"] == true {
                assert!(result.is_err());
                continue;
            }
            let events = result
                .unwrap()
                .into_iter()
                .map(|data| json!({"name":"presence.update","data":data}))
                .collect::<Vec<_>>();
            assert_eq!(
                json!({"nodes":[],"events":events}),
                case["expected"],
                "{case}"
            );
        }
    }
}
#[test]
fn subscription_normalization_and_user_gates_match_original() {
    for case in fixture()["subscriptions"].as_array().unwrap() {
        let to = case["input"]["to"].as_str().unwrap();
        let target = presence::subscription_target(to);
        assert_eq!(
            json!(target.iter().collect::<Vec<_>>()),
            case["expected"]["lookups"]
        );
        // Upstream master #3645: a PN user first looks up its LID; a failed
        // lookup or none found subscribes to the normalised PN.
        let needs_lid = presence::subscription_needs_lid(to);
        assert_eq!(
            json!(needs_lid.iter().collect::<Vec<_>>()),
            case["expected"]["lidLookups"],
            "{case}"
        );
        let lid = needs_lid
            .and(case["input"]["lid"].as_str())
            .filter(|l| *l != "fail");
        let content = if target.is_some() {
            case["input"]["content"]
                .as_array()
                .map(|c| c.iter().map(node).collect())
                .unwrap_or_default()
        } else {
            vec![]
        };
        assert_eq!(
            json!([value(&presence::subscription_node(
                &presence::subscription_to(to, lid),
                "test-id",
                content
            ))]),
            case["expected"]["nodes"],
            "{case}"
        );
    }
}

async fn setup(online: bool, name: Option<&str>) -> (TcpListener, Config, SqliteAuthStore) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        url: format!("ws://{}", listener.local_addr().unwrap()),
        initialize_session: false,
        fire_init_queries: false,
        mark_online_on_connect: online,
        query_timeout: Duration::from_secs(3),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        ..Default::default()
    };
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: "100:2@s.whatsapp.net".into(),
        lid: Some("100@lid".into()),
        name: name.map(str::to_owned),
        ..Default::default()
    });
    store.save_credentials(&creds).unwrap();
    (listener, config, store)
}
#[tokio::test]
async fn startup_and_explicit_presence_use_saved_identity_and_online_events() {
    let future = async {
        for (announce, online) in [(true, true), (true, false), (false, true)] {
            let (listener, mut config, store) = setup(online, Some("@A@@B@")).await;
            config.announce_presence_on_connect = announce;
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success").attr("lid", "100@lid"))
                    .await;
                // Upstream master #3595 (cd707f94): one unified session at
                // open, before the presence, which doesn't send another.
                assert_eq!(peer.read().await.tag, "ib");
                if announce {
                    let n = peer.read().await;
                    assert_eq!(n.tag, "presence");
                    assert_eq!(n.attrs["name"], "AB");
                    assert_eq!(
                        n.attrs["type"],
                        if online { "available" } else { "unavailable" }
                    );
                }
                let n = peer.read().await;
                assert_eq!(n.attrs["type"], "unavailable");
                assert_eq!(peer.read().await.tag, "ib");
                assert_eq!(peer.read().await.attrs["type"], "available");
                // Upstream 7.4.0 (#3642): a chatstate carries only `to`.
                for (to, kind) in [
                    ("200:3@lid", Presence::Recording),
                    ("200@hosted.lid", Presence::Composing),
                    ("200@s.whatsapp.net", Presence::Paused),
                ] {
                    let n = peer.read().await;
                    assert_eq!(
                        n,
                        presence::update_node(
                            &Contact {
                                id: "100:2@s.whatsapp.net".into(),
                                lid: Some("100@lid".into()),
                                ..Default::default()
                            },
                            kind,
                            Some(to)
                        )
                        .unwrap()
                    );
                    assert!(!n.attrs.contains_key("from"), "{n:?}");
                    assert_eq!(n.attrs["to"], to);
                }
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, store).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            socket
                .send_presence_update(Presence::Unavailable, None)
                .await
                .unwrap();
            socket
                .send_presence_update(Presence::Available, None)
                .await
                .unwrap();
            for (to, kind) in [
                ("200:3@lid", Presence::Recording),
                ("200@hosted.lid", Presence::Composing),
                ("200@s.whatsapp.net", Presence::Paused),
            ] {
                socket.send_presence_update(kind, Some(to)).await.unwrap();
            }
            assert!(
                socket
                    .send_presence_update(Presence::Composing, None)
                    .await
                    .is_err()
            );
            let actual = std::iter::from_fn(|| events.try_recv().ok())
                .filter_map(|e| {
                    if let Event::Online(v) = e {
                        Some(v)
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                if announce {
                    vec![online, false, true]
                } else {
                    vec![false, true]
                }
            );
            socket.close().await.unwrap();
            server.await.unwrap();
        }
    };
    timeout(Duration::from_secs(12), future).await.unwrap();
}
#[tokio::test]
async fn incoming_presence_bypasses_buffers_and_subscription_uses_normalized_tokens() {
    let future = async {
        let (listener, mut config, store) = setup(false, None).await;
        config.should_ignore_jid = IgnoreJid::new(|jid| jid == "group@g.us");
        Store::new(store.clone())
            .store_mappings(&[Mapping {
                pn: "200@s.whatsapp.net".into(),
                lid: "900@lid".into(),
            }])
            .unwrap();
        // Upstream v7.4.0 (e639c90a54): a row the other direction doesn't
        // confirm is no pair, so WhatsApp is asked once; an answer without a
        // LID isn't asked for again.
        store
            .set(&[baileys_rs::auth::KeyMutation::put(
                "300",
                baileys_rs::auth::KeyValue::LidMapping("930".into()),
            )])
            .unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        for (jid, timestamp) in [
            ("900@lid", now),
            ("expired@s.whatsapp.net", 0),
            ("group@g.us", now),
            ("200@hosted.lid", now),
        ] {
            store
                .set(&[KeyMutation::put(
                    jid,
                    KeyValue::Tctoken(TcToken {
                        token: vec![1, 2, 3],
                        timestamp: Some(timestamp.into()),
                        sender_timestamp: Some(9),
                        extra: Default::default(),
                    }),
                )])
                .unwrap();
        }
        let receive = fixture()["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["kind"] == "receive" && c["ignored"] == false)
            .cloned()
            .collect::<Vec<_>>();
        let expected = receive
            .iter()
            .filter(|c| c["input"]["attrs"]["from"] != "group@g.us")
            .flat_map(|c| {
                c["expected"]["events"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
            })
            .map(|e| e["data"].clone())
            .collect::<Vec<_>>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "100@lid"))
                .await;
            // Upstream 7.3.0 (4e6b2ba4): without a push name the presence still goes out,
            // only without `name`.
            assert_eq!(peer.read().await.tag, "ib");
            let presence = peer.read().await;
            assert_eq!(presence.tag, "presence");
            assert_eq!(presence.attrs["type"], "unavailable");
            assert!(!presence.attrs.contains_key("name"), "{presence:?}");
            // The explicit update below goes out too, with its unified-session marker.
            assert_eq!(peer.read().await.tag, "ib");
            let presence = peer.read().await;
            assert_eq!(presence.attrs["type"], "available");
            assert!(!presence.attrs.contains_key("name"), "{presence:?}");
            let mut ids = std::collections::BTreeSet::new();
            let mut asked_conflict = false;
            // Upstream master #3645: a PN user is subscribed through its LID
            // (the stored one, or else one looked up over USync), and user JIDs
            // go normalised.
            for (to, token) in [
                ("900@lid", true),
                ("900@lid", true),
                ("expired@s.whatsapp.net", false),
                ("group@g.us", false),
                ("200@hosted.lid", false),
                ("channel@newsletter", false),
                ("300@s.whatsapp.net", false),
                ("300@s.whatsapp.net", false),
            ] {
                let mut n = peer.read().await;
                if to == "expired@s.whatsapp.net"
                    || (to == "300@s.whatsapp.net" && !std::mem::replace(&mut asked_conflict, true))
                {
                    // No stored LID: the USync lookup, answered with none.
                    assert_eq!(n.tag, "iq", "{n:?}");
                    assert_eq!(n.attrs["xmlns"], "usync", "{n:?}");
                    peer.result(&n).await;
                    n = peer.read().await;
                }
                assert_eq!(n.tag, "presence");
                assert_eq!(n.attrs["to"], to);
                assert_eq!(n.attrs["type"], "subscribe");
                assert!(ids.insert(n.attrs["id"].clone()));
                if token {
                    assert_eq!(n.child("tctoken").unwrap().attrs["t"], now.to_string());
                    assert_eq!(
                        n.child("tctoken").unwrap().content,
                        Some(NodeContent::Bytes(vec![1, 2, 3]))
                    );
                } else {
                    assert!(n.content.is_none());
                }
            }
            for c in receive {
                peer.send(node(&c["input"])).await;
            }
            let probe = peer.read().await;
            peer.result(&probe).await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        // Drained as they come: the fixture's receive cases outnumber the
        // broadcast channel's capacity.
        let collected = tokio::spawn(async move {
            let mut presences = vec![];
            loop {
                match events.recv().await {
                    Ok(Event::PresenceUpdated(v)) => presences.push(json!(v)),
                    Ok(_) => (),
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                        panic!("lagged {n}")
                    }
                    Err(_) => break,
                }
            }
            presences
        });
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        socket.buffer_events();
        socket
            .send_presence_update(Presence::Available, None)
            .await
            .unwrap(); // no saved name: sent without one
        for to in [
            "200:3@c.us",
            "900:5@lid",
            "expired@s.whatsapp.net",
            "group@g.us",
            "200@hosted.lid",
            "channel@newsletter",
            "300@s.whatsapp.net",
            "300@s.whatsapp.net",
        ] {
            socket.presence_subscribe(to).await.unwrap();
        }
        socket
            .query(
                BinaryNode::new("iq")
                    .attr("type", "get")
                    .attr("xmlns", "probe"),
                None,
            )
            .await
            .unwrap();
        let expired = store
            .get(
                baileys_rs::auth::KeyCategory::Tctoken,
                &["expired@s.whatsapp.net".into()],
            )
            .unwrap();
        let KeyValue::Tctoken(entry) = &expired["expired@s.whatsapp.net"] else {
            panic!()
        };
        assert!(entry.token.is_empty());
        assert_eq!(entry.sender_timestamp, Some(9));
        socket.close().await.unwrap();
        server.await.unwrap();
        drop(socket);
        assert_eq!(collected.await.unwrap(), expected);
    };
    timeout(Duration::from_secs(12), future).await.unwrap();
}
// Upstream 7.4.0 (#3642, 989fa5aca7): a name change repeats the availability
// last announced (starting at `markOnlineOnConnect`) instead of a typeless
// `<presence name>`, which the server treats as available; `@` is stripped.
#[tokio::test]
async fn a_name_change_keeps_the_announced_availability() {
    use baileys_rs::{
        app_state::{ChatMutation, MutationMap},
        proto,
    };
    let future = async {
        for online in [false, true] {
            let (listener, mut config, store) = setup(online, Some("Old")).await;
            config.announce_presence_on_connect = false;
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success").attr("lid", "100@lid"))
                    .await;
                assert_eq!(peer.read().await.tag, "ib");
                let expected = |n: &BinaryNode, kind: &str, name: &str| {
                    assert_eq!(n.tag, "presence", "{n:?}");
                    assert_eq!(n.attrs.get("type").map(String::as_str), Some(kind), "{n:?}");
                    assert_eq!(n.attrs.get("name").map(String::as_str), Some(name), "{n:?}");
                };
                let n = peer.read().await;
                expected(&n, if online { "available" } else { "unavailable" }, "New");
                // An explicit presence changes what the next name change
                // repeats; coming online shares the session first.
                let mut n = peer.read().await;
                if n.tag == "ib" {
                    n = peer.read().await;
                }
                assert_eq!(
                    n.attrs.get("type").map(String::as_str),
                    Some(if online { "unavailable" } else { "available" }),
                    "{n:?}"
                );
                let n = peer.read().await;
                expected(
                    &n,
                    if online { "unavailable" } else { "available" },
                    "Newer",
                );
                peer.closed().await;
            });
            let (socket, _events) = Socket::connect(config, store).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            let rename = |name: &str| {
                let mut mutations = MutationMap::new();
                mutations.insert(
                    "name".into(),
                    ChatMutation {
                        index: json!(["setting_pushName"]),
                        sync_action: proto::SyncActionData {
                            value: Some(proto::SyncActionValue {
                                push_name_setting: Some(
                                    proto::sync_action_value::PushNameSetting {
                                        name: Some(name.into()),
                                    },
                                ),
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                        operation: 0,
                    },
                );
                mutations
            };
            socket
                .apply_app_state_mutations(&rename("N@ew@"), false)
                .await
                .unwrap();
            socket
                .send_presence_update(
                    if online {
                        Presence::Unavailable
                    } else {
                        Presence::Available
                    },
                    None,
                )
                .await
                .unwrap();
            socket
                .apply_app_state_mutations(&rename("Newer"), false)
                .await
                .unwrap();
            socket.close().await.unwrap();
            server.await.unwrap();
        }
    };
    timeout(Duration::from_secs(10), future).await.unwrap();
}
