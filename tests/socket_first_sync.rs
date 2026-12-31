//! Upstream master #3524 on a socket: the chat settings of a first sync
//! (`accountSyncCounter` 0) wait for their chat, which a history part, a
//! created group or nothing brings; a connection after the first sync, or
//! after the one that ended, keeps nothing.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    app_state::{ChatMutation, MutationMap},
    auth::{Contact, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    messages::own::ChatUpdate,
    proto,
    socket::{Config, Event, Socket},
};
use prost::Message as _;
use socket_peer::{Peer, ROOT_PRIVATE};
use std::io::Write;
use tokio::{
    net::TcpListener,
    sync::{broadcast::Receiver, mpsc},
    time::{Duration, timeout},
};

const CHAT: &str = "200@s.whatsapp.net";

fn config(listener: &TcpListener) -> Config {
    Config {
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
    }
}

fn store(counter: u32) -> SqliteAuthStore {
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: "100@s.whatsapp.net".into(),
        ..Default::default()
    });
    creds.account_sync_counter = counter;
    creds.account_settings.unarchive_chats = true;
    store.save_credentials(&creds).unwrap();
    store
}

/// A server that sends what the test hands it, on every connection.
fn serve(listener: TcpListener) -> mpsc::UnboundedSender<BinaryNode> {
    serve_with(listener, false)
}
/// `answer`: also answer app-state queries, each collection empty (upstream
/// master #3273: a first sync without history syncs app state). Such a server
/// serves one connection: its reads end with the connection.
fn serve_with(listener: TcpListener, answer: bool) -> mpsc::UnboundedSender<BinaryNode> {
    let (nodes, mut queue) = mpsc::unbounded_channel::<BinaryNode>();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let mut peer = Peer::accept(stream).await;
            peer.send(BinaryNode::new("success")).await;
            loop {
                tokio::select! {
                    queued = queue.recv() => match queued {
                        // the next connection takes the queue
                        Some(node) if node.tag == "next-connection" => break,
                        Some(node) => peer.send(node).await,
                        None => return,
                    },
                    // Upstream master #3273: a first sync without history
                    // syncs app state; every collection is empty here.
                    node = peer.read(), if answer => {
                        if node.tag == "iq"
                            && node.attrs.get("xmlns").is_some_and(|x| x == "w:sync:app:state")
                        {
                            let name = node.child("sync").unwrap().child("collection").unwrap().attrs["name"].clone();
                            peer.send(
                                BinaryNode::new("iq")
                                    .attr("type", "result")
                                    .attr("id", node.attrs["id"].clone())
                                    .with_content(NodeContent::Children(vec![BinaryNode::new("sync")
                                        .with_content(NodeContent::Children(vec![BinaryNode::new("collection")
                                            .attr("name", name)
                                            .attr("version", "0")]))])),
                            )
                            .await;
                        }
                    }
                }
            }
        }
    });
    nodes
}

/// A history part from our phone with these chats.
fn history(id: &str, chats: &[&str]) -> BinaryNode {
    let history = proto::HistorySync {
        sync_type: 3,
        conversations: chats
            .iter()
            .map(|chat| proto::Conversation {
                id: (*chat).into(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let mut zlib = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    zlib.write_all(&history.encode_to_vec()).unwrap();
    let message = proto::Message {
        protocol_message: Some(Box::new(proto::message::ProtocolMessage {
            r#type: Some(proto::message::protocol_message::Type::HistorySyncNotification as i32),
            history_sync_notification: Some(proto::message::HistorySyncNotification {
                sync_type: Some(3),
                initial_hist_bootstrap_inline_payload: Some(zlib.finish().unwrap()),
                chunk_order: Some(0),
                ..Default::default()
            }),
            ..Default::default()
        })),
        ..Default::default()
    };
    BinaryNode::new("message")
        .attr("id", id)
        .attr("from", "100@s.whatsapp.net")
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("plaintext").with_content(NodeContent::Bytes(message.encode_to_vec())),
        ]))
}

/// A text from the contact at `t`.
fn text(id: &str, t: u64) -> BinaryNode {
    BinaryNode::new("message")
        .attr("id", id)
        .attr("from", CHAT)
        .attr("t", t.to_string())
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("plaintext").with_content(NodeContent::Bytes(
                proto::Message {
                    conversation: Some("hi".into()),
                    ..Default::default()
                }
                .encode_to_vec(),
            )),
        ]))
}

fn group_created(id: &str) -> BinaryNode {
    let group = BinaryNode::new("group")
        .attr("id", id.trim_end_matches("@g.us"))
        .attr("subject", "Created")
        .attr("creation", "1699999000")
        .attr("creator", "300@lid")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("participant").attr("jid", "300@lid"),
        ]));
    BinaryNode::new("notification")
        .attr("id", "CREATE")
        .attr("from", id)
        .attr("type", "w:gp2")
        .attr("t", "1700000000")
        .attr("participant", "300@lid")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("create").with_content(NodeContent::Children(vec![group])),
        ]))
}

fn mutation(kind: &str, id: &str, value: proto::SyncActionValue) -> MutationMap {
    let mut mutations = MutationMap::new();
    mutations.insert(
        "test".into(),
        ChatMutation {
            index: serde_json::json!([kind, id]),
            sync_action: proto::SyncActionData {
                value: Some(value),
                ..Default::default()
            },
            operation: 0,
        },
    );
    mutations
}

fn mute(id: &str, end: i64) -> MutationMap {
    mutation(
        "mute",
        id,
        proto::SyncActionValue {
            mute_action: Some(proto::sync_action_value::MuteAction {
                muted: Some(true),
                mute_end_timestamp: Some(end),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
}

fn archive(id: &str, last: i64) -> MutationMap {
    mutation(
        "archive",
        id,
        proto::SyncActionValue {
            archive_chat_action: Some(proto::sync_action_value::ArchiveChatAction {
                archived: Some(true),
                message_range: Some(proto::sync_action_value::SyncActionMessageRange {
                    last_message_timestamp: Some(last),
                    ..Default::default()
                }),
            }),
            ..Default::default()
        },
    )
}

/// What an event says about one chat's mute and archive, as chat updates:
/// a setting goes out on its own, or in the chat of the same buffer.
fn about(event: Event, id: &str) -> Vec<ChatUpdate> {
    let chats = match event {
        Event::ChatsUpdated(list) => return list.into_iter().filter(|u| u.id == id).collect(),
        Event::MessagingHistorySet(set) => set.data.chats,
        Event::ChatsUpserted(chats) => chats,
        _ => return vec![],
    };
    chats
        .into_iter()
        .filter(|c| c.conversation.id == id)
        .map(|c| {
            // a value the buffer joined in can stay a runtime field
            let runtime = |field: &str| c.runtime_fields.get(field).cloned();
            ChatUpdate {
                id: id.into(),
                mute_end_time: c
                    .conversation
                    .mute_end_time
                    .map(|t| t as f64)
                    .or_else(|| runtime("muteEndTime").and_then(|v| v.as_f64()))
                    .map(Some),
                archived: c
                    .conversation
                    .archived
                    .or_else(|| runtime("archived").and_then(|v| v.as_bool())),
                ..Default::default()
            }
        })
        .collect()
}

/// The chat updates of one chat that come within `limit`.
async fn chat_updates(events: &mut Receiver<Event>, id: &str, limit: Duration) -> Vec<ChatUpdate> {
    let mut updates = vec![];
    let _ = timeout(limit, async {
        loop {
            if let Ok(event) = events.recv().await {
                updates.extend(about(event, id));
            }
        }
    })
    .await;
    updates
}

/// Waits for an event, keeping the chat updates of `id` seen on the way.
async fn until(
    events: &mut Receiver<Event>,
    id: &str,
    done: impl Fn(&Event) -> bool,
) -> Vec<ChatUpdate> {
    let mut updates = vec![];
    timeout(Duration::from_secs(5), async {
        loop {
            let event = events.recv().await.unwrap();
            let last = done(&event);
            updates.extend(about(event, id));
            if last {
                return;
            }
        }
    })
    .await
    .expect("the event");
    updates
}

fn muted(updates: &[ChatUpdate], end: f64) -> bool {
    updates
        .iter()
        .any(|u| u.mute_end_time == Some(Some(end)) && u.conditional.is_none())
}

#[tokio::test]
async fn a_first_sync_setting_follows_its_chat_from_a_later_history_part() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = config(&listener);
    let server = serve(listener);
    let (socket, mut events) = Socket::connect(config, store(0)).await.unwrap();
    socket
        .apply_app_state_mutations(&mute(CHAT, 7), true)
        .await
        .unwrap();
    // nothing goes out before the chat
    assert!(
        chat_updates(&mut events, CHAT, Duration::from_millis(200))
            .await
            .is_empty()
    );
    server.send(history("HISTORY", &[CHAT])).unwrap();
    let mut after = until(&mut events, CHAT, |e| {
        matches!(e, Event::MessagingHistorySet(_))
    })
    .await;
    after.extend(chat_updates(&mut events, CHAT, Duration::from_millis(500)).await);
    assert!(muted(&after, 7.0), "{after:?}");
    socket.close().await.unwrap();
}

#[tokio::test]
async fn a_connection_after_the_first_sync_keeps_nothing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = config(&listener);
    let server = serve(listener);
    let (socket, mut events) = Socket::connect(config, store(1)).await.unwrap();
    socket
        .apply_app_state_mutations(&mute(CHAT, 7), true)
        .await
        .unwrap();
    // as before: the conditional update goes out at once
    let before = chat_updates(&mut events, CHAT, Duration::from_millis(300)).await;
    assert!(
        before
            .iter()
            .any(|u| u.mute_end_time == Some(Some(7.0)) && u.conditional.is_some()),
        "{before:?}"
    );
    server.send(history("HISTORY", &[CHAT])).unwrap();
    let mut after = until(&mut events, CHAT, |e| {
        matches!(e, Event::MessagingHistorySet(_))
    })
    .await;
    after.extend(chat_updates(&mut events, CHAT, Duration::from_millis(300)).await);
    assert!(!muted(&after, 7.0), "{after:?}");
    socket.close().await.unwrap();
}

#[tokio::test]
async fn a_first_sync_setting_follows_a_created_group() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = config(&listener);
    let server = serve(listener);
    let (socket, mut events) = Socket::connect(config, store(0)).await.unwrap();
    socket
        .apply_app_state_mutations(&mute("group@g.us", 9), true)
        .await
        .unwrap();
    assert!(
        chat_updates(&mut events, "group@g.us", Duration::from_millis(200))
            .await
            .is_empty()
    );
    server.send(group_created("group@g.us")).unwrap();
    let mut after = until(&mut events, "group@g.us", |e| {
        matches!(e, Event::ChatsUpserted(_))
    })
    .await;
    after.extend(chat_updates(&mut events, "group@g.us", Duration::from_millis(500)).await);
    assert!(muted(&after, 9.0), "{after:?}");
    socket.close().await.unwrap();
}

#[tokio::test]
async fn a_newer_message_keeps_a_chat_out_of_the_archive() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = config(&listener);
    let server = serve(listener);
    let (socket, mut events) = Socket::connect(config, store(0)).await.unwrap();
    // archived before the message the server sends next
    socket
        .apply_app_state_mutations(&archive(CHAT, 1_600_000_000), true)
        .await
        .unwrap();
    server.send(text("NEW", 1_700_000_000)).unwrap();
    until(&mut events, CHAT, |e| {
        matches!(e, Event::MessagesUpserted(_))
    })
    .await;
    server.send(history("HISTORY", &[CHAT])).unwrap();
    let before = until(&mut events, CHAT, |e| {
        matches!(e, Event::MessagingHistorySet(_))
    })
    .await;
    let after = chat_updates(&mut events, CHAT, Duration::from_millis(500)).await;
    assert!(
        !before
            .iter()
            .chain(&after)
            .any(|u| u.archived == Some(true)),
        "{before:?} {after:?}"
    );
    socket.close().await.unwrap();
}

#[tokio::test]
async fn what_waits_ends_with_its_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = config(&listener);
    let server = serve(listener);
    let (socket, mut events) = Socket::new(config, store(0)).unwrap();
    socket.open().await.unwrap();
    socket.wait_for_open(Duration::from_secs(3)).await.unwrap();
    socket
        .apply_app_state_mutations(&mute(CHAT, 7), true)
        .await
        .unwrap();
    socket.disconnect().await.unwrap();
    server.send(BinaryNode::new("next-connection")).unwrap();
    socket.open().await.unwrap();
    socket.wait_for_open(Duration::from_secs(3)).await.unwrap();
    // the next connection of a first sync waits again, from nothing
    socket
        .apply_app_state_mutations(&mute("201@s.whatsapp.net", 8), true)
        .await
        .unwrap();
    server
        .send(history("HISTORY", &[CHAT, "201@s.whatsapp.net"]))
        .unwrap();
    let mut updates = vec![];
    timeout(Duration::from_secs(5), async {
        while !muted(&updates, 8.0) {
            if let Ok(event) = events.recv().await {
                updates.extend(about(event.clone(), "201@s.whatsapp.net"));
                updates.extend(about(event, CHAT));
            }
        }
    })
    .await
    .expect("the setting of this connection");
    updates.extend(chat_updates(&mut events, CHAT, Duration::from_millis(300)).await);
    assert!(!muted(&updates, 7.0), "{updates:?}");
    socket.destroy().await.unwrap();
}

#[tokio::test]
async fn chats_are_forgotten_once_the_first_sync_is_counted() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = config(&listener);
    config.history_policy = baileys_rs::history::Policy::new(|_| true);
    let server = serve_with(listener, true);
    let auth = store(0);
    // the first sync waits for history (20 s at most)
    server
        .send(
            BinaryNode::new("ib")
                .with_content(NodeContent::Children(vec![BinaryNode::new("offline")])),
        )
        .unwrap();
    let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
    timeout(Duration::from_secs(3), async {
        while !matches!(events.recv().await.unwrap(), Event::PendingNotifications) {}
    })
    .await
    .unwrap();
    // a chat comes during the first sync
    server.send(group_created("group@g.us")).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(20_100)).await;
    tokio::task::yield_now().await;
    tokio::time::resume();
    timeout(Duration::from_secs(3), async {
        loop {
            if matches!(events.recv().await.unwrap(), Event::CredentialsUpdated)
                && auth.load_credentials().unwrap().account_sync_counter == 1
            {
                break;
            }
        }
    })
    .await
    .expect("the counted first sync");
    // the chat is forgotten: its setting waits for the chat to come again
    socket
        .apply_app_state_mutations(&mute("group@g.us", 9), true)
        .await
        .unwrap();
    let after = chat_updates(&mut events, "group@g.us", Duration::from_millis(300)).await;
    assert!(!muted(&after, 9.0), "{after:?}");
    socket.close().await.unwrap();
}

#[tokio::test]
async fn a_chat_deleted_by_app_state_takes_its_waiting_settings_along() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = config(&listener);
    let server = serve(listener);
    let (socket, mut events) = Socket::connect(config, store(0)).await.unwrap();
    socket
        .apply_app_state_mutations(&mute(CHAT, 7), true)
        .await
        .unwrap();
    // a delete is only emitted outside the initial sync
    socket
        .apply_app_state_mutations(
            &mutation(
                "deleteChat",
                CHAT,
                proto::SyncActionValue {
                    delete_chat_action: Some(Default::default()),
                    ..Default::default()
                },
            ),
            false,
        )
        .await
        .unwrap();
    server.send(history("HISTORY", &[CHAT])).unwrap();
    let mut after = until(&mut events, CHAT, |e| {
        matches!(e, Event::MessagingHistorySet(_))
    })
    .await;
    after.extend(chat_updates(&mut events, CHAT, Duration::from_millis(300)).await);
    assert!(!muted(&after, 7.0), "{after:?}");
    socket.close().await.unwrap();
}
