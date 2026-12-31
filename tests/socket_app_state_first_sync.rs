//! Upstream master #3273 and #3291 (`newAppStateChunkHandler`'s
//! `isFirstSync`): a collection synced for the first time holds past chat
//! deletions and clears, and the chat may have new messages since, so they
//! are skipped; once the collection was synced, they are reported.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    app_state::{self, KeyProvider, PatchCreate},
    auth::{Contact, KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    proto,
    socket::{Config, Event, Socket},
};
use prost::Message as _;
use socket_peer::{Peer, ROOT_PRIVATE};
use std::time::Duration;
use tokio::{net::TcpListener, time::timeout};

fn reply(request: &BinaryNode, patches: Vec<proto::SyncdPatch>) -> BinaryNode {
    let wanted = request.child("sync").unwrap().child("collection").unwrap();
    let collection = BinaryNode::new("collection")
        .attr("name", wanted.attrs["name"].clone())
        .attr("has_more_patches", "false")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("patches").with_content(NodeContent::Children(
                patches
                    .into_iter()
                    .map(|p| {
                        BinaryNode::new("patch").with_content(NodeContent::Bytes(p.encode_to_vec()))
                    })
                    .collect(),
            )),
        ]));
    BinaryNode::new("iq")
        .attr("type", "result")
        .attr("id", request.attrs["id"].clone())
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("sync").with_content(NodeContent::Children(vec![collection])),
        ]))
}

fn action(index: [&str; 4], value: proto::SyncActionValue) -> PatchCreate {
    PatchCreate {
        name: "regular_high".into(),
        index: index
            .iter()
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .collect(),
        sync_action: value,
        api_version: 6,
        operation: proto::syncd_mutation::SyncdOperation::Set as i32,
    }
}

fn delete(chat: &str) -> PatchCreate {
    action(
        ["deleteChat", chat, "1", ""],
        proto::SyncActionValue {
            delete_chat_action: Some(Default::default()),
            ..Default::default()
        },
    )
}

fn clear(chat: &str) -> PatchCreate {
    action(
        ["clearChat", chat, "1", "0"],
        proto::SyncActionValue {
            clear_chat_action: Some(proto::sync_action_value::ClearChatAction {
                message_range: Some(proto::sync_action_value::SyncActionMessageRange {
                    last_message_timestamp: Some(1_700_000_000),
                    ..Default::default()
                }),
            }),
            ..Default::default()
        },
    )
}

fn pin(chat: &str) -> PatchCreate {
    action(
        ["pin_v1", chat, "", ""],
        proto::SyncActionValue {
            pin_action: Some(proto::sync_action_value::PinAction { pinned: Some(true) }),
            timestamp: Some(1_700_000_000_000),
            ..Default::default()
        },
    )
}

#[derive(Debug, Default, PartialEq)]
struct Seen {
    deleted: Vec<String>,
    cleared: Vec<(String, bool)>,
    pinned: Vec<String>,
}

fn take(events: &mut tokio::sync::broadcast::Receiver<Event>) -> Seen {
    let mut seen = Seen::default();
    while let Ok(event) = events.try_recv() {
        eprintln!("DEBUG all {event:?}");
        match event {
            Event::ChatsDeleted(ids) => seen.deleted.extend(ids.into_iter().flatten()),
            Event::ChatsCleared(clear) => seen.cleared.push((clear.id, clear.keep_starred)),
            Event::ChatsUpdated(chats) => seen.pinned.extend(
                chats
                    .into_iter()
                    .filter(|c| c.pinned.is_some())
                    .map(|c| c.id),
            ),
            other => eprintln!("DEBUG event {other:?}"),
        }
    }
    seen
}

#[tokio::test]
async fn a_first_sync_skips_past_deletions_and_clears_and_a_later_one_reports_them() {
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Config {
            url: format!("ws://{}", listener.local_addr().unwrap()),
            initialize_session: false,
            fire_init_queries: false,
            announce_presence_on_connect: false,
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
            id: "100:7@s.whatsapp.net".into(),
            ..Default::default()
        });
        // Not a first login: no startup sync runs.
        creds.account_sync_counter = 1;
        creds.my_app_state_key_id = Some("AQID".into());
        store
            .set(&[KeyMutation::put(
                "AQID",
                KeyValue::AppStateSyncKey(proto::message::AppStateSyncKeyData {
                    key_data: Some(vec![7; 32]),
                    ..Default::default()
                }),
            )])
            .unwrap();
        store.save_credentials(&creds).unwrap();
        let provider = KeyProvider::from_store(store.clone());
        // The server's patches, numbered as it hands them out.
        let mut state = app_state::new_lthash_state();
        let mut patches = vec![];
        for (version, request) in [
            delete("1@s.whatsapp.net"),
            clear("2@s.whatsapp.net"),
            pin("3@s.whatsapp.net"),
            delete("4@s.whatsapp.net"),
            clear("5@s.whatsapp.net"),
        ]
        .into_iter()
        .enumerate()
        {
            let mut encoded = app_state::encode_patch(&request, "AQID", &state, &provider)
                .await
                .unwrap();
            encoded.patch.version = Some(proto::SyncdVersion {
                version: Some(version as u64 + 1),
            });
            state = encoded.state;
            state.version = version as u64 + 1;
            patches.push(encoded.patch);
        }
        let later = patches.split_off(3);
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            // The catch-up ends: events go out as they come.
            peer.send(
                BinaryNode::new("ib").with_content(NodeContent::Children(vec![
                    BinaryNode::new("offline").attr("count", "0"),
                ])),
            )
            .await;
            for page in [patches, later] {
                let request = loop {
                    let node = peer.read().await;
                    if node.tag == "iq"
                        && node
                            .attrs
                            .get("xmlns")
                            .is_some_and(|x| x == "w:sync:app:state")
                    {
                        break node;
                    }
                };
                peer.send(reply(&request, page)).await;
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        let collections = ["regular_high".to_string()];
        let first = socket.resync_app_state(&collections, false).await.unwrap();
        assert_eq!(first.blocked, Vec::<String>::new());
        eprintln!(
            "DEBUG outcomes {:?} gave_up {:?} mutations {}",
            first.outcomes,
            first.gave_up,
            first.mutations.len()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            take(&mut events),
            Seen {
                pinned: vec!["3@s.whatsapp.net".into()],
                ..Default::default()
            },
            "a first sync reports neither the deletion nor the clear"
        );
        socket.resync_app_state(&collections, false).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            take(&mut events),
            Seen {
                deleted: vec!["4@s.whatsapp.net".into()],
                cleared: vec![("5@s.whatsapp.net".into(), false)],
                ..Default::default()
            }
        );
        let _ = socket.close().await;
        server.abort();
    })
    .await
    .unwrap();
}
