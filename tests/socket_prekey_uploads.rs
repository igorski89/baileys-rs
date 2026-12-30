//! Upstream master's pre-key uploads at login (#3450, 6c0ced8b,
//! `__tests__/Socket/pre-key-reconnect.test.ts`).
#[allow(dead_code)]
#[path = "support/digest_reply.rs"]
mod digest_reply;
#[path = "support/socket_peer.rs"]
#[allow(dead_code)]
mod socket_peer;
use baileys_rs::{
    auth::{Credentials, SqliteAuthStore},
    binary::{self, BinaryNode, NodeContent},
    crypto::KeyPair,
    prekeys::PendingPreKeyUpload,
    socket::{Config, Socket},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};

fn hex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .chunks(2)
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
    let node = binary::decode(&hex(fixture["pair"][0]["stanza"].as_str().unwrap())).unwrap();
    baileys_rs::connection::configure_successful_pairing(&node, &creds)
        .unwrap()
        .apply(&mut creds);
    store.save_credentials(&creds).unwrap();
    store
}
async fn listener() -> (TcpListener, Config) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        connect_timeout: Duration::from_secs(2),
        query_timeout: Duration::from_secs(2),
        initialize_session: true,
        ..Default::default()
    };
    (listener, config)
}
fn now() -> u64 {
    baileys_rs::prekeys::now_seconds()
}
fn count_reply(count: &BinaryNode, value: &str) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &count.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("count").attr("value", value),
        ]))
}
fn error_reply(request: &BinaryNode, code: &str) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "error")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("error").attr("code", code),
        ]))
}
fn first_id(upload: &BinaryNode) -> u32 {
    let id = upload.child("list").unwrap().all_children()[0]
        .child_buffer("id")
        .unwrap()
        .to_vec();
    u32::from_be_bytes([0, id[0], id[1], id[2]])
}
/// The rest of a login after its pre-key step: `active`, then whatever
/// follows until the connection opens.
async fn rest_of_login(peer: &mut Peer) {
    let active = peer.read().await;
    assert!(active.child("active").is_some(), "{active:?}");
    peer.result(&active).await;
    loop {
        let node = peer.read().await;
        if node.child("unified_session").is_some() {
            break;
        }
        peer.send(error_reply(&node, "500")).await;
    }
}
fn set_pending(store: &SqliteAuthStore, pending: Option<PendingPreKeyUpload>, next: u32) {
    let mut creds = store.load_credentials().unwrap();
    creds.pending_pre_key_upload = pending;
    creds.next_pre_key_id = next;
    creds.first_unuploaded_pre_key_id = next;
    store.save_credentials(&creds).unwrap();
}

/// "saves that keys are sent before it sends them, and that they are
/// confirmed after it".
#[tokio::test]
async fn an_upload_is_pending_until_the_server_confirms_it() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let (listener, config) = listener().await;
        let seen = store.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            let count = peer.read().await;
            peer.send(count_reply(&count, "1")).await;
            let upload = peer.read().await;
            assert_eq!(first_id(&upload), 1);
            let creds = seen.load_credentials().unwrap();
            assert_eq!(creds.first_unuploaded_pre_key_id, 813);
            let pending = creds.pending_pre_key_upload.unwrap();
            assert!(pending.sent_at.unwrap().abs_diff(now()) < 5);
            assert_eq!(pending.since, pending.sent_at);
            peer.result(&upload).await;
            rest_of_login(&mut peer).await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(5)).await.unwrap();
        let creds = store.load_credentials().unwrap();
        assert_eq!(creds.pending_pre_key_upload, None);
        assert_eq!(creds.first_unuploaded_pre_key_id, 813);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// "repeats an unconfirmed upload even when the server now reports eight
/// keys" and "makes new keys after an earlier upload got no answer", while
/// "does not send the keys again if only the confirmation got lost".
#[tokio::test]
async fn an_unconfirmed_upload_is_repeated_with_new_keys_once_its_pause_is_over() {
    for (on_server, uploads) in [("300", true), ("406", false)] {
        timeout(Duration::from_secs(8), async {
            let temp = tempfile::tempdir().unwrap();
            let store = store(&temp);
            store.transaction(|tx| tx.allocate_prekeys(812)).unwrap();
            let since = now() - 3 * 3600;
            let sent = now() - 3600;
            let mut creds = store.load_credentials().unwrap();
            creds.pending_pre_key_upload = Some(PendingPreKeyUpload {
                since: Some(since),
                sent_at: Some(sent),
            });
            creds.first_unuploaded_pre_key_id = 813;
            store.save_credentials(&creds).unwrap();
            let (listener, config) = listener().await;
            let seen = store.clone();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success")).await;
                let count = peer.read().await;
                peer.send(count_reply(&count, on_server)).await;
                if uploads {
                    let upload = peer.read().await;
                    assert_eq!(first_id(&upload), 813);
                    let pending = seen
                        .load_credentials()
                        .unwrap()
                        .pending_pre_key_upload
                        .unwrap();
                    assert_eq!(pending.since, Some(since));
                    peer.result(&upload).await;
                }
                rest_of_login(&mut peer).await;
                peer.closed().await;
            });
            let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(5)).await.unwrap();
            let creds = store.load_credentials().unwrap();
            assert_eq!(creds.pending_pre_key_upload.is_none(), uploads);
            assert_eq!(creds.next_pre_key_id, if uploads { 1625 } else { 813 });
            socket.close().await.unwrap();
            server.await.unwrap();
        })
        .await
        .unwrap();
    }
}

/// "lets a request of the server wait too": during the pause after an
/// upload without a confirmation, even a low count uploads nothing.
#[tokio::test]
async fn a_login_during_the_pause_uploads_nothing() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        store.transaction(|tx| tx.allocate_prekeys(812)).unwrap();
        set_pending(
            &store,
            Some(PendingPreKeyUpload {
                since: Some(now() - 60),
                sent_at: Some(now() - 60),
            }),
            813,
        );
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            let count = peer.read().await;
            peer.send(count_reply(&count, "1")).await;
            rest_of_login(&mut peer).await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(5)).await.unwrap();
        assert_eq!(store.load_credentials().unwrap().next_pre_key_id, 813);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master: only a busy server (429, 503) gets the keys again;
/// after any other failure they count as sent and the login goes on.
#[tokio::test]
async fn only_a_busy_server_gets_the_same_keys_again() {
    for code in ["500", "429"] {
        timeout(Duration::from_secs(8), async {
            let temp = tempfile::tempdir().unwrap();
            let store = store(&temp);
            let (listener, config) = listener().await;
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success")).await;
                let count = peer.read().await;
                peer.send(count_reply(&count, "1")).await;
                let upload = peer.read().await;
                peer.send(error_reply(&upload, code)).await;
                if code == "429" {
                    let retry = peer.read().await;
                    assert_eq!(retry.content, upload.content);
                    peer.result(&retry).await;
                }
                rest_of_login(&mut peer).await;
                peer.closed().await;
            });
            let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(5)).await.unwrap();
            let creds = store.load_credentials().unwrap();
            assert_eq!(creds.first_unuploaded_pre_key_id, 813);
            assert_eq!(creds.pending_pre_key_upload.is_some(), code == "500");
            socket.close().await.unwrap();
            server.await.unwrap();
        })
        .await
        .unwrap();
    }
}

/// A store with a confirmed batch of 812 keys, so the login's count check
/// passes and the keys are checked after the open.
fn checked_store(temp: &tempfile::TempDir) -> SqliteAuthStore {
    let store = store(temp);
    store.transaction(|tx| tx.allocate_prekeys(812)).unwrap();
    store
        .transaction(|tx| tx.mark_prekeys_uploaded(812))
        .unwrap();
    store
}
/// A login up to the digest query that follows the open.
async fn login_until_digest(peer: &mut Peer) -> BinaryNode {
    peer.send(BinaryNode::new("success")).await;
    let count = peer.read().await;
    peer.send(count_reply(&count, "500")).await;
    let active = peer.read().await;
    assert!(active.child("active").is_some(), "{active:?}");
    peer.result(&active).await;
    let media = peer.read().await;
    assert!(media.child("media_conn").is_some(), "{media:?}");
    peer.send(error_reply(&media, "500")).await;
    assert!(peer.read().await.child("unified_session").is_some());
    let digest = peer.read().await;
    assert!(digest.child("digest").is_some(), "{digest:?}");
    digest
}

/// Upstream master #3397 ("asks for the digest and uploads nothing when the
/// keys match", "uploads nothing when the second answer matches", and a
/// second difference repairs with a batch of its own at a random higher ID).
#[tokio::test]
async fn the_keys_are_checked_after_the_open_and_repaired_after_two_differences() {
    for answers in [&["match"][..], &["other", "match"], &["other", "other"]] {
        timeout(Duration::from_secs(8), async {
            let temp = tempfile::tempdir().unwrap();
            let store = checked_store(&temp);
            let creds = store.load_credentials().unwrap();
            let (listener, config) = listener().await;
            let seen = store.clone();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                let mut request = login_until_digest(&mut peer).await;
                for (i, answer) in answers.iter().enumerate() {
                    if i > 0 {
                        request = peer.read().await;
                        assert!(request.child("digest").is_some());
                    }
                    // Listed in another order than the IDs, hashed by ID.
                    let hash = if *answer == "match" {
                        digest_reply::digest_hash(&creds, &seen, &[1, 2, 812])
                    } else {
                        vec![7; 20]
                    };
                    peer.send(digest_reply::digest_reply(
                        &request,
                        &creds,
                        &[812, 1, 2],
                        hash,
                    ))
                    .await;
                }
                if answers == ["other", "other"] {
                    let upload = peer.read().await;
                    assert_eq!(upload.child("list").unwrap().all_children().len(), 812);
                    let id = upload.child("list").unwrap().all_children()[0]
                        .child_buffer("id")
                        .unwrap()
                        .to_vec();
                    assert!(u32::from_be_bytes([0, id[0], id[1], id[2]]) >= 813);
                    peer.result(&upload).await;
                }
                peer.closed().await;
            });
            let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(5)).await.unwrap();
            tokio::time::sleep(Duration::from_millis(400)).await;
            let after = store.load_credentials().unwrap();
            let repaired = answers == ["other", "other"];
            assert_eq!(after.next_pre_key_id > 813, repaired, "{answers:?}");
            assert_eq!(after.last_pre_key_repair_timestamp.is_some(), repaired);
            socket.close().await.unwrap();
            server.await.unwrap();
        })
        .await
        .unwrap();
    }
}

/// "uploads once in 6 hours, also after a restart": within the cooldown, a
/// difference is logged and nothing more is asked or uploaded. A store that
/// can't be read says nothing about the keys, so it repairs nothing either.
#[tokio::test]
async fn a_recent_repair_or_an_unreadable_store_uploads_nothing() {
    for case in ["cooldown", "unreadable"] {
        timeout(Duration::from_secs(8), async {
            let temp = tempfile::tempdir().unwrap();
            let store = checked_store(&temp);
            let mut creds = store.load_credentials().unwrap();
            if case == "cooldown" {
                creds.last_pre_key_repair_timestamp = Some(now() - 60);
                store.save_credentials(&creds).unwrap();
            } else {
                rusqlite::Connection::open(temp.path().join("auth.sqlite3"))
                    .unwrap()
                    .execute(
                        "UPDATE signal_keys SET data = x'00' WHERE category = 'pre-key' AND id = '2'",
                        [],
                    )
                    .map(|rows| assert_eq!(rows, 1))
                    .unwrap();
            }
            let (listener, config) = listener().await;
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                let request = login_until_digest(&mut peer).await;
                peer.send(digest_reply::digest_reply(
                    &request,
                    &creds,
                    &[1, 2, 812],
                    vec![7; 20],
                ))
                .await;
                // No second query and no upload.
                assert!(
                    timeout(Duration::from_millis(300), peer.read())
                        .await
                        .is_err()
                );
                peer.closed().await;
            });
            let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(5)).await.unwrap();
            tokio::time::sleep(Duration::from_millis(400)).await;
            assert_eq!(store.load_credentials().unwrap().next_pre_key_id, 813, "{case}");
            socket.close().await.unwrap();
            server.await.unwrap();
        })
        .await
        .unwrap();
    }
}

/// "drops the result after ... a new signed key": a signed key replaced
/// during the check ends it without a repair.
#[tokio::test]
async fn a_new_signed_key_during_the_check_repairs_nothing() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = checked_store(&temp);
        let creds = store.load_credentials().unwrap();
        let (listener, config) = listener().await;
        let (rotate_tx, rotate_rx) = tokio::sync::oneshot::channel::<()>();
        let (rotated_tx, rotated_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            let request = login_until_digest(&mut peer).await;
            peer.send(digest_reply::digest_reply(
                &request,
                &creds,
                &[1],
                vec![7; 20],
            ))
            .await;
            let second = peer.read().await;
            assert!(second.child("digest").is_some());
            rotate_tx.send(()).unwrap();
            let rotate = peer.read().await;
            assert!(rotate.child("rotate").is_some(), "{rotate:?}");
            peer.result(&rotate).await;
            rotated_rx.await.unwrap();
            peer.send(digest_reply::digest_reply(
                &second,
                &creds,
                &[1],
                vec![7; 20],
            ))
            .await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(5)).await.unwrap();
        rotate_rx.await.unwrap();
        socket.rotate_signed_pre_key().await.unwrap();
        rotated_tx.send(()).unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
        let after = store.load_credentials().unwrap();
        assert_eq!(after.next_pre_key_id, 813);
        assert_eq!(after.last_pre_key_repair_timestamp, None);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// "looks again after the pause": a login during the pause schedules a
/// later check, which repeats the count, uploads what the server lacks and
/// compares the keys, without a second `active` or a second open.
#[tokio::test]
async fn the_keys_are_looked_at_again_when_the_pause_ends() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let store = checked_store(&temp);
        // The pause of this upload ends in about three seconds.
        let mut creds = store.load_credentials().unwrap();
        creds.pending_pre_key_upload = Some(PendingPreKeyUpload {
            since: Some(now() - 597),
            sent_at: Some(now() - 597),
        });
        store.save_credentials(&creds).unwrap();
        let (listener, config) = listener().await;
        let seen = store.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            let request = login_until_digest(&mut peer).await;
            let hash = digest_reply::digest_hash(&creds, &seen, &[1]);
            peer.send(digest_reply::digest_reply(
                &request,
                &creds,
                &[1],
                hash.clone(),
            ))
            .await;
            let count = peer.read().await;
            assert!(count.child("count").is_some(), "{count:?}");
            peer.send(count_reply(&count, "300")).await;
            let upload = peer.read().await;
            assert_eq!(first_id(&upload), 813);
            peer.result(&upload).await;
            let digest = peer.read().await;
            assert!(digest.child("digest").is_some(), "{digest:?}");
            peer.send(digest_reply::digest_reply(&digest, &creds, &[1], hash))
                .await;
            // Nothing else: no second `active`.
            assert!(
                timeout(Duration::from_millis(300), peer.read())
                    .await
                    .is_err()
            );
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(5)).await.unwrap();
        let mut opens = 0;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        while let Ok(Ok(event)) = tokio::time::timeout_at(deadline, events.recv()).await {
            if matches!(
                event,
                baileys_rs::socket::Event::Connection(baileys_rs::socket::ConnectionState::Open)
            ) {
                opens += 1;
            }
        }
        assert!(opens <= 1, "{opens} opens");
        let creds = store.load_credentials().unwrap();
        assert_eq!(creds.next_pre_key_id, 1625);
        assert_eq!(creds.pending_pre_key_upload, None);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
