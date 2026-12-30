//! Upstream master's pre-key uploads at login (#3450, 6c0ced8b,
//! `__tests__/Socket/pre-key-reconnect.test.ts`).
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
