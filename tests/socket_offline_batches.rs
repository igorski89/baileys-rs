//! Upstream 7.2.1 (#3014): the server delivers the offline catch-up one batch
//! per `offline_batch` request and holds the rest, live stanzas included, until
//! asked again. The next batch is asked for once the current one has gone quiet
//! for 100 ms, until the `<offline>` end marker.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::{Contact, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    socket::{Config, Socket},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    time::{Duration, sleep, timeout},
};

fn ib(child: BinaryNode) -> BinaryNode {
    BinaryNode::new("ib").with_content(NodeContent::Children(vec![child]))
}
fn notification(id: &str, offline: bool) -> BinaryNode {
    let node = BinaryNode::new("notification")
        .attr("from", "@s.whatsapp.net")
        .attr("id", id)
        .attr("type", "unhandled_test_type")
        .attr("t", "1700000000");
    if offline {
        node.attr("offline", "1")
    } else {
        node
    }
}
/// Read until the client has been quiet for 300 ms, answering queries, and
/// count the `offline_batch` requests.
async fn batch_requests(peer: &mut Peer) -> usize {
    let mut requests = 0;
    while let Ok(node) = timeout(Duration::from_millis(300), peer.read()).await {
        if node.tag == "ib" {
            if let Some(batch) = node.child("offline_batch") {
                assert_eq!(batch.attrs["count"], "100");
                requests += 1;
            }
        } else if node.tag == "iq" {
            peer.result(&node).await;
        }
    }
    requests
}

#[tokio::test]
async fn offline_batches_are_requested_until_the_catch_up_ends() {
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Config {
            url: format!("ws://{}", listener.local_addr().unwrap()),
            initialize_session: false,
            fire_init_queries: false,
            announce_presence_on_connect: false,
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
            ..Default::default()
        });
        store.save_credentials(&creds).unwrap();
        let (done, finished) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "100@lid"))
                .await;
            assert_eq!(batch_requests(&mut peer).await, 0);
            // The first batch is asked for on offline_preview.
            peer.send(ib(BinaryNode::new("offline_preview")
                .attr("count", "250")
                .attr("message", "200")
                .attr("receipt", "50")))
                .await;
            assert_eq!(batch_requests(&mut peer).await, 1);
            // A batch arriving in pieces less than 100 ms apart is one batch:
            // the next request follows only once it has gone quiet.
            // Five pieces 50 ms apart span 200 ms: only a quiet time that
            // restarts with each piece yields a single request.
            for i in 0..5 {
                peer.send(notification(&format!("A{i}"), true)).await;
                sleep(Duration::from_millis(50)).await;
            }
            assert_eq!(batch_requests(&mut peer).await, 1);
            peer.send(notification("B0", true)).await;
            assert_eq!(batch_requests(&mut peer).await, 1);
            // Live stanzas do not count.
            peer.send(notification("LIVE", false)).await;
            assert_eq!(batch_requests(&mut peer).await, 0);
            // After the end marker no batch is asked for.
            peer.send(ib(BinaryNode::new("offline").attr("count", "4")))
                .await;
            peer.send(notification("LATE", true)).await;
            assert_eq!(batch_requests(&mut peer).await, 0);
            done.send(()).unwrap();
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store).await.unwrap();
        finished.await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
