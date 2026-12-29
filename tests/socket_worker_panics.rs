//! Rust-only: a panicking socket worker closes the connection with status 500
//! instead of dying silently while the socket stays open.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::{Contact, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    calls::{self, Cache, OfferCache},
    crypto::KeyPair,
    socket::{Config, ConnectionState, Event, Socket, presence::IgnoreJid},
};
use futures_util::future::BoxFuture;
use socket_peer::{Peer, ROOT_PRIVATE};
use std::time::Duration;
use tokio::{net::TcpListener, sync::broadcast, time::timeout};

async fn setup() -> (TcpListener, Config, SqliteAuthStore) {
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
        id: "100@s.whatsapp.net".into(),
        lid: Some("100@lid".into()),
        ..Default::default()
    });
    store.save_credentials(&creds).unwrap();
    (listener, config, store)
}

async fn closed(events: &mut broadcast::Receiver<Event>) -> (u16, String) {
    loop {
        if let Event::Connection(ConnectionState::Closed {
            code,
            message,
            initiated_by: None,
        }) = events.recv().await.unwrap()
        {
            return (code, message);
        }
    }
}

struct PanickingCache;
impl OfferCache for PanickingCache {
    fn get<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<calls::Event>, calls::Error>> {
        Box::pin(async { panic!("call cache panicked") })
    }
    fn set<'a>(&'a self, _: &'a str, _: calls::Event) -> BoxFuture<'a, Result<(), calls::Error>> {
        Box::pin(async { panic!("call cache panicked") })
    }
    fn delete<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<(), calls::Error>> {
        Box::pin(async { panic!("call cache panicked") })
    }
}

fn offer(offline: bool) -> BinaryNode {
    let mut call = BinaryNode::new("call")
        .attr("from", "200@s.whatsapp.net")
        .attr("id", "CALLNODE")
        .attr("t", "1700000000");
    if offline {
        call = call.attr("offline", "1");
    }
    call.with_content(NodeContent::Children(vec![
        BinaryNode::new("offer")
            .attr("call-id", "CALL")
            .attr("call-creator", "200@s.whatsapp.net"),
    ]))
}

/// The peer sends `stanza` after login and holds the connection until the
/// socket has reported its close.
async fn panic_closes(
    config: Config,
    store: SqliteAuthStore,
    listener: TcpListener,
    stanza: BinaryNode,
) -> (u16, String, ConnectionState) {
    let (done, finished) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        peer.send(BinaryNode::new("success").attr("lid", "100@lid"))
            .await;
        assert_eq!(peer.read().await.tag, "ib");
        peer.send(stanza).await;
        let _ = finished.await;
    });
    let (socket, mut events) = Socket::connect(config, store).await.unwrap();
    let (code, message) = closed(&mut events).await;
    done.send(()).unwrap();
    server.await.unwrap();
    (code, message, socket.state())
}

#[tokio::test]
async fn a_panicking_call_worker_closes_the_connection() {
    let future = async {
        let (listener, mut config, store) = setup().await;
        config.call_offer_cache = Some(Cache::new(PanickingCache));
        let (code, message, state) = panic_closes(config, store, listener, offer(false)).await;
        assert_eq!(code, 500);
        assert_eq!(message, "Internal error: the call worker panicked");
        assert!(matches!(state, ConnectionState::Closed { code: 500, .. }));
    };
    timeout(Duration::from_secs(12), future).await.unwrap();
}

#[tokio::test]
async fn a_panicking_offline_handler_closes_the_connection() {
    let future = async {
        let (listener, mut config, store) = setup().await;
        config.call_offer_cache = Some(Cache::new(PanickingCache));
        let (code, message, _) = panic_closes(config, store, listener, offer(true)).await;
        assert_eq!(code, 500);
        assert_eq!(message, "Internal error: the call worker panicked");
    };
    timeout(Duration::from_secs(12), future).await.unwrap();
}

#[tokio::test]
async fn a_panicking_connection_actor_reports_the_close() {
    let future = async {
        let (listener, mut config, store) = setup().await;
        config.should_ignore_jid = IgnoreJid::new(|jid| {
            if jid == "300@s.whatsapp.net" {
                panic!("ignore callback panicked");
            }
            false
        });
        let presence = BinaryNode::new("presence")
            .attr("from", "300@s.whatsapp.net")
            .attr("type", "available");
        let (code, message, state) = panic_closes(config, store, listener, presence).await;
        assert_eq!(code, 500);
        assert_eq!(message, "Internal error: the connection worker panicked");
        assert!(matches!(state, ConnectionState::Closed { code: 500, .. }));
    };
    timeout(Duration::from_secs(12), future).await.unwrap();
}
