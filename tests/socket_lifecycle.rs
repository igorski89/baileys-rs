//! Upstream 7.3.1's opt-in connection lifecycle (a2121c7256): the cases of
//! `__tests__/Socket/lifecycle.test.ts`, replayed against a scripted server.
//! `Socket::connect` is upstream's default (`autoConnect` on), `Socket::new`
//! its `autoConnect: false`, `Socket::open` its `sock.connect()`.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::{Contact, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    proto,
    reconnect::{Context, Initiator, Reconnect},
    socket::{Config, ConnectionState, Disconnect, Event, Socket, SocketStatus},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{broadcast, mpsc},
    time::timeout,
};

const ME: &str = "100:5@s.whatsapp.net";

/// Accepts every connection and hands its peer to the test.
struct Server {
    peers: mpsc::UnboundedReceiver<Peer>,
}

impl Server {
    async fn peer(&mut self) -> Peer {
        timeout(Duration::from_secs(5), self.peers.recv())
            .await
            .expect("a connection")
            .unwrap()
    }
    /// No connection comes within `ms`.
    async fn none(&mut self, ms: u64) {
        assert!(
            timeout(Duration::from_millis(ms), self.peers.recv())
                .await
                .is_err(),
            "an unexpected connection"
        );
    }
}

fn serve(listener: TcpListener) -> Server {
    let (sender, peers) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let sender = sender.clone();
            tokio::spawn(async move {
                let _ = sender.send(Peer::accept(stream).await);
            });
        }
    });
    Server { peers }
}

async fn setup(logged_in: bool) -> (Server, Config, SqliteAuthStore) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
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
    };
    let store = SqliteAuthStore::in_memory().unwrap();
    if logged_in {
        log_in(&store);
    }
    (serve(listener), config, store)
}

fn log_in(store: &SqliteAuthStore) {
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: ME.into(),
        ..Default::default()
    });
    store.save_credentials(&creds).unwrap();
}

/// The server accepts the login.
async fn login(peer: &mut Peer) {
    peer.send(BinaryNode::new("success")).await;
    assert!(peer.read().await.child("unified_session").is_some());
}

/// The next connection event.
async fn connection(events: &mut broadcast::Receiver<Event>) -> ConnectionState {
    timeout(Duration::from_secs(5), async {
        loop {
            if let Event::Connection(state) = events.recv().await.unwrap() {
                return state;
            }
        }
    })
    .await
    .expect("a connection event")
}

/// No connection event is waiting.
fn no_connection(events: &mut broadcast::Receiver<Event>) {
    while let Ok(event) = events.try_recv() {
        assert!(
            !matches!(event, Event::Connection(_)),
            "unexpected {event:?}"
        );
    }
}

fn closed(code: u16, message: &str) -> ConnectionState {
    ConnectionState::Closed {
        code,
        message: message.into(),
        initiated_by: None,
    }
}

/// A close event naming who ended the connection, as upstream 7.3.1's
/// `lastDisconnect.initiatedBy`.
fn closed_by(code: u16, message: &str, initiator: Initiator) -> ConnectionState {
    ConnectionState::Closed {
        code,
        message: message.into(),
        initiated_by: Some(initiator),
    }
}

fn disconnect(code: u16, message: &str, initiated_by: Option<Initiator>) -> Option<Disconnect> {
    Some(Disconnect {
        code,
        message: message.into(),
        initiated_by,
    })
}

async fn status(socket: &Socket, wanted: SocketStatus) {
    let mut watch = socket.watch_status();
    timeout(Duration::from_secs(5), watch.wait_for(|s| *s == wanted))
        .await
        .unwrap_or_else(|_| panic!("status {wanted:?}, still {:?}", socket.status()))
        .unwrap();
}

/// A policy that records what it is asked and answers `delay`.
fn recording(delay: Option<Duration>) -> (Reconnect, Arc<Mutex<Vec<Context>>>) {
    let seen = Arc::new(Mutex::new(vec![]));
    let record = seen.clone();
    let policy = Reconnect::policy(move |context| {
        record.lock().unwrap().push(context.clone());
        delay
    });
    (policy, seen)
}

async fn run<F: std::future::Future<Output = ()>>(future: F) {
    timeout(Duration::from_secs(20), future).await.unwrap()
}

// ---- default lifecycle (Socket::connect, autoConnect omitted) ----

#[tokio::test]
async fn default_socket_connects_at_once_and_is_destroyed_when_the_connection_ends() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        let peer = server.peer().await;
        assert_eq!(socket.status(), SocketStatus::Connecting);
        assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
        drop(peer);
        assert_eq!(
            connection(&mut events).await,
            closed(428, "Connection Terminated")
        );
        // As before 7.3.1: no initiator on a default socket's close.
        assert_eq!(
            socket.last_disconnect(),
            disconnect(428, "Connection Terminated", None)
        );
        assert_eq!(socket.status(), SocketStatus::Destroyed);
        assert!(matches!(
            socket.open().await,
            Err(baileys_rs::socket::Error::Closed(428))
        ));
        server.none(200).await;
    })
    .await
}

#[tokio::test]
async fn open_on_a_default_socket_resolves_once_the_connection_opens() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, _events) = Socket::connect(config, store).await.unwrap();
        let mut peer = server.peer().await;
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!opened.is_finished());
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        assert_eq!(socket.status(), SocketStatus::Open);
        socket.open().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn a_default_socket_ignores_the_reconnect_option() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        let (policy, seen) = recording(Some(Duration::ZERO));
        config.reconnect = policy;
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        let mut peer = server.peer().await;
        login(&mut peer).await;
        drop(peer);
        while !matches!(
            connection(&mut events).await,
            ConnectionState::Closed { .. }
        ) {}
        server.none(200).await;
        assert!(seen.lock().unwrap().is_empty());
        assert_eq!(socket.status(), SocketStatus::Destroyed);
    })
    .await
}

#[tokio::test]
async fn a_default_socket_closed_by_its_caller_is_destroyed_without_an_initiator() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        let mut peer = server.peer().await;
        login(&mut peer).await;
        let mut statuses = socket.watch_status();
        socket.close().await.unwrap();
        assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
        assert_eq!(connection(&mut events).await, ConnectionState::Open);
        assert_eq!(
            connection(&mut events).await,
            closed(428, "Connection Closed")
        );
        assert_eq!(
            socket.last_disconnect(),
            disconnect(428, "Connection Closed", None)
        );
        assert_eq!(*statuses.borrow_and_update(), SocketStatus::Destroyed);
        server.none(150).await;
    })
    .await
}

#[tokio::test]
async fn disconnect_keeps_a_default_socket_and_a_later_drop_still_destroys_it() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        let mut peer = server.peer().await;
        login(&mut peer).await;
        socket.disconnect().await.unwrap();
        assert_eq!(socket.status(), SocketStatus::Closed);
        assert_eq!(
            socket.last_disconnect(),
            disconnect(428, "Disconnected", Some(Initiator::Local))
        );
        server.none(100).await;
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut second = server.peer().await;
        login(&mut second).await;
        opened.await.unwrap().unwrap();
        drop(second);
        status(&socket, SocketStatus::Destroyed).await;
        assert_eq!(
            socket.last_disconnect(),
            disconnect(428, "Connection Terminated", None)
        );
        let states: Vec<_> = std::iter::from_fn(|| match events.try_recv() {
            Ok(Event::Connection(state)) => Some(Some(state)),
            Ok(_) => Some(None),
            Err(_) => None,
        })
        .flatten()
        .collect();
        assert_eq!(
            states,
            [
                ConnectionState::Connecting,
                ConnectionState::Open,
                closed_by(428, "Disconnected", Initiator::Local),
                ConnectionState::Connecting,
                ConnectionState::Open,
                closed(428, "Connection Terminated"),
            ]
        );
        server.none(150).await;
    })
    .await
}

// ---- Socket::new (autoConnect: false) ----

#[tokio::test]
async fn a_new_socket_does_not_connect_until_open() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, mut events) = Socket::new(config, store).unwrap();
        server.none(100).await;
        assert_eq!(socket.status(), SocketStatus::Idle);
        // Not connected: queries fail at once.
        assert_eq!(socket.state(), closed(428, "Connection Closed"));
        no_connection(&mut events);
        assert_eq!(socket.last_disconnect(), None);
        let first = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        assert_eq!(socket.status(), SocketStatus::Connecting);
        // A second call while connecting shares the attempt.
        let second = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!first.is_finished() && !second.is_finished());
        login(&mut peer).await;
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
        assert_eq!(socket.status(), SocketStatus::Open);
        assert_eq!(connection(&mut events).await, ConnectionState::Open);
        server.none(100).await;
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn disconnect_keeps_the_socket_and_open_connects_it_again_with_the_same_receiver() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, mut events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        socket.disconnect().await.unwrap();
        assert_eq!(socket.status(), SocketStatus::Closed);
        assert_eq!(
            socket.last_disconnect(),
            disconnect(428, "Disconnected", Some(Initiator::Local))
        );
        server.none(100).await;
        let reopened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut second = server.peer().await;
        login(&mut second).await;
        reopened.await.unwrap().unwrap();
        assert_eq!(socket.status(), SocketStatus::Open);
        let mut states = vec![];
        for _ in 0..5 {
            states.push(connection(&mut events).await);
        }
        assert_eq!(
            states,
            [
                ConnectionState::Connecting,
                ConnectionState::Open,
                closed_by(428, "Disconnected", Initiator::Local),
                ConnectionState::Connecting,
                ConnectionState::Open,
            ]
        );
        // The same handle works on the new connection.
        let query = tokio::spawn({
            let socket = socket.clone();
            async move {
                socket
                    .query(
                        BinaryNode::new("iq")
                            .attr("to", "s.whatsapp.net")
                            .attr("type", "get")
                            .attr("xmlns", "w:p"),
                        None,
                    )
                    .await
            }
        });
        let asked = second.read().await;
        second.result(&asked).await;
        query.await.unwrap().unwrap();
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn a_new_socket_reconnects_at_once_after_the_restart_that_follows_pairing() {
    run(async {
        let (mut server, config, store) = setup(false).await;
        let (socket, mut events) = Socket::new(config, store.clone()).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        // Not paired: the first connection registers.
        assert!(peer.payload.username.is_none());
        // Pairing succeeded meanwhile (the actor saved `me`), then the restart.
        log_in(&store);
        peer.send(BinaryNode::new("stream:error").attr("code", "515"))
            .await;
        let mut second = server.peer().await;
        // The new connection logs in with what the first one saved.
        assert_eq!(second.payload.username, Some(100));
        assert_eq!(socket.status(), SocketStatus::Connecting);
        assert!(!opened.is_finished());
        login(&mut second).await;
        opened.await.unwrap().unwrap();
        assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
        assert_eq!(
            connection(&mut events).await,
            closed_by(515, "Stream Errored (restart required)", Initiator::Server)
        );
        assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
        assert_eq!(connection(&mut events).await, ConnectionState::Open);
        socket.destroy().await.unwrap();
    })
    .await
}

/// Upstream master #3666: a second 515 in a row, with no open connection in
/// between, backs off instead of reconnecting at once.
#[tokio::test]
async fn a_repeated_restart_waits_before_the_next_connection() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, _events) = Socket::new(config, store.clone()).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        peer.send(BinaryNode::new("stream:error").attr("code", "515"))
            .await;
        // The first 515 reconnects at once.
        let mut second = server.peer().await;
        second
            .send(BinaryNode::new("stream:error").attr("code", "515"))
            .await;
        // The second waits ±25 % around 2 s: at least 1.5 s.
        server.none(1400).await;
        let mut third = server.peer().await;
        login(&mut third).await;
        opened.await.unwrap().unwrap();
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn the_policy_is_asked_after_a_drop_and_its_delay_is_kept() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        let (policy, seen) = recording(Some(Duration::from_millis(150)));
        config.reconnect = policy;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        drop(peer);
        status(&socket, SocketStatus::Reconnecting).await;
        let first = seen.lock().unwrap()[0].clone();
        // Upstream master #3522: how long it was open, measured at the close.
        let open_for = first.open_for.expect("the connection opened");
        assert!(open_for < Duration::from_secs(5), "{open_for:?}");
        assert_eq!(
            first,
            Context {
                status_code: 428,
                message: "Connection Terminated".into(),
                initiated_by: Initiator::Transport,
                attempt: 1,
                is_logged_in: true,
                open_for: Some(open_for),
            }
        );
        assert_eq!(seen.lock().unwrap().len(), 1);
        // Not before the delay.
        server.none(80).await;
        let second = server.peer().await;
        drop(second);
        status(&socket, SocketStatus::Reconnecting).await;
        assert_eq!(seen.lock().unwrap()[1].attempt, 2);
        // A connection that never opened has no open time.
        assert_eq!(seen.lock().unwrap()[1].open_for, None);
        let mut third = server.peer().await;
        login(&mut third).await;
        status(&socket, SocketStatus::Open).await;
        drop(third);
        status(&socket, SocketStatus::Reconnecting).await;
        // The count starts again after a connection opened.
        assert_eq!(seen.lock().unwrap()[2].attempt, 1);
        assert_eq!(seen.lock().unwrap().len(), 3);
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn a_new_socket_stays_closed_after_a_logout_and_open_fails() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        peer.send(BinaryNode::new("failure").attr("reason", "401"))
            .await;
        assert!(matches!(
            opened.await.unwrap(),
            Err(baileys_rs::socket::Error::Closed(401))
        ));
        assert_eq!(
            socket.last_disconnect(),
            disconnect(401, "Connection Failure", Some(Initiator::Server))
        );
        server.none(200).await;
        assert_eq!(socket.status(), SocketStatus::Closed);
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn reconnect_off_does_not_reconnect() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        config.reconnect = Reconnect::Off;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        drop(peer);
        status(&socket, SocketStatus::Closed).await;
        server.none(200).await;
        assert_eq!(socket.status(), SocketStatus::Closed);
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn disconnect_cancels_a_scheduled_reconnect_without_a_close_event() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        config.reconnect = Reconnect::policy(|_| Some(Duration::from_millis(200)));
        let (socket, mut events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        drop(peer);
        status(&socket, SocketStatus::Reconnecting).await;
        socket.disconnect().await.unwrap();
        assert_eq!(socket.status(), SocketStatus::Closed);
        server.none(350).await;
        assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
        assert_eq!(connection(&mut events).await, ConnectionState::Open);
        assert_eq!(
            connection(&mut events).await,
            closed_by(428, "Connection Terminated", Initiator::Transport)
        );
        no_connection(&mut events);
        // open() reconnects at once, with the count started again.
        let reopened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut second = server.peer().await;
        login(&mut second).await;
        reopened.await.unwrap().unwrap();
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn open_while_reconnecting_connects_at_once() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        let (policy, seen) = recording(Some(Duration::from_secs(60)));
        config.reconnect = policy;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        drop(peer);
        status(&socket, SocketStatus::Reconnecting).await;
        let reopened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let second = server.peer().await;
        drop(second);
        status(&socket, SocketStatus::Reconnecting).await;
        // open() started the count again.
        assert_eq!(seen.lock().unwrap()[1].attempt, 1);
        assert!(!reopened.is_finished());
        socket.disconnect().await.unwrap();
        assert!(matches!(
            reopened.await.unwrap(),
            Err(baileys_rs::socket::Error::Closed(428))
        ));
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn destroy_releases_the_socket_for_good() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, mut events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        let manager = socket.message_retry_manager().unwrap();
        manager
            .add_recent_message("200@s.whatsapp.net", "KEPT", proto::Message::default())
            .unwrap();
        socket.destroy().await.unwrap();
        assert_eq!(socket.status(), SocketStatus::Destroyed);
        assert_eq!(
            socket.last_disconnect(),
            disconnect(428, "Socket destroyed", Some(Initiator::Local))
        );
        assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
        assert_eq!(connection(&mut events).await, ConnectionState::Open);
        assert_eq!(
            connection(&mut events).await,
            closed_by(428, "Socket destroyed", Initiator::Local)
        );
        // What it kept across connections is released.
        assert!(
            manager
                .get_recent_message("200@s.whatsapp.net", "KEPT")
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            socket.open().await,
            Err(baileys_rs::socket::Error::Closed(428))
        ));
        assert!(socket.send_node(BinaryNode::new("presence")).await.is_err());
        // A second destroy, and a disconnect, do nothing.
        socket.destroy().await.unwrap();
        socket.disconnect().await.unwrap();
        server.none(100).await;
        no_connection(&mut events);
    })
    .await
}

#[tokio::test]
async fn a_new_socket_keeps_its_caches_across_reconnects() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        config.reconnect = Reconnect::policy(|_| Some(Duration::ZERO));
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        let manager = socket.message_retry_manager().unwrap();
        manager
            .add_recent_message("200@s.whatsapp.net", "KEPT", proto::Message::default())
            .unwrap();
        drop(peer);
        let mut second = server.peer().await;
        login(&mut second).await;
        status(&socket, SocketStatus::Open).await;
        // Upstream keeps the retry manager until the socket is destroyed, so
        // a retry receipt for a message sent before the drop is answered.
        assert!(
            manager
                .get_recent_message("200@s.whatsapp.net", "KEPT")
                .unwrap()
                .is_some()
        );
        socket.disconnect().await.unwrap();
        assert!(
            manager
                .get_recent_message("200@s.whatsapp.net", "KEPT")
                .unwrap()
                .is_some()
        );
        // Destroyed while disconnected: released all the same.
        socket.destroy().await.unwrap();
        assert!(
            manager
                .get_recent_message("200@s.whatsapp.net", "KEPT")
                .unwrap()
                .is_none()
        );
    })
    .await
}

#[tokio::test]
async fn a_default_socket_still_clears_its_caches_at_its_close() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        let mut peer = server.peer().await;
        login(&mut peer).await;
        let manager = socket.message_retry_manager().unwrap();
        manager
            .add_recent_message("200@s.whatsapp.net", "GONE", proto::Message::default())
            .unwrap();
        drop(peer);
        while !matches!(
            connection(&mut events).await,
            ConnectionState::Closed { .. }
        ) {}
        assert!(
            manager
                .get_recent_message("200@s.whatsapp.net", "GONE")
                .unwrap()
                .is_none()
        );
    })
    .await
}

#[tokio::test]
async fn close_still_destroys_a_new_socket() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        // Idle: destroyed without a close event, as upstream's end().
        let (idle, mut idle_events) = Socket::new(config.clone(), store.clone()).unwrap();
        idle.close().await.unwrap();
        assert_eq!(idle.status(), SocketStatus::Destroyed);
        no_connection(&mut idle_events);
        assert!(idle.open().await.is_err());
        // Open: the close carries no initiator, as upstream's end().
        let (socket, mut events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        socket.close().await.unwrap();
        assert_eq!(socket.status(), SocketStatus::Destroyed);
        assert_eq!(
            socket.last_disconnect(),
            disconnect(428, "Connection Closed", None)
        );
        assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
        assert_eq!(connection(&mut events).await, ConnectionState::Open);
        assert_eq!(
            connection(&mut events).await,
            closed(428, "Connection Closed")
        );
        server.none(150).await;
    })
    .await
}

#[tokio::test]
async fn many_reconnects_leave_no_tasks_behind() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let cycle = async |server: &mut Server| {
            let opened = tokio::spawn({
                let socket = socket.clone();
                async move { socket.open().await }
            });
            let mut peer = server.peer().await;
            login(&mut peer).await;
            opened.await.unwrap().unwrap();
            socket.disconnect().await.unwrap();
            peer.closed().await;
        };
        cycle(&mut server).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let metrics = tokio::runtime::Handle::current().metrics();
        let base = metrics.num_alive_tasks();
        for _ in 0..25 {
            cycle(&mut server).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        let alive = metrics.num_alive_tasks();
        assert!(alive <= base + 2, "{alive} tasks alive, {base} before");
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn tags_go_on_across_connections() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        config.keep_alive_interval = Duration::from_millis(100);
        let (socket, _events) = Socket::new(config, store).unwrap();
        let mut ids = vec![];
        for _ in 0..2 {
            let opened = tokio::spawn({
                let socket = socket.clone();
                async move { socket.open().await }
            });
            let mut peer = server.peer().await;
            login(&mut peer).await;
            opened.await.unwrap().unwrap();
            let ping = peer.read().await;
            assert_eq!(ping.attrs["xmlns"], "w:p");
            ids.push(ping.attrs["id"].clone());
            peer.result(&ping).await;
            socket.disconnect().await.unwrap();
        }
        assert_ne!(ids[0], ids[1]);
        assert!(ids[0].ends_with("internal-0"), "{ids:?}");
        assert!(ids[1].ends_with("internal-1"), "{ids:?}");
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn who_ended_the_connection() {
    run(async {
        let cases: Vec<(BinaryNode, u16, &str, Initiator)> = vec![
            (
                BinaryNode::new("xmlstreamend"),
                428,
                "Connection Terminated by Server",
                Initiator::Server,
            ),
            (
                BinaryNode::new("stream:error").with_content(NodeContent::Children(vec![
                    BinaryNode::new("conflict").attr("type", "replaced"),
                ])),
                440,
                "Stream Errored (conflict)",
                Initiator::Server,
            ),
            (
                BinaryNode::new("ib").with_content(NodeContent::Children(vec![BinaryNode::new(
                    "downgrade_webclient",
                )])),
                411,
                "Multi-device beta not joined",
                Initiator::Server,
            ),
        ];
        for (node, code, message, initiator) in cases {
            let (mut server, mut config, store) = setup(true).await;
            let (policy, seen) = recording(None);
            config.reconnect = policy;
            let (socket, _events) = Socket::new(config, store).unwrap();
            let opened = tokio::spawn({
                let socket = socket.clone();
                async move { socket.open().await }
            });
            let mut peer = server.peer().await;
            login(&mut peer).await;
            opened.await.unwrap().unwrap();
            peer.send(node).await;
            status(&socket, SocketStatus::Closed).await;
            assert_eq!(
                socket.last_disconnect(),
                disconnect(code, message, Some(initiator))
            );
            // The policy is asked right after the close is reported.
            timeout(Duration::from_secs(5), async {
                while seen.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(seen.lock().unwrap()[0].initiated_by, initiator);
            assert_eq!(seen.lock().unwrap()[0].status_code, code);
            socket.destroy().await.unwrap();
        }
    })
    .await
}

#[tokio::test]
async fn the_qr_codes_running_out_is_a_local_close_that_stops() {
    run(async {
        let (mut server, mut config, store) = setup(false).await;
        config.qr_timeout = Some(Duration::from_millis(50));
        let (socket, mut events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        let pair = BinaryNode::new("iq")
            .attr("id", "pair-1")
            .attr("type", "set")
            .attr("from", "s.whatsapp.net")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("pair-device").with_content(NodeContent::Children(vec![
                    BinaryNode::new("ref").with_content(NodeContent::Bytes(b"REF".to_vec())),
                ])),
            ]));
        peer.send(pair).await;
        assert!(matches!(
            opened.await.unwrap(),
            Err(baileys_rs::socket::Error::Closed(408))
        ));
        assert_eq!(
            socket.last_disconnect(),
            disconnect(408, "QR refs attempts ended", Some(Initiator::Local))
        );
        assert!(std::iter::from_fn(|| events.try_recv().ok()).any(|e| matches!(e, Event::Qr(_))));
        server.none(200).await;
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn logout_is_a_local_close_that_keeps_a_new_socket() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        let logout = tokio::spawn({
            let socket = socket.clone();
            async move { socket.logout().await }
        });
        let removal = peer.read().await;
        assert!(removal.child("remove-companion-device").is_some());
        peer.result(&removal).await;
        logout.await.unwrap().unwrap();
        assert_eq!(socket.status(), SocketStatus::Closed);
        assert_eq!(
            socket.last_disconnect(),
            disconnect(401, "Intentional Logout", Some(Initiator::Local))
        );
        server.none(200).await;
        socket.destroy().await.unwrap();
    })
    .await
}

// ---- connections that fail before the actor runs ----

#[tokio::test]
async fn a_refused_connection_is_a_transport_close_the_policy_sees() {
    run(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let (_server, mut config, store) = setup(true).await;
        config.url = format!("ws://{address}");
        let seen = Arc::new(Mutex::new(vec![]));
        let record = seen.clone();
        config.reconnect = Reconnect::policy(move |context: &Context| {
            record.lock().unwrap().push(context.clone());
            (context.attempt < 3).then_some(Duration::from_millis(10))
        });
        let (socket, mut events) = Socket::new(config, store).unwrap();
        let result = socket.open().await;
        assert!(matches!(
            result,
            Err(baileys_rs::socket::Error::Closed(408))
        ));
        let seen = seen.lock().unwrap().clone();
        assert_eq!(
            seen.iter().map(|c| c.attempt).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        assert!(seen.iter().all(|c| c.status_code == 408
            && c.initiated_by == Initiator::Transport
            && c.message.starts_with("WebSocket Error (")));
        // Each attempt is reported as connecting, then close.
        for _ in 0..3 {
            assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
            assert!(matches!(
                connection(&mut events).await,
                ConnectionState::Closed { code: 408, .. }
            ));
        }
        assert_eq!(socket.status(), SocketStatus::Closed);
        socket.destroy().await.unwrap();
    })
    .await
}

/// A server that answers the WebSocket upgrade with `status`.
async fn refusing(status: &'static str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = [0; 4096];
            let _ = stream.read(&mut request).await;
            let _ = stream
                .write_all(format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\n\r\n").as_bytes())
                .await;
        }
    });
    format!("ws://{address}")
}

#[tokio::test]
async fn a_refused_upgrade_keeps_its_http_status() {
    run(async {
        let (_server, mut config, store) = setup(true).await;
        config.url = refusing("403 Forbidden").await;
        let (socket, _events) = Socket::new(config.clone(), store.clone()).unwrap();
        // 403 is forbidden: the default policy stops.
        assert!(matches!(
            socket.open().await,
            Err(baileys_rs::socket::Error::Closed(403))
        ));
        let last = socket.last_disconnect().unwrap();
        assert_eq!(last.initiated_by, Some(Initiator::Transport));
        socket.destroy().await.unwrap();
        // Below 400 it is a plain WebSocket error.
        config.url = refusing("302 Found").await;
        config.reconnect = Reconnect::Off;
        let (socket, _events) = Socket::new(config, store).unwrap();
        assert!(matches!(
            socket.open().await,
            Err(baileys_rs::socket::Error::Closed(500))
        ));
        socket.destroy().await.unwrap();
    })
    .await
}

/// A server that accepts TCP and never answers.
async fn silent() -> (String, mpsc::UnboundedReceiver<tokio::net::TcpStream>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, streams) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let _ = sender.send(stream);
        }
    });
    (format!("ws://{address}"), streams)
}

#[tokio::test]
async fn disconnect_and_destroy_cancel_a_handshake() {
    run(async {
        let (_server, mut config, store) = setup(true).await;
        let (url, mut streams) = silent().await;
        config.url = url;
        let (socket, mut events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let _first = streams.recv().await.unwrap();
        assert_eq!(socket.status(), SocketStatus::Connecting);
        // A second open() waits for the same attempt.
        let second = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!second.is_finished());
        // Commands fail at once while there is no connection yet.
        assert!(matches!(
            socket.send_node(BinaryNode::new("presence")).await,
            Err(baileys_rs::socket::Error::Closed(428))
        ));
        socket.disconnect().await.unwrap();
        for opened in [opened, second] {
            assert!(matches!(
                opened.await.unwrap(),
                Err(baileys_rs::socket::Error::Closed(428))
            ));
        }
        assert_eq!(socket.status(), SocketStatus::Closed);
        assert_eq!(
            socket.last_disconnect(),
            disconnect(428, "Disconnected", Some(Initiator::Local))
        );
        assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
        assert_eq!(
            connection(&mut events).await,
            closed_by(428, "Disconnected", Initiator::Local)
        );
        // No reconnect follows.
        assert!(
            timeout(Duration::from_millis(200), streams.recv())
                .await
                .is_err()
        );
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let _second = streams.recv().await.unwrap();
        socket.destroy().await.unwrap();
        assert!(matches!(
            opened.await.unwrap(),
            Err(baileys_rs::socket::Error::Closed(428))
        ));
        assert_eq!(socket.status(), SocketStatus::Destroyed);
        assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
        assert_eq!(
            connection(&mut events).await,
            closed_by(428, "Socket destroyed", Initiator::Local)
        );
        assert!(
            timeout(Duration::from_millis(200), streams.recv())
                .await
                .is_err()
        );
    })
    .await
}

#[tokio::test]
async fn a_bad_url_fails_open_without_a_retry() {
    run(async {
        let (_server, mut config, store) = setup(true).await;
        config.url = "not a url".into();
        let (policy, seen) = recording(Some(Duration::ZERO));
        config.reconnect = policy;
        let (socket, _events) = Socket::new(config, store).unwrap();
        assert!(matches!(
            socket.open().await,
            Err(baileys_rs::socket::Error::Config)
        ));
        assert!(seen.lock().unwrap().is_empty());
        assert_eq!(socket.status(), SocketStatus::Closed);
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn an_invalid_configuration_fails_new() {
    let (_server, mut config, store) = setup(true).await;
    config.event_capacity = 0;
    assert!(matches!(
        Socket::new(config, store),
        Err(baileys_rs::socket::Error::Config)
    ));
}

// ---- buffered events ----

#[tokio::test]
/// Upstream master #3317: both kinds of socket release what was buffered
/// when the connection ends (a default one did not before).
async fn both_kinds_of_socket_release_buffered_events_at_a_close() {
    run(async {
        for managed in [true, false] {
            let (mut server, mut config, store) = setup(true).await;
            config.reconnect = Reconnect::Off;
            let (socket, _events) = if managed {
                let (socket, events) = Socket::new(config, store).unwrap();
                let opened = tokio::spawn({
                    let socket = socket.clone();
                    async move { socket.open().await }
                });
                let mut peer = server.peer().await;
                login(&mut peer).await;
                opened.await.unwrap().unwrap();
                socket.buffer_events();
                drop(peer);
                (socket, events)
            } else {
                let (socket, events) = Socket::connect(config, store).await.unwrap();
                let mut peer = server.peer().await;
                login(&mut peer).await;
                status(&socket, SocketStatus::Open).await;
                socket.buffer_events();
                drop(peer);
                (socket, events)
            };
            let end = if managed {
                SocketStatus::Closed
            } else {
                SocketStatus::Destroyed
            };
            status(&socket, end).await;
            assert!(!socket.is_buffering_events(), "managed: {managed}");
            socket.destroy().await.unwrap();
        }
    })
    .await
}

// ---- panics ----

struct PanickingCache;
impl baileys_rs::calls::OfferCache for PanickingCache {
    fn get<'a>(
        &'a self,
        _: &'a str,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<Option<baileys_rs::calls::Event>, baileys_rs::calls::Error>,
    > {
        Box::pin(async { panic!("call cache panicked") })
    }
    fn set<'a>(
        &'a self,
        _: &'a str,
        _: baileys_rs::calls::Event,
    ) -> futures_util::future::BoxFuture<'a, Result<(), baileys_rs::calls::Error>> {
        Box::pin(async { panic!("call cache panicked") })
    }
    fn delete<'a>(
        &'a self,
        _: &'a str,
    ) -> futures_util::future::BoxFuture<'a, Result<(), baileys_rs::calls::Error>> {
        Box::pin(async { panic!("call cache panicked") })
    }
}

#[tokio::test]
async fn a_panicked_worker_releases_a_new_socket() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        config.call_offer_cache = Some(baileys_rs::calls::Cache::new(PanickingCache));
        let (policy, seen) = recording(Some(Duration::ZERO));
        config.reconnect = policy;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        peer.send(
            BinaryNode::new("call")
                .attr("from", "200@s.whatsapp.net")
                .attr("id", "CALLNODE")
                .attr("t", "1700000000")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("offer")
                        .attr("call-id", "CALL")
                        .attr("call-creator", "200@s.whatsapp.net"),
                ])),
        )
        .await;
        status(&socket, SocketStatus::Destroyed).await;
        let last = socket.last_disconnect().unwrap();
        assert_eq!((last.code, last.initiated_by), (500, None));
        assert!(seen.lock().unwrap().is_empty());
        server.none(200).await;
    })
    .await
}

// ---- what each connection starts and resets ----

#[tokio::test]
async fn every_connection_of_a_new_socket_runs_the_init_queries() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        config.fire_init_queries = true;
        let (socket, _events) = Socket::new(config, store).unwrap();
        for _ in 0..2 {
            let opened = tokio::spawn({
                let socket = socket.clone();
                async move { socket.open().await }
            });
            let mut peer = server.peer().await;
            peer.send(BinaryNode::new("success")).await;
            opened.await.unwrap().unwrap();
            timeout(Duration::from_secs(3), async {
                loop {
                    let node = peer.read().await;
                    if node.attrs.get("xmlns").is_some_and(|x| x == "abt") {
                        break;
                    }
                }
            })
            .await
            .expect("the props query");
            socket.disconnect().await.unwrap();
        }
        socket.destroy().await.unwrap();
    })
    .await
}

fn media_conn(request: &BinaryNode, host: &str) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("media_conn")
                .attr("ttl", "3600")
                .attr("auth", "AUTH")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("host")
                        .attr("hostname", host)
                        .attr("maxContentLengthBytes", "1048576"),
                ])),
        ]))
}

#[tokio::test]
async fn the_media_host_belongs_to_one_connection_of_a_new_socket() {
    run(async {
        for managed in [true, false] {
            let (mut server, config, store) = setup(true).await;
            let (socket, _events) = if managed {
                let (socket, events) = Socket::new(config, store).unwrap();
                tokio::spawn({
                    let socket = socket.clone();
                    async move { socket.open().await }
                });
                (socket, events)
            } else {
                Socket::connect(config, store).await.unwrap()
            };
            let mut peer = server.peer().await;
            login(&mut peer).await;
            status(&socket, SocketStatus::Open).await;
            let default = socket.media_host().await;
            let refresh = tokio::spawn({
                let socket = socket.clone();
                async move { socket.refresh_media_connection(false).await }
            });
            let request = peer.read().await;
            peer.send(media_conn(&request, "assigned.example")).await;
            refresh.await.unwrap().unwrap();
            assert_eq!(socket.media_host().await, "assigned.example");
            drop(peer);
            let end = if managed {
                SocketStatus::Closed
            } else {
                SocketStatus::Destroyed
            };
            status(&socket, end).await;
            // 7.3.1 forgets the media_conn when a connection of a socket that
            // lives on ends; a default socket keeps what it had, as before.
            let host = socket.media_host().await;
            if managed {
                assert_eq!(host, default);
            } else {
                assert_eq!(host, "assigned.example");
            }
            socket.destroy().await.unwrap();
        }
    })
    .await
}

#[tokio::test]
async fn a_default_socket_whose_new_connection_fails_is_destroyed() {
    run(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_server, mut config, store) = setup(true).await;
        config.url = format!("ws://{}", listener.local_addr().unwrap());
        let accept = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            login(&mut peer).await;
            // Nothing listens any more.
            peer
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        let _peer = accept.await.unwrap();
        status(&socket, SocketStatus::Open).await;
        socket.disconnect().await.unwrap();
        assert!(matches!(
            socket.open().await,
            Err(baileys_rs::socket::Error::Closed(408))
        ));
        assert_eq!(socket.status(), SocketStatus::Destroyed);
        let last = socket.last_disconnect().unwrap();
        assert_eq!((last.code, last.initiated_by), (408, None));
        let states: Vec<_> = std::iter::from_fn(|| events.try_recv().ok())
            .filter_map(|event| match event {
                Event::Connection(state) => Some(state),
                _ => None,
            })
            .collect();
        assert_eq!(states.len(), 5, "{states:?}");
        assert_eq!(states[3], ConnectionState::Connecting);
        assert!(matches!(
            states[4],
            ConnectionState::Closed { code: 408, .. }
        ));
    })
    .await
}

#[tokio::test]
async fn a_lost_connection_is_a_transport_close() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        config.keep_alive_interval = Duration::from_millis(100);
        let (policy, seen) = recording(None);
        config.reconnect = policy;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        // The pings go unanswered: closed after the interval plus 5 s.
        let mut watch = socket.watch_status();
        timeout(
            Duration::from_secs(10),
            watch.wait_for(|s| *s == SocketStatus::Closed),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            socket.last_disconnect(),
            disconnect(408, "Connection was lost", Some(Initiator::Transport))
        );
        timeout(Duration::from_secs(5), async {
            while seen.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(seen.lock().unwrap()[0].initiated_by, Initiator::Transport);
        drop(peer);
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn a_new_socket_whose_handles_are_all_dropped_does_not_reconnect() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        let (policy, seen) = recording(Some(Duration::ZERO));
        config.reconnect = policy;
        let (socket, mut events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        drop(socket);
        peer.closed().await;
        server.none(300).await;
        assert!(seen.lock().unwrap().is_empty());
        let mut last = None;
        while let Ok(event) = events.try_recv() {
            if let Event::Connection(state) = event {
                last = Some(state);
            }
        }
        assert_eq!(last, Some(closed(428, "Connection Closed")));
    })
    .await
}

#[tokio::test]
async fn close_while_connecting_rejects_open() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let _peer = server.peer().await;
        socket.close().await.unwrap();
        assert!(matches!(
            opened.await.unwrap(),
            Err(baileys_rs::socket::Error::Closed(428))
        ));
        assert_eq!(socket.status(), SocketStatus::Destroyed);
    })
    .await
}

#[tokio::test]
async fn open_while_closing_starts_the_next_connection_at_once() {
    run(async {
        let (mut server, mut config, store) = setup(false).await;
        config.reconnect = Reconnect::Off;
        let (socket, _events) = Socket::new(config, store.clone()).unwrap();
        tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        // A pairing code left unanswered: the close takes it back, a store
        // write that the test holds up, so the close lasts.
        tokio::spawn({
            let socket = socket.clone();
            async move { socket.request_pairing_code("4915112345678", None).await }
        });
        let hello = peer.read().await;
        assert!(
            hello.child("link_code_companion_reg").is_some(),
            "{hello:?}"
        );
        let (held, holding) = std::sync::mpsc::channel();
        let blocker = store.clone();
        let hold = tokio::task::spawn_blocking(move || {
            blocker
                .transaction(|_| {
                    held.send(()).unwrap();
                    std::thread::sleep(Duration::from_millis(800));
                    Ok(())
                })
                .unwrap();
        });
        tokio::task::spawn_blocking(move || holding.recv().unwrap())
            .await
            .unwrap();
        peer.send(BinaryNode::new("xmlstreamend")).await;
        status(&socket, SocketStatus::Closing).await;
        let reopened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        // Reconnecting is off, but the open() that came while closing wins.
        let _second = server.peer().await;
        hold.await.unwrap();
        socket.destroy().await.unwrap();
        assert!(matches!(
            reopened.await.unwrap(),
            Err(baileys_rs::socket::Error::Closed(428))
        ));
    })
    .await
}

#[tokio::test]
async fn an_unpaired_account_is_not_logged_in_for_the_policy() {
    run(async {
        let (mut server, mut config, store) = setup(false).await;
        let (policy, seen) = recording(None);
        config.reconnect = policy;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let peer = server.peer().await;
        drop(peer);
        assert!(matches!(
            opened.await.unwrap(),
            Err(baileys_rs::socket::Error::Closed(428))
        ));
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1);
        assert!(!seen[0].is_logged_in);
        assert_eq!(seen[0].initiated_by, Initiator::Transport);
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn a_close_frame_from_the_server_is_a_transport_close() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        futures_util::SinkExt::close(&mut peer.ws).await.unwrap();
        status(&socket, SocketStatus::Reconnecting).await;
        assert_eq!(
            socket.last_disconnect(),
            disconnect(428, "Connection Terminated", Some(Initiator::Transport))
        );
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn an_unanswered_ping_is_a_transport_close_even_with_other_traffic() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        config.keep_alive_interval = Duration::from_millis(100);
        config.reconnect = Reconnect::Off;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        // Stanzas keep coming, so only the ping's own deadline ends it.
        let traffic = tokio::spawn(async move {
            loop {
                peer.send(BinaryNode::new("ib")).await;
                tokio::time::sleep(Duration::from_millis(100)).await;
                if peer.ws.get_ref().peer_addr().is_err() {
                    break;
                }
            }
        });
        let mut watch = socket.watch_status();
        timeout(
            Duration::from_secs(10),
            watch.wait_for(|s| *s == SocketStatus::Closed),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            socket.last_disconnect(),
            disconnect(408, "Connection was lost", Some(Initiator::Transport))
        );
        traffic.abort();
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn a_media_refresh_in_flight_does_not_hold_up_the_close() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        config.reconnect = Reconnect::Off;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        let default = socket.media_host().await;
        let refresh = tokio::spawn({
            let socket = socket.clone();
            async move { socket.refresh_media_connection(false).await }
        });
        let request = peer.read().await;
        peer.send(media_conn(&request, "assigned.example")).await;
        refresh.await.unwrap().unwrap();
        assert_eq!(socket.media_host().await, "assigned.example");
        // A second refresh holds the cache while it waits for its answer.
        let refresh = tokio::spawn({
            let socket = socket.clone();
            async move { socket.refresh_media_connection(true).await }
        });
        let request = peer.read().await;
        assert!(request.child("media_conn").is_some());
        drop(peer);
        status(&socket, SocketStatus::Closed).await;
        assert!(refresh.await.unwrap().is_err());
        // Forgotten once the refresh let go of it.
        timeout(Duration::from_secs(5), async {
            while socket.media_host().await != default {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disconnect_then_open_never_fails_on_a_busy_runtime() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let mut peers = vec![];
        for _ in 0..15 {
            let opened = tokio::spawn({
                let socket = socket.clone();
                async move { socket.open().await }
            });
            let mut peer = server.peer().await;
            login(&mut peer).await;
            opened.await.unwrap().unwrap();
            socket.disconnect().await.unwrap();
            peers.push(peer);
        }
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn close_during_a_handshake_destroys_without_an_initiator() {
    run(async {
        let (_server, mut config, store) = setup(true).await;
        let (url, mut streams) = silent().await;
        config.url = url;
        let (socket, mut events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let _first = streams.recv().await.unwrap();
        socket.close().await.unwrap();
        assert!(matches!(
            opened.await.unwrap(),
            Err(baileys_rs::socket::Error::Closed(428))
        ));
        assert_eq!(socket.status(), SocketStatus::Destroyed);
        assert_eq!(
            socket.last_disconnect(),
            disconnect(428, "Connection Closed", None)
        );
        assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
        assert_eq!(
            connection(&mut events).await,
            closed(428, "Connection Closed")
        );
    })
    .await
}

#[tokio::test]
async fn a_panicking_policy_stops_reconnecting() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        config.reconnect = Reconnect::policy(|_| panic!("policy panicked"));
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        let reopened = tokio::spawn({
            let socket = socket.clone();
            async move {
                let mut status = socket.watch_status();
                status
                    .wait_for(|s| *s == SocketStatus::Closed)
                    .await
                    .unwrap();
            }
        });
        drop(peer);
        reopened.await.unwrap();
        server.none(200).await;
        assert_eq!(socket.status(), SocketStatus::Closed);
        // Still usable: open() connects again.
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut second = server.peer().await;
        login(&mut second).await;
        opened.await.unwrap().unwrap();
        socket.destroy().await.unwrap();
    })
    .await
}

#[tokio::test]
async fn a_failed_pairing_is_a_local_close() {
    run(async {
        let (mut server, mut config, store) = setup(false).await;
        let (policy, seen) = recording(Some(Duration::ZERO));
        config.reconnect = policy;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        peer.send(
            BinaryNode::new("iq")
                .attr("id", "pair-1")
                .attr("type", "set")
                .attr("from", "s.whatsapp.net")
                .with_content(NodeContent::Children(vec![BinaryNode::new("pair-success")])),
        )
        .await;
        status(&socket, SocketStatus::Reconnecting).await;
        let last = socket.last_disconnect().unwrap();
        assert_eq!(last.initiated_by, Some(Initiator::Local), "{last:?}");
        assert_eq!(seen.lock().unwrap()[0].initiated_by, Initiator::Local);
        socket.destroy().await.unwrap();
        assert!(opened.await.unwrap().is_err());
    })
    .await
}

#[tokio::test]
async fn a_frame_that_cannot_be_read_is_a_transport_close() {
    run(async {
        let (mut server, mut config, store) = setup(true).await;
        let (policy, seen) = recording(None);
        config.reconnect = policy;
        let (socket, _events) = Socket::new(config, store).unwrap();
        let opened = tokio::spawn({
            let socket = socket.clone();
            async move { socket.open().await }
        });
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opened.await.unwrap().unwrap();
        futures_util::SinkExt::send(
            &mut peer.ws,
            tokio_tungstenite::tungstenite::Message::Binary(vec![0, 0, 3, 1, 2, 3].into()),
        )
        .await
        .unwrap();
        status(&socket, SocketStatus::Closed).await;
        let last = socket.last_disconnect().unwrap();
        assert_eq!(last.initiated_by, Some(Initiator::Transport), "{last:?}");
        timeout(Duration::from_secs(5), async {
            while seen.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(seen.lock().unwrap()[0].initiated_by, Initiator::Transport);
        socket.destroy().await.unwrap();
    })
    .await
}

// ---- upstream master #3414: the close waits for messages being handled ----

/// The close waits for a message being handled, then goes on: at its end,
/// or two seconds after the connection ended, whichever comes first.
#[tokio::test]
async fn a_close_waits_for_the_messages_being_handled_two_seconds_at_most() {
    run(async {
        for release_after in [Some(Duration::from_millis(500)), None] {
            let (mut server, config, store) = setup(true).await;
            let (socket, mut events) = Socket::connect(config, store).await.unwrap();
            let mut peer = server.peer().await;
            login(&mut peer).await;
            assert_eq!(connection(&mut events).await, ConnectionState::Connecting);
            assert_eq!(connection(&mut events).await, ConnectionState::Open);
            let held = socket.hold_open_message();
            let started = tokio::time::Instant::now();
            drop(peer);
            if let Some(after) = release_after {
                tokio::spawn(async move {
                    tokio::time::sleep(after).await;
                    drop(held);
                });
            } else {
                std::mem::forget(held);
                // Meanwhile the socket is closing, not open.
                tokio::time::sleep(Duration::from_millis(300)).await;
                assert_eq!(socket.status(), SocketStatus::Closing);
            }
            assert_eq!(
                connection(&mut events).await,
                closed(428, "Connection Terminated")
            );
            let waited = started.elapsed();
            let (least, most) = match release_after {
                Some(after) => (after, after + Duration::from_millis(700)),
                None => (Duration::from_millis(1900), Duration::from_millis(2900)),
            };
            assert!(
                waited >= least && waited < most,
                "{release_after:?}: {waited:?}"
            );
        }
    })
    .await
}

/// A destroy asked for while the close waits ends the wait and destroys the
/// socket, which would otherwise have been kept.
#[tokio::test]
async fn a_destroy_during_the_close_wait_still_destroys() {
    run(async {
        let (mut server, config, store) = setup(true).await;
        let (socket, mut events) = Socket::new(config, store).unwrap();
        let opening = {
            let socket = socket.clone();
            tokio::spawn(async move { socket.open().await })
        };
        let mut peer = server.peer().await;
        login(&mut peer).await;
        opening.await.unwrap().unwrap();
        let held = socket.hold_open_message();
        let started = tokio::time::Instant::now();
        drop(peer);
        tokio::time::sleep(Duration::from_millis(200)).await;
        socket.destroy().await.unwrap();
        status(&socket, SocketStatus::Destroyed).await;
        assert!(started.elapsed() < Duration::from_millis(1500));
        loop {
            if let ConnectionState::Closed { .. } = connection(&mut events).await {
                break;
            }
        }
        drop(held);
        server.none(300).await;
    })
    .await
}
