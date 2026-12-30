//! The own LID pair saved at login reaches the socket's mapping cache
//! (upstream master #3578: one LID mapping store per socket).
#[path = "support/socket_peer.rs"]
#[allow(dead_code)]
mod socket_peer;
use baileys_rs::{
    auth::{Contact, SqliteAuthStore},
    binary::BinaryNode,
    crypto::KeyPair,
    signal::mapping::Mapping,
    socket::{Config, Socket},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::time::Duration;
use tokio::{net::TcpListener, sync::oneshot, time::timeout};

const ME: &str = "1234567890@s.whatsapp.net";

#[tokio::test]
async fn a_new_own_lid_at_login_replaces_the_cached_old_pair() {
    timeout(Duration::from_secs(20), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Config {
            url: format!("ws://{}", listener.local_addr().unwrap()),
            initialize_session: false,
            fire_init_queries: false,
            announce_presence_on_connect: false,
            query_timeout: Duration::from_millis(400),
            noise: baileys_rs::noise::Config {
                certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
                ..Default::default()
            },
            ..Default::default()
        };
        let store = SqliteAuthStore::in_memory().unwrap();
        let mut creds = store.load_credentials().unwrap();
        creds.me = Some(Contact {
            id: ME.into(),
            ..Default::default()
        });
        store.save_credentials(&creds).unwrap();
        let (go, ready) = oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            ready.await.unwrap();
            peer.send(BinaryNode::new("success").attr("lid", "222@lid"))
                .await;
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        // An old own pair, read once so the socket's cache holds it.
        let mapping = socket.lid_mapping();
        mapping
            .store_mappings(&[Mapping {
                pn: ME.into(),
                lid: "111@lid".into(),
            }])
            .unwrap();
        assert_eq!(
            mapping.get_lid_for_pn(ME).unwrap().as_deref(),
            Some("111@lid")
        );
        go.send(()).unwrap();
        socket.wait_for_open(Duration::from_secs(5)).await.unwrap();
        // The login saves the new pair; give its blocking task a moment.
        let mut seen = None;
        for _ in 0..50 {
            seen = mapping.get_lid_for_pn(ME).unwrap();
            if seen.as_deref() == Some("222@lid") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(seen.as_deref(), Some("222@lid"));
        assert_eq!(
            mapping.get_pn_for_lid("111@lid").unwrap(),
            None,
            "the replaced LID no longer maps to us"
        );
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}
