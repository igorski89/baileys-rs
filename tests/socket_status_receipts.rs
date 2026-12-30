//! Upstream master #3279: receipts to
//! `status@broadcast` carry `class="status"`, a PSA status read is
//! `read-self`, and a read of a LID poster's status names the poster's
//! number in `peer_participant_pn` when it is known.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    crypto::KeyPair,
    proto,
    receipts::Type,
    signal::{direct, mapping::Mapping},
    socket::{Config, Socket},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::collections::BTreeMap;
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};

fn key(remote: &str, participant: Option<&str>, id: &str) -> proto::MessageKey {
    proto::MessageKey {
        remote_jid: Some(remote.into()),
        participant: participant.map(str::to_owned),
        from_me: Some(false),
        id: Some(id.into()),
    }
}

async fn receipts() -> Vec<BTreeMap<String, String>> {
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
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: "100:5@s.whatsapp.net".into(),
        ..Default::default()
    });
    store.save_credentials(&creds).unwrap();
    direct::Repository::new(store.clone())
        .lid_mapping()
        .store_mappings(&[Mapping {
            lid: "300@lid".into(),
            pn: "301@s.whatsapp.net".into(),
        }])
        .unwrap();
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        let mut seen = vec![];
        for _ in 0..7 {
            let receipt = peer.read().await;
            assert_eq!(receipt.tag, "receipt");
            let mut attrs: BTreeMap<_, _> = receipt.attrs.clone().into_iter().collect();
            attrs.remove("t");
            seen.push(attrs);
        }
        peer.closed().await;
        seen
    });
    let (socket, _events) = Socket::connect(config, store).await.unwrap();
    let status = "status@broadcast";
    socket
        .send_receipts(
            &[
                key(status, Some("300@lid"), "LID"),
                key(status, Some("0@s.whatsapp.net"), "PSA"),
                key(status, Some("400@lid"), "UNMAPPED"),
                key("200@s.whatsapp.net", None, "CHAT"),
                // A group status (posted to a group) is read in its group:
                // the group-status half of #3279 (799ed303) is not ported.
                key("120363000000000001@g.us", Some("300@lid"), "GROUP"),
            ],
            Some(Type::Read),
        )
        .await
        .unwrap();
    socket
        .send_receipts(&[key(status, Some("300@lid"), "DELIVERED")], None)
        .await
        .unwrap();
    socket
        .send_receipt(
            status,
            Some("300@lid"),
            &["SINGLE".into()],
            Some(Type::Read),
        )
        .await
        .unwrap();
    socket.close().await.unwrap();
    server.await.unwrap()
}

fn attrs(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[tokio::test]
async fn status_receipts_carry_what_whatsapp_web_sends() {
    timeout(Duration::from_secs(10), async {
        assert_eq!(
            receipts().await,
            [
                attrs(&[
                    ("id", "LID"),
                    ("to", "status@broadcast"),
                    ("participant", "300@lid"),
                    ("type", "read"),
                    ("class", "status"),
                    ("peer_participant_pn", "301@s.whatsapp.net"),
                ]),
                attrs(&[
                    ("id", "PSA"),
                    ("to", "status@broadcast"),
                    ("participant", "0@s.whatsapp.net"),
                    ("type", "read-self"),
                    ("class", "status"),
                ]),
                attrs(&[
                    ("id", "UNMAPPED"),
                    ("to", "status@broadcast"),
                    ("participant", "400@lid"),
                    ("type", "read"),
                    ("class", "status"),
                ]),
                attrs(&[
                    ("id", "CHAT"),
                    ("to", "200@s.whatsapp.net"),
                    ("type", "read")
                ]),
                attrs(&[
                    ("id", "GROUP"),
                    ("to", "120363000000000001@g.us"),
                    ("participant", "300@lid"),
                    ("type", "read")
                ]),
                attrs(&[
                    ("id", "DELIVERED"),
                    ("to", "status@broadcast"),
                    ("participant", "300@lid"),
                    ("class", "status"),
                ]),
                attrs(&[
                    ("id", "SINGLE"),
                    ("to", "status@broadcast"),
                    ("participant", "300@lid"),
                    ("type", "read"),
                    ("class", "status"),
                    ("peer_participant_pn", "301@s.whatsapp.net"),
                ]),
            ]
        );
    })
    .await
    .unwrap();
}
