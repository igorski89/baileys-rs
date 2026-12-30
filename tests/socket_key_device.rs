//! Upstream master #3615: `key.device` names the sender's device. The update
//! keys of an edit and a revoke leave it out, since the changed message may
//! come from another device; every other key derived from the received
//! message keeps it (`process-message.protocol-guard.test.ts`).
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
#[allow(dead_code)]
#[path = "support/receipt_helpers.rs"]
mod support;
use baileys_rs::{
    auth::*,
    crypto::KeyPair,
    messages, proto,
    socket::{Config, Socket},
};
use serde_json::Value;
use socket_peer::{Peer, ROOT_PRIVATE};
use support::hex;
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};
fn store(temp: &tempfile::TempDir) -> SqliteAuthStore {
    let store = SqliteAuthStore::open(temp.path()).unwrap();
    let fixture: Value = serde_json::from_str(include_str!("fixtures/auth.json")).unwrap();
    let mut creds: Credentials = serde_json::from_value(fixture["empty"].clone()).unwrap();
    let fixture: Value = serde_json::from_str(include_str!("fixtures/connection.json")).unwrap();
    let node =
        baileys_rs::binary::decode(&hex(fixture["pair"][0]["stanza"].as_str().unwrap())).unwrap();
    baileys_rs::connection::configure_successful_pairing(&node, &creds)
        .unwrap()
        .apply(&mut creds);
    store.save_credentials(&creds).unwrap();
    store
}
fn protocol(kind: proto::message::protocol_message::Type) -> proto::Message {
    proto::Message {
        protocol_message: Some(Box::new(proto::message::ProtocolMessage {
            r#type: Some(kind as i32),
            key: Some(proto::MessageKey {
                id: Some("target-msg-id".into()),
                from_me: Some(true),
                ..Default::default()
            }),
            edited_message: Some(Box::new(proto::Message {
                conversation: Some("edited".into()),
                ..Default::default()
            })),
            ..Default::default()
        })),
        ..Default::default()
    }
}
fn reaction() -> proto::Message {
    proto::Message {
        reaction_message: Some(proto::message::ReactionMessage {
            key: Some(proto::MessageKey {
                id: Some("target-msg-id".into()),
                ..Default::default()
            }),
            text: Some("ok".into()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn edit_and_revoke_update_keys_leave_out_the_device_and_others_keep_it() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Config {
            fire_init_queries: false,
            announce_presence_on_connect: false,
            url: format!("ws://{}", listener.local_addr().unwrap()),
            noise: baileys_rs::noise::Config {
                certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
                ..Default::default()
            },
            initialize_session: false,
            query_timeout: Duration::from_secs(2),
            ..Default::default()
        };
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(baileys_rs::binary::BinaryNode::new("success"))
                .await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store(&temp)).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        use proto::message::protocol_message::Type;
        for (label, id, message) in [
            ("revoke", "R", protocol(Type::Revoke)),
            ("edit", "E", protocol(Type::MessageEdit)),
            ("reaction", "X", reaction()),
        ] {
            let envelope = messages::Envelope {
                message: proto::WebMessageInfo {
                    key: Some(proto::MessageKey {
                        remote_jid: Some("200@s.whatsapp.net".into()),
                        from_me: Some(true),
                        id: Some(id.into()),
                        participant: None,
                    }),
                    message: Some(message),
                    message_timestamp: Some(1_700_000_000),
                    ..Default::default()
                },
                key_metadata: messages::KeyMetadata {
                    addressing_mode: "pn".into(),
                    device: Some(7),
                    ..Default::default()
                },
                category: None,
                retry_count: None,
                author: "100:7@s.whatsapp.net".into(),
                sender: "200@s.whatsapp.net".into(),
                protobuf: false,
                status: Default::default(),
            };
            while events.try_recv().is_ok() {}
            socket
                .upsert_message(&envelope, messages::own::UpsertKind::Notify)
                .await
                .unwrap();
            socket.flush_events().unwrap();
            let mut seen = vec![];
            while let Ok(event) = events.try_recv() {
                for (name, data) in event.upstream().unwrap() {
                    seen.push((name, data));
                }
            }
            let upsert = seen
                .iter()
                .find(|(n, _)| *n == "messages.upsert")
                .unwrap_or_else(|| panic!("{label}: no upsert"));
            assert_eq!(upsert.1["messages"][0]["key"]["device"], 7, "{label}");
            match label {
                "revoke" | "edit" => {
                    let (_, update) = seen
                        .iter()
                        .find(|(n, v)| {
                            *n == "messages.update" && v[0]["key"]["id"] == "target-msg-id"
                        })
                        .unwrap_or_else(|| panic!("{label}: no update"));
                    let key = &update[0]["key"];
                    assert_eq!(key["fromMe"], true, "{label}");
                    assert!(key.get("device").is_none(), "{label}: {key}");
                    assert_eq!(key["addressingMode"], "pn", "{label}");
                    if label == "revoke" {
                        // The revoke's own key, inside the update, keeps it.
                        assert_eq!(update[0]["update"]["key"]["device"], 7);
                        assert_eq!(update[0]["update"]["key"]["id"], "R");
                    }
                }
                _ => {
                    let (_, reaction) = seen
                        .iter()
                        .find(|(n, _)| *n == "messages.reaction")
                        .expect("reaction");
                    assert_eq!(reaction[0]["reaction"]["key"]["device"], 7);
                    assert!(reaction[0]["key"].get("device").is_none());
                }
            }
        }
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
