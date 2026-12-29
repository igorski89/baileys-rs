//! Upstream master #3364 (a2ef6213): a stored session or sender key that
//! can't be read no longer blocks a contact or group for good. A session row
//! that isn't a readable record is treated as absent (as 7.3.1 already did
//! for legacy rows), so a fetched bundle or a `pkmsg` builds a new one; a
//! sender key is replaced when a distribution message arrives or we make
//! our own key, and replacing our own sends every member the new key. A row
//! the store can't open (an encrypted store's seal) still fails.
use baileys_rs::{
    auth::*,
    crypto,
    devices::Device,
    jid, messages, proto, relay,
    signal::{self, direct, group},
};
use prost::Message as _;

fn setup() -> (SqliteAuthStore, direct::Repository, Credentials) {
    let store = SqliteAuthStore::in_memory().unwrap();
    let creds = store.load_credentials().unwrap();
    (store.clone(), direct::Repository::new(store), creds)
}
fn bundle(creds: &Credentials) -> direct::Bundle {
    direct::Bundle {
        registration_id: creds.registration_id.into(),
        identity: crypto::signal_public_key(&creds.signed_identity_key.public)
            .unwrap()
            .to_vec(),
        signed: direct::PublicPreKey {
            id: creds.signed_pre_key.key_id,
            public: crypto::signal_public_key(&creds.signed_pre_key.key_pair.public)
                .unwrap()
                .to_vec(),
        },
        signature: creds.signed_pre_key.signature.clone(),
        pre_key: None,
    }
}
fn unreadable_session(store: &SqliteAuthStore, id: &str) {
    store
        .set(&[KeyMutation::put(
            id,
            KeyValue::Session(serde_json::json!("not a session record")),
        )])
        .unwrap();
}

#[test]
fn an_unreadable_session_is_replaced_by_a_bundle_and_a_prekey_message() {
    let (alice_store, alice, _) = setup();
    let (bob_store, bob, bob_creds) = setup();
    unreadable_session(&alice_store, "200.1");
    unreadable_session(&bob_store, "100.7");
    // A fetched bundle builds a new session over the row.
    alice
        .inject_session("200:1@s.whatsapp.net", &bundle(&bob_creds))
        .unwrap();
    let sent = alice
        .encrypt("200:1@s.whatsapp.net", b"after the bad row")
        .unwrap();
    assert_eq!(sent.kind, direct::MessageType::PreKey);
    // The receiver's own unreadable row gives way to the handshake.
    assert_eq!(
        bob.decrypt("100:7@s.whatsapp.net", sent.kind, &sent.ciphertext)
            .unwrap(),
        b"after the bad row"
    );
    // A row the store can't open at all (a seal that fails) still fails:
    // that is the store's error, not an unreadable record.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sealed.sqlite3");
    let sealed = SqliteAuthStore::open_file_with_key(&path, &[7; 32]).unwrap();
    unreadable_session(&sealed, "200.1");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE signal_keys SET data=x'00' WHERE category='session'",
            [],
        )
        .unwrap();
    assert!(
        direct::Repository::new(sealed)
            .inject_session("200:1@s.whatsapp.net", &bundle(&bob_creds))
            .is_err()
    );
}

#[test]
fn an_unreadable_sender_key_of_another_sender_is_replaced_by_its_distribution() {
    let (alice_store, _, _) = setup();
    let (bob_store, _, _) = setup();
    let name = signal::SenderKeyName::new("group@g.us", "100:7@s.whatsapp.net").unwrap();
    let alice = group::Repository::new(alice_store);
    let bob = group::Repository::new(bob_store.clone());
    let sent = alice
        .encrypt(
            &name,
            &messages::encode(&proto::Message::default()).unwrap(),
        )
        .unwrap();
    bob_store
        .set(&[KeyMutation::put(
            name.to_string(),
            KeyValue::SenderKey(b"not a sender key".to_vec()),
        )])
        .unwrap();
    // Without a distribution the row still fails a message.
    assert!(bob.decrypt(&name, &sent.ciphertext).is_err());
    bob.process_distribution(&name, &sent.distribution).unwrap();
    bob.decrypt(&name, &sent.ciphertext).unwrap();
}

#[test]
fn an_unreadable_own_sender_key_is_replaced_and_sent_to_every_member() {
    let (store, alice, _) = setup();
    let (_, bob, bob_creds) = setup();
    alice
        .inject_session("200:1@s.whatsapp.net", &bundle(&bob_creds))
        .unwrap();
    let devices: Vec<Device> = vec![jid::Jid::parse("200:1@s.whatsapp.net").unwrap().into()];
    let repo = relay::Repository::new(store.clone());
    let attrs = indexmap::IndexMap::new();
    let fanout = |text: &str| {
        let message = proto::Message {
            conversation: Some(text.into()),
            ..Default::default()
        };
        repo.transaction(&["200:1@s.whatsapp.net".into()], |tx| {
            tx.group_fanout(relay::GroupFanout {
                destination: "group@g.us",
                sender: "100:7@s.whatsapp.net",
                message: &message,
                devices: &devices,
                me: "100:7@s.whatsapp.net",
                me_lid: None,
                extra_attrs: &attrs,
            })
        })
        .unwrap()
    };
    assert_eq!(fanout("first").participants.nodes.len(), 1);
    assert!(fanout("second").participants.nodes.is_empty());
    let name = signal::SenderKeyName::new("group@g.us", "100:7@s.whatsapp.net").unwrap();
    store
        .set(&[KeyMutation::put(
            name.to_string(),
            KeyValue::SenderKey(b"not a sender key".to_vec()),
        )])
        .unwrap();
    // The member had the old key; the new one goes to it again.
    let prepared = fanout("after the bad row");
    assert_eq!(prepared.participants.nodes.len(), 1);
    let node = &prepared.participants.nodes[0];
    let enc = node.child("enc").unwrap();
    let Some(baileys_rs::binary::NodeContent::Bytes(bytes)) = &enc.content else {
        panic!()
    };
    let kind = if enc.attrs["type"] == "pkmsg" {
        direct::MessageType::PreKey
    } else {
        direct::MessageType::Signal
    };
    let payload = proto::Message::decode(
        messages::unpad(&bob.decrypt("100:7@s.whatsapp.net", kind, bytes).unwrap()).unwrap(),
    )
    .unwrap();
    assert!(payload.sender_key_distribution_message.is_some());
    let memory = repo
        .transaction(&[], |tx| tx.sender_key_memory("group@g.us"))
        .unwrap();
    assert_eq!(memory.get("200:1@s.whatsapp.net"), Some(&true));
    // A retry's distribution doesn't replace a damaged key.
    store
        .set(&[KeyMutation::put(
            name.to_string(),
            KeyValue::SenderKey(b"not a sender key".to_vec()),
        )])
        .unwrap();
    assert!(group::Repository::new(store).distribution(&name).is_err());
}
