use baileys_rs::{
    crypto::KeyPair,
    signal::{
        Error,
        direct::{Bundle, MessageType, PublicPreKey, Record},
    },
};
use prost::Message;
use serde_json::Value;
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/direct.json")).unwrap()
}
fn hex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .chunks(2)
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn bytes(v: &Value, key: &str) -> Vec<u8> {
    hex(v[key].as_str().unwrap())
}
fn key(v: &Value, name: &str) -> KeyPair {
    KeyPair::from_private(bytes(v, name).try_into().unwrap())
}
fn bundle(f: &Value) -> Bundle {
    let b = &f["bundle"];
    Bundle {
        registration_id: b["registrationId"].as_u64().unwrap() as u32,
        identity: bytes(b, "identityKey"),
        signed: PublicPreKey {
            id: 5,
            public: bytes(&b["signedPreKey"], "publicKey"),
        },
        signature: bytes(&b["signedPreKey"], "signature"),
        pre_key: Some(PublicPreKey {
            id: 7,
            public: bytes(&b["preKey"], "publicKey"),
        }),
    }
}
fn without_times(mut v: Value) -> Value {
    fn remove(v: &mut Value) {
        match v {
            Value::Object(map) => {
                map.remove("created");
                map.remove("used");
                for value in map.values_mut() {
                    remove(value)
                }
            }
            Value::Array(values) => {
                for value in values {
                    remove(value)
                }
            }
            _ => (),
        }
    }
    remove(&mut v);
    v
}
fn state(record: &Record, expected: &Value) {
    assert_eq!(
        without_times(record.to_json().unwrap()),
        without_times(expected.clone())
    );
}
#[test]
fn matches_upstream_x3dh_ratchets_ciphertext_and_legacy_session_state() {
    let f = fixture();
    let ai = key(&f["alice"], "identity");
    let bi = key(&f["bob"], "identity");
    let asigned = key(&f["alice"], "signed");
    let bsigned = key(&f["bob"], "signed");
    let ap = key(&f["alice"], "pre");
    let bp = key(&f["bob"], "pre");
    let keys: Vec<_> = f["ephemeral"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| KeyPair::from_private(hex(v.as_str().unwrap()).try_into().unwrap()))
        .collect();
    let mut index = 2;
    let mut alice = Record::default();
    alice
        .initialize_with_keys(&ai, &bundle(&f), &keys[0], &keys[1])
        .unwrap();
    state(&alice, &f["initial"]["alice"]);
    let mut bob = Record::default();
    let mut delayed = None;
    for case in f["messages"].as_array().unwrap() {
        let sending_alice = case["sender"] == "alice";
        let kind = if case["type"] == "pkmsg" {
            MessageType::PreKey
        } else {
            MessageType::Signal
        };
        let data = bytes(case, "data");
        let (sender, receiver, identity, remote_identity, signed, pre, registration) =
            if sending_alice {
                (&mut alice, &mut bob, &ai, &bi, &bsigned, &bp, 1)
            } else {
                (&mut bob, &mut alice, &bi, &ai, &asigned, &ap, 11)
            };
        let encrypted = sender.encrypt(identity, registration, &data).unwrap();
        assert_eq!(encrypted.kind, kind);
        assert_eq!(encrypted.ciphertext, bytes(case, "ciphertext"));
        if case["delivered"].as_bool().unwrap() {
            assert_eq!(
                receiver
                    .decrypt_with_rng(
                        remote_identity,
                        signed,
                        Some(pre),
                        kind,
                        &encrypted.ciphertext,
                        || {
                            let key = keys[index].clone();
                            index += 1;
                            Ok(key)
                        }
                    )
                    .unwrap(),
                data
            );
        } else {
            delayed = Some(encrypted.ciphertext)
        }
        state(&alice, &case["alice"]);
        state(&bob, &case["bob"]);
        alice = Record::from_json(alice.to_json().unwrap()).unwrap();
        bob = Record::from_json(bob.to_json().unwrap()).unwrap();
    }
    assert_eq!(
        bob.decrypt_with_rng(
            &bi,
            &bsigned,
            None,
            MessageType::Signal,
            &delayed.unwrap(),
            || panic!("old chain should not ratchet")
        )
        .unwrap(),
        b"delayed"
    );
    state(&bob, &f["afterDelayed"]["bob"]);
}
#[test]
fn authentication_failure_replay_and_invalid_bundle_preserve_state() {
    let f = fixture();
    let ai = key(&f["alice"], "identity");
    let bi = key(&f["bob"], "identity");
    let bsigned = key(&f["bob"], "signed");
    let bp = key(&f["bob"], "pre");
    let mut record = Record::default();
    let mut bad = bundle(&f);
    bad.signature[0] ^= 1;
    assert!(matches!(
        record.initialize(&ai, &bad),
        Err(Error::Signature)
    ));
    assert!(!record.has_open_session());
    let wire = bytes(&f["messages"][0], "ciphertext");
    let mut outer = baileys_rs::proto::PreKeySignalMessage::decode(&wire[1..]).unwrap();
    *outer.message.as_mut().unwrap().last_mut().unwrap() ^= 1;
    let mut tampered = vec![0x33];
    tampered.extend(outer.encode_to_vec());
    let before = record.to_json().unwrap();
    assert!(
        record
            .decrypt(&bi, &bsigned, Some(&bp), MessageType::PreKey, &tampered)
            .is_err()
    );
    assert_eq!(record.to_json().unwrap(), before);
    assert!(matches!(
        record.decrypt(&bi, &bsigned, None, MessageType::PreKey, &wire),
        Err(Error::MissingPreKey)
    ));
    assert_eq!(
        record
            .decrypt(&bi, &bsigned, Some(&bp), MessageType::PreKey, &wire)
            .unwrap(),
        bytes(&f["messages"][0], "data")
    );
    let before = record.to_json().unwrap();
    assert!(matches!(
        record.decrypt(&bi, &bsigned, None, MessageType::PreKey, &wire),
        Err(Error::Replay)
    ));
    assert_eq!(record.to_json().unwrap(), before);
}

fn database(folder: &std::path::Path, local: &Value) -> baileys_rs::auth::SqliteAuthStore {
    use baileys_rs::{
        auth::{Credentials, KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
        crypto::{self, SignedKeyPair},
    };
    let store = SqliteAuthStore::open(folder).unwrap();
    let mut creds = Credentials::generate().unwrap();
    creds.signed_identity_key = key(local, "identity");
    let signed = key(local, "signed");
    creds.signed_pre_key = SignedKeyPair {
        signature: creds
            .signed_identity_key
            .sign(&crypto::signal_public_key(&signed.public).unwrap())
            .to_vec(),
        key_pair: signed,
        key_id: 5,
        timestamp_s: None,
    };
    creds.registration_id = local["registration"].as_u64().unwrap() as u16;
    store.save_credentials(&creds).unwrap();
    store
        .set(&[KeyMutation::put("7", KeyValue::PreKey(key(local, "pre")))])
        .unwrap();
    store
}
#[test]
fn persistent_repository_commits_prekey_consumption_and_rolls_back_failures() {
    use baileys_rs::{
        auth::{KeyCategory, KeyStore, SqliteAuthStore},
        signal::{
            direct::Repository,
            mapping::{Mapping, Store},
        },
    };
    let f = fixture();
    let temp = tempfile::tempdir().unwrap();
    let adir = temp.path().join("alice");
    let bdir = temp.path().join("bob");
    let a = database(&adir, &f["alice"]);
    let b = database(&bdir, &f["bob"]);
    Store::new(a.clone())
        .store_mappings(&[Mapping {
            pn: "200@s.whatsapp.net".into(),
            lid: "900@lid".into(),
        }])
        .unwrap();
    let keys: Vec<_> = f["ephemeral"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| KeyPair::from_private(hex(v.as_str().unwrap()).try_into().unwrap()))
        .collect();
    let mut index = 2;
    Repository::new(a.clone())
        .inject_session_with_keys("200:1@s.whatsapp.net", &bundle(&f), &keys[0], &keys[1])
        .unwrap();
    assert!(
        Repository::new(a.clone())
            .validate_session("900:1@lid")
            .unwrap()
    );
    for case in f["messages"].as_array().unwrap() {
        let send_alice = case["sender"] == "alice";
        let (sender, receiver, jid, author) = if send_alice {
            (
                SqliteAuthStore::open(&adir).unwrap(),
                SqliteAuthStore::open(&bdir).unwrap(),
                "200:1@s.whatsapp.net",
                "100:1@s.whatsapp.net",
            )
        } else {
            (
                SqliteAuthStore::open(&bdir).unwrap(),
                SqliteAuthStore::open(&adir).unwrap(),
                "100:1@s.whatsapp.net",
                "200:1@s.whatsapp.net",
            )
        };
        let encrypted = Repository::new(sender)
            .encrypt(jid, &bytes(case, "data"))
            .unwrap();
        assert_eq!(encrypted.ciphertext, bytes(case, "ciphertext"));
        if !case["delivered"].as_bool().unwrap() {
            continue;
        }
        let repo = Repository::new(receiver.clone());
        let ids = [if send_alice { "100.1" } else { "900_1.1" }.into()];
        let before = receiver.get(KeyCategory::Session, &ids).unwrap();
        let mut damaged = encrypted.ciphertext.clone();
        if encrypted.kind == MessageType::PreKey {
            let mut message =
                baileys_rs::proto::PreKeySignalMessage::decode(&damaged[1..]).unwrap();
            *message.message.as_mut().unwrap().last_mut().unwrap() ^= 1;
            damaged = vec![0x33];
            damaged.extend(message.encode_to_vec());
        } else {
            *damaged.last_mut().unwrap() ^= 1;
        }
        assert!(repo.decrypt(author, encrypted.kind, &damaged).is_err());
        assert_eq!(
            serde_json::to_value(&before).unwrap(),
            serde_json::to_value(receiver.get(KeyCategory::Session, &ids).unwrap()).unwrap()
        );
        let plaintext = repo
            .decrypt_with_rng(author, encrypted.kind, &encrypted.ciphertext, || {
                let key = keys[index].clone();
                index += 1;
                Ok(key)
            })
            .unwrap();
        assert_eq!(plaintext, bytes(case, "data"));
    }
    assert!(
        b.get(KeyCategory::PreKey, &["7".into()])
            .unwrap()
            .is_empty()
    );
    assert!(
        !b.get(KeyCategory::IdentityKey, &["100.1".into()])
            .unwrap()
            .is_empty()
    );
    let info = Repository::new(a.clone())
        .session_info("900:1@lid")
        .unwrap()
        .unwrap();
    assert_eq!(info.1, 11);
    let repo = Repository::new(a);
    // The session lives under the LID; deleting by the mapped PN must reach it.
    repo.delete_sessions(&["200:1@s.whatsapp.net".into()])
        .unwrap();
    assert!(!repo.validate_session("900:1@lid").unwrap());
}
#[test]
fn matches_upstream_three_dh_exchange_without_one_time_prekey() {
    let f = fixture();
    let case = &f["noPreKey"];
    let keys: Vec<_> = case["ephemeral"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| KeyPair::from_private(hex(v.as_str().unwrap()).try_into().unwrap()))
        .collect();
    let mut bundle = bundle(&f);
    bundle.pre_key = None;
    let mut alice = Record::default();
    let ai = key(&f["alice"], "identity");
    alice
        .initialize_with_keys(&ai, &bundle, &keys[0], &keys[1])
        .unwrap();
    state(&alice, &case["initial"]);
    let encrypted = alice.encrypt(&ai, 1, &bytes(case, "data")).unwrap();
    assert_eq!(encrypted.ciphertext, bytes(case, "ciphertext"));
    let mut bob = Record::default();
    assert_eq!(
        bob.decrypt_with_rng(
            &key(&f["bob"], "identity"),
            &key(&f["bob"], "signed"),
            None,
            MessageType::PreKey,
            &encrypted.ciphertext,
            || Ok(keys[2].clone())
        )
        .unwrap(),
        bytes(case, "data")
    );
    state(&bob, &case["bob"]);
    state(&alice, &case["alice"]);
}

#[test]
fn concurrent_repository_encryption_never_reuses_message_counters() {
    use baileys_rs::{auth::SqliteAuthStore, signal::direct::Repository};
    let f = fixture();
    let temp = tempfile::tempdir().unwrap();
    let store = database(temp.path(), &f["alice"]);
    Repository::new(store)
        .inject_session("200:1@s.whatsapp.net", &bundle(&f))
        .unwrap();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
    let workers: Vec<_> = (0..8)
        .map(|i| {
            let store = SqliteAuthStore::open(temp.path()).unwrap();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                let data = format!("worker {i}").into_bytes();
                let encrypted = Repository::new(store)
                    .encrypt("200:1@s.whatsapp.net", &data)
                    .unwrap();
                (data, encrypted)
            })
        })
        .collect();
    let mut receiver = Record::default();
    let mut counters = vec![];
    for worker in workers {
        let (data, encrypted) = worker.join().unwrap();
        let outer =
            baileys_rs::proto::PreKeySignalMessage::decode(&encrypted.ciphertext[1..]).unwrap();
        let wire = outer.message.unwrap();
        let inner = baileys_rs::proto::SignalMessage::decode(&wire[1..wire.len() - 8]).unwrap();
        counters.push(inner.counter.unwrap());
        assert_eq!(
            receiver
                .decrypt(
                    &key(&f["bob"], "identity"),
                    &key(&f["bob"], "signed"),
                    Some(&key(&f["bob"], "pre")),
                    encrypted.kind,
                    &encrypted.ciphertext
                )
                .unwrap(),
            data
        );
    }
    counters.sort();
    assert_eq!(counters, (0..8).collect::<Vec<_>>());
}
#[test]
fn accepts_and_keeps_the_skipped_key_limit_upstream_7_1_0_writes() {
    // 7.1.0's `toStoredSession` adds a top-level `skippedMessageKeyLimit`
    // after importing a chain with more than 2000 skipped keys.
    let f = fixture();
    let mut row = f["initial"]["alice"].clone();
    row["skippedMessageKeyLimit"] = 4000.into();
    let record = Record::from_json(row.clone()).unwrap();
    assert!(record.has_open_session());
    assert_eq!(record.to_json().unwrap(), row);
    // A value upstream's `legacySkippedKeyLimit` ignores is dropped, not fatal.
    for ignored in [
        Value::from("4000"),
        Value::from(-1),
        Value::from(1u64 << 33),
    ] {
        row["skippedMessageKeyLimit"] = ignored;
        let json = Record::from_json(row.clone()).unwrap().to_json().unwrap();
        assert!(json.get("skippedMessageKeyLimit").is_none());
    }
    // Other unknown fields are still rejected.
    let mut unknown = f["initial"]["alice"].clone();
    unknown["somethingElse"] = 1.into();
    assert!(Record::from_json(unknown).is_err());
}
#[test]
fn trims_a_stored_chain_with_more_than_2000_skipped_keys_on_load() {
    // libsignal 6 never caps a chain's skipped keys, so a 7.0.2 row can hold
    // more than our running cap. Such a row loads with the oldest keys dropped.
    let f = fixture();
    let ai = key(&f["alice"], "identity");
    let bi = key(&f["bob"], "identity");
    let bsigned = key(&f["bob"], "signed");
    let bp = key(&f["bob"], "pre");
    let registration = 1;
    let mut alice = Record::default();
    alice.initialize(&ai, &bundle(&f)).unwrap();
    let sent: Vec<_> = (0..=2600u32)
        .map(|i| {
            alice
                .encrypt(&ai, registration, format!("m{i}").as_bytes())
                .unwrap()
        })
        .collect();
    let mut bob = Record::default();
    let open = |record: &mut Record, i: usize| {
        record.decrypt(&bi, &bsigned, Some(&bp), sent[i].kind, &sent[i].ciphertext)
    };
    assert_eq!(open(&mut bob, 0).unwrap(), b"m0");
    open(&mut bob, 2000).unwrap();
    let before = bob.to_json().unwrap();
    open(&mut bob, 2600).unwrap();
    // Rebuild the uncapped row libsignal 6 would have stored: 1..=1999 and
    // 2001..=2599, 2598 keys in one chain.
    let mut row = bob.to_json().unwrap();
    let mut grown = 0;
    for (base, session) in row["_sessions"].as_object_mut().unwrap() {
        for (name, chain) in session["_chains"].as_object_mut().unwrap() {
            let old = &before["_sessions"][base]["_chains"][name]["messageKeys"];
            let keys = chain["messageKeys"].as_object_mut().unwrap();
            for (counter, value) in old.as_object().into_iter().flatten() {
                keys.entry(counter.clone()).or_insert(value.clone());
            }
            grown = grown.max(keys.len());
        }
    }
    assert_eq!(grown, 2598);
    let mut loaded = Record::from_json(row).unwrap();
    let json = loaded.to_json().unwrap();
    let largest = json["_sessions"]
        .as_object()
        .unwrap()
        .values()
        .flat_map(|s| s["_chains"].as_object().unwrap().values())
        .map(|c| c["messageKeys"].as_object().unwrap().len())
        .max()
        .unwrap();
    assert_eq!(largest, 2000);
    // The 598 oldest keys are gone; the rest still decrypt.
    assert!(matches!(open(&mut loaded, 598), Err(Error::Replay)));
    assert_eq!(open(&mut loaded, 599).unwrap(), b"m599");
    assert_eq!(open(&mut loaded, 1999).unwrap(), b"m1999");
    assert_eq!(open(&mut loaded, 2599).unwrap(), b"m2599");
    // Rows under the cap load unchanged.
    assert_eq!(
        Record::from_json(before.clone())
            .unwrap()
            .to_json()
            .unwrap(),
        before
    );
}
#[test]
fn keeps_chains_in_creation_order() {
    // Upstream 7.1's importer keeps the newest receiving chains by position, so
    // rows must list chains in creation order, as libsignal writes them.
    let f = fixture();
    let ai = key(&f["alice"], "identity");
    let bi = key(&f["bob"], "identity");
    let bsigned = key(&f["bob"], "signed");
    let bp = key(&f["bob"], "pre");
    let order = |record: &Record| -> Vec<String> {
        let json = record.to_json().unwrap();
        let session = json["_sessions"]
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone();
        session["_chains"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    };
    let mut alice = Record::default();
    alice.initialize(&ai, &bundle(&f)).unwrap();
    let mut bob = Record::default();
    let mut before = Vec::new();
    for round in 0..6 {
        let m = alice
            .encrypt(&ai, 1, format!("a{round}").as_bytes())
            .unwrap();
        bob.decrypt(&bi, &bsigned, Some(&bp), m.kind, &m.ciphertext)
            .unwrap();
        let m = bob
            .encrypt(&bi, 11, format!("b{round}").as_bytes())
            .unwrap();
        alice
            .decrypt(&ai, &ai, None, m.kind, &m.ciphertext)
            .unwrap();
        let after = order(&bob);
        // Surviving chains keep their relative order; new ones come last.
        let kept: Vec<_> = before
            .iter()
            .filter(|k| after.contains(k))
            .cloned()
            .collect();
        assert_eq!(after[..kept.len()], kept[..], "round {round}");
        before = after;
    }
    assert!(before.len() >= 6);
    // A stored order, sorted or not, is kept through load and save.
    let mut row = bob.to_json().unwrap();
    let session = row["_sessions"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap();
    let chains = session["_chains"].as_object().unwrap().clone();
    let mut reversed = serde_json::Map::new();
    for (k, v) in chains.into_iter().rev() {
        reversed.insert(k, v);
    }
    session["_chains"] = Value::Object(reversed);
    assert_eq!(
        Record::from_json(row.clone()).unwrap().to_json().unwrap(),
        row
    );
}
#[test]
fn long_conversations_keep_loading() {
    // libsignal 6 adds a receiving chain per turn and never removes one. Rows
    // with more than 512 chains used to be rejected on load, which broke a chat
    // for good after about 511 turns.
    let f = fixture();
    let ai = key(&f["alice"], "identity");
    let bi = key(&f["bob"], "identity");
    let bsigned = key(&f["bob"], "signed");
    let bp = key(&f["bob"], "pre");
    let chains = |record: &Record| {
        let json = record.to_json().unwrap();
        json["_sessions"]
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap()["_chains"]
            .as_object()
            .unwrap()
            .len()
    };
    let mut alice = Record::default();
    alice.initialize(&ai, &bundle(&f)).unwrap();
    let mut bob = Record::default();
    let first = alice.encrypt(&ai, 1, b"first").unwrap();
    bob.decrypt(&bi, &bsigned, Some(&bp), first.kind, &first.ciphertext)
        .unwrap();
    // A message bob never got leaves a skipped key on an early chain.
    let reply = bob.encrypt(&bi, 11, b"reply").unwrap();
    alice
        .decrypt(&ai, &ai, None, reply.kind, &reply.ciphertext)
        .unwrap();
    let late = alice.encrypt(&ai, 1, b"late").unwrap();
    let next = alice.encrypt(&ai, 1, b"next").unwrap();
    bob.decrypt(&bi, &bsigned, None, next.kind, &next.ciphertext)
        .unwrap();
    let mut previous: Option<baileys_rs::signal::direct::Encrypted> = None;
    let mut pruned = 0;
    for round in 0..600 {
        let m = bob.encrypt(&bi, 11, b"b").unwrap();
        alice
            .decrypt(&ai, &ai, None, m.kind, &m.ciphertext)
            .unwrap();
        let m = alice.encrypt(&ai, 1, b"a").unwrap();
        let count = chains(&bob);
        bob.decrypt(&bi, &bsigned, None, m.kind, &m.ciphertext)
            .unwrap();
        assert!(chains(&bob) <= 512, "round {round}");
        // Right after a prune, a redelivered message from the previous turn
        // is still a used key, not a new ratchet step.
        if chains(&bob) < count
            && let Some(previous) = &previous
        {
            pruned += 1;
            let state = bob.to_json().unwrap();
            assert!(matches!(
                bob.decrypt(&bi, &bsigned, None, previous.kind, &previous.ciphertext),
                Err(Error::Replay)
            ));
            assert_eq!(bob.to_json().unwrap(), state);
        }
        previous = Some(m);
        if round % 50 == 0 || round > 505 && round < 515 {
            bob = Record::from_json(bob.to_json().unwrap())
                .unwrap_or_else(|e| panic!("round {round}: reload failed: {e:?}"));
        }
    }
    assert!(pruned > 0, "the conversation never reached a prune");
    // Pruning dropped only chains that could not decrypt anything.
    assert_eq!(
        bob.decrypt(&bi, &bsigned, None, late.kind, &late.ciphertext)
            .unwrap(),
        b"late"
    );

    // A row stored with more than 512 chains loads, pruned, and still works.
    let mut row = bob.to_json().unwrap();
    let session = row["_sessions"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap();
    let stored = session["_chains"].as_object().unwrap().clone();
    let mut grown = serde_json::Map::new();
    for _ in 0..600 {
        let public = baileys_rs::crypto::signal_public_key(&KeyPair::generate().unwrap().public);
        grown.insert(
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, public.unwrap()),
            serde_json::json!({"chainKey":{"counter":0},"chainType":2,"messageKeys":{}}),
        );
    }
    grown.extend(stored);
    session["_chains"] = Value::Object(grown);
    let mut loaded = Record::from_json(row).unwrap();
    assert!(chains(&loaded) <= 512);
    let m = alice.encrypt(&ai, 1, b"after load").unwrap();
    assert_eq!(
        loaded
            .decrypt(&bi, &bsigned, None, m.kind, &m.ciphertext)
            .unwrap(),
        b"after load"
    );
}
#[test]
fn migrates_pre_v1_rows_like_libsignal() {
    // libsignal 6's SessionRecord.migrate: a row without `version` may keep
    // `registrationId` at the top level; it moves into each session.
    let v1 = fixture()["initial"]["alice"].clone();
    let mut old = v1.clone();
    let registration = {
        let row = old.as_object_mut().unwrap();
        row.remove("version");
        let sessions = row["_sessions"].as_object_mut().unwrap();
        let mut registration = Value::Null;
        for session in sessions.values_mut() {
            registration = session
                .as_object_mut()
                .unwrap()
                .remove("registrationId")
                .unwrap();
        }
        registration
    };
    old["registrationId"] = registration;
    assert_eq!(
        Record::from_json(old.clone()).unwrap().to_json().unwrap(),
        v1
    );
    // A pre-v1 row whose sessions already have their ids keeps them.
    let mut kept = v1.clone();
    kept.as_object_mut().unwrap().remove("version");
    kept["registrationId"] = 999.into();
    assert_eq!(Record::from_json(kept).unwrap().to_json().unwrap(), v1);
    // Rows that libsignal would also refuse stay refused.
    let mut unknown = v1.clone();
    unknown["version"] = "v2".into();
    assert!(Record::from_json(unknown).is_err());
    let mut without = old.clone();
    without.as_object_mut().unwrap().remove("registrationId");
    assert!(Record::from_json(without).is_err());
}
