//! Out-of-tree experiment (2026-12-07): can wacore-libsignal 0.8.0 run on
//! session rows that baileys-rs and upstream Baileys stored, and can its
//! projection go back? Results are in `WACORE_EVALUATION.md` ("Experiment").
//!
//! ```sh
//! cd experiments/wacore-interop && cargo run --release
//! ```
//!
//! Not part of the workspace; it has its own `target/` (delete it afterwards).
use async_trait::async_trait;
use baileys_rs::{
    auth::{KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
    crypto::KeyPair as BKeyPair,
    signal::direct::{self, Bundle, MessageType, PublicPreKey, Record},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde_json::{Map, Value, json};
use std::{collections::HashMap, path::Path};
use wacore_libsignal::{core::*, protocol::*};

// ---------- JSON v1 <-> wacore typed v1 ----------

fn b(v: &Value) -> Result<Bytes, String> {
    let s = match v {
        Value::String(s) => s.clone(),
        Value::Object(o) if o.get("type") == Some(&json!("Buffer")) => {
            o["data"].as_str().ok_or("buffer data")?.to_owned()
        }
        other => return Err(format!("not bytes: {other}")),
    };
    STANDARD
        .decode(s)
        .map(Bytes::from)
        .map_err(|e| e.to_string())
}
fn e(bytes: &[u8]) -> Value {
    Value::String(STANDARD.encode(bytes))
}
fn num(v: &Value) -> Result<i64, String> {
    v.as_i64().ok_or_else(|| format!("not a number: {v}"))
}

fn to_legacy(row: &Value) -> Result<LegacySessionRecordV1, String> {
    let mut sessions = Vec::new();
    for (index_key, s) in row["_sessions"].as_object().ok_or("no _sessions")? {
        let r = &s["currentRatchet"];
        let i = &s["indexInfo"];
        let mut chains = Vec::new();
        for (ratchet_key, c) in s["_chains"].as_object().ok_or("no _chains")? {
            let mut message_keys = Vec::new();
            for (n, seed) in c["messageKeys"].as_object().ok_or("no messageKeys")? {
                message_keys.push(LegacySessionMessageKeyV1 {
                    index: n.parse().map_err(|_| "key index")?,
                    seed: b(seed)?,
                });
            }
            chains.push(LegacySessionChainV1 {
                ratchet_key: b(&Value::String(ratchet_key.clone()))?,
                role: LegacySessionChainRoleV1::try_from(num(&c["chainType"])? as u32)
                    .map_err(|e| e.to_string())?,
                chain_key: LegacySessionChainKeyV1 {
                    counter: LegacySessionChainCounterV1::new(num(&c["chainKey"]["counter"])?)
                        .map_err(|e| e.to_string())?,
                    key: match c["chainKey"].get("key") {
                        Some(k) if !k.is_null() => Some(b(k)?),
                        _ => None,
                    },
                },
                message_keys,
            });
        }
        let pending_pre_key = match s.get("pendingPreKey") {
            Some(p) if !p.is_null() => Some(LegacySessionPendingPreKeyV1 {
                pre_key_id: p.get("preKeyId").and_then(Value::as_u64).map(|v| v as u32),
                signed_pre_key_id: num(&p["signedKeyId"])? as u32,
                base_key: b(&p["baseKey"])?,
            }),
            _ => None,
        };
        sessions.push(LegacyIndexedSessionV1 {
            index_key: b(&Value::String(index_key.clone()))?,
            session: LegacySessionV1 {
                registration_id: num(&s["registrationId"])? as u32,
                ratchet: LegacySessionRatchetV1 {
                    key_pair: LegacySessionKeyPairV1 {
                        public: b(&r["ephemeralKeyPair"]["pubKey"])?,
                        private: b(&r["ephemeralKeyPair"]["privKey"])?,
                    },
                    last_remote_ephemeral_key: b(&r["lastRemoteEphemeralKey"])?,
                    previous_counter: num(&r["previousCounter"])?,
                    root_key: b(&r["rootKey"])?,
                },
                index: LegacySessionIndexV1 {
                    base_key: b(&i["baseKey"])?,
                    base_key_role: LegacySessionBaseKeyRoleV1::try_from(
                        num(&i["baseKeyType"])? as u32
                    )
                    .map_err(|e| e.to_string())?,
                    disposition: LegacySessionDispositionV1::from_closed_timestamp(num(
                        &i["closed"],
                    )?)
                    .map_err(|e| e.to_string())?,
                    used_at_ms: num(&i["used"])? as u64,
                    created_at_ms: num(&i["created"])? as u64,
                    remote_identity_key: b(&i["remoteIdentityKey"])?,
                },
                chains,
                pending_pre_key,
            },
        });
    }
    LegacySessionRecordV1::from_indexed_sessions(sessions).map_err(|e| format!("{e:?}"))
}

fn from_legacy(record: LegacySessionRecordV1) -> Value {
    let mut sessions = Map::new();
    for indexed in record.into_indexed_sessions() {
        let s = indexed.session;
        let mut chains = Map::new();
        for c in s.chains {
            let mut keys = Map::new();
            for k in c.message_keys {
                keys.insert(k.index.to_string(), e(&k.seed));
            }
            let mut chain_key = Map::new();
            chain_key.insert("counter".into(), json!(c.chain_key.counter.value()));
            if let Some(key) = c.chain_key.key {
                chain_key.insert("key".into(), e(&key));
            }
            chains.insert(
                STANDARD.encode(&c.ratchet_key),
                json!({"chainKey": chain_key, "chainType": match c.role { LegacySessionChainRoleV1::Sending => 1, LegacySessionChainRoleV1::Receiving => 2 }, "messageKeys": keys}),
            );
        }
        let mut session = json!({
            "registrationId": s.registration_id,
            "currentRatchet": {
                "ephemeralKeyPair": {"pubKey": e(&s.ratchet.key_pair.public), "privKey": e(&s.ratchet.key_pair.private)},
                "lastRemoteEphemeralKey": e(&s.ratchet.last_remote_ephemeral_key),
                "previousCounter": s.ratchet.previous_counter,
                "rootKey": e(&s.ratchet.root_key),
            },
            "indexInfo": {
                "baseKey": e(&s.index.base_key),
                "baseKeyType": match s.index.base_key_role { LegacySessionBaseKeyRoleV1::Local => 1, LegacySessionBaseKeyRoleV1::Remote => 2 },
                "closed": s.index.disposition.closed_timestamp(),
                "used": s.index.used_at_ms,
                "created": s.index.created_at_ms,
                "remoteIdentityKey": e(&s.index.remote_identity_key),
            },
            "_chains": chains,
        });
        if let Some(p) = s.pending_pre_key {
            let mut pending =
                json!({"signedKeyId": p.signed_pre_key_id, "baseKey": e(&p.base_key)});
            if let Some(id) = p.pre_key_id {
                pending["preKeyId"] = json!(id);
            }
            session["pendingPreKey"] = pending;
        }
        sessions.insert(STANDARD.encode(&indexed.index_key), session);
    }
    json!({"_sessions": sessions, "version": "v1"})
}

// ---------- minimal in-memory wacore stores ----------

#[derive(Default)]
struct Sessions(HashMap<ProtocolAddress, SessionRecord>);
#[async_trait]
impl SessionStore for Sessions {
    async fn load_session(&self, a: &ProtocolAddress) -> error::Result<Option<SessionRecord>> {
        Ok(self.0.get(a).cloned())
    }
    async fn store_session(&mut self, a: &ProtocolAddress, r: SessionRecord) -> error::Result<()> {
        self.0.insert(a.clone(), r);
        Ok(())
    }
}
struct Identity {
    pair: IdentityKeyPair,
    registration: u32,
}
#[async_trait]
impl IdentityKeyStore for Identity {
    async fn get_identity_key_pair(&self) -> error::Result<IdentityKeyPair> {
        Ok(self.pair.clone())
    }
    async fn get_local_registration_id(&self) -> error::Result<u32> {
        Ok(self.registration)
    }
    async fn save_identity(
        &mut self,
        _: &ProtocolAddress,
        _: &IdentityKey,
    ) -> error::Result<IdentityChange> {
        Ok(IdentityChange::NewOrUnchanged)
    }
    async fn is_trusted_identity(
        &self,
        _: &ProtocolAddress,
        _: &IdentityKey,
        _: Direction,
    ) -> error::Result<bool> {
        Ok(true)
    }
    async fn get_identity(&self, _: &ProtocolAddress) -> error::Result<Option<IdentityKey>> {
        Ok(None)
    }
}

/// One party running wacore on an imported row.
struct Wa {
    sessions: Sessions,
    identity: Identity,
    address: ProtocolAddress,
}
impl Wa {
    fn import(row: &Value, private: &[u8], registration: u32) -> Result<Self, String> {
        let private = PrivateKey::deserialize(private).map_err(|e| format!("{e:?}"))?;
        let public = private.public_key().map_err(|e| format!("{e:?}"))?;
        let identity_key = IdentityKey::new(public);
        let record = to_legacy(row)?
            .into_session_record(LegacySessionLocalContext {
                identity_key,
                registration_id: registration,
            })
            .map_err(|e| format!("import: {e:?}"))?;
        let address = ProtocolAddress::new("peer", DeviceId::from(1));
        let mut sessions = Sessions::default();
        sessions.0.insert(address.clone(), record);
        Ok(Self {
            sessions,
            identity: Identity {
                pair: IdentityKeyPair::new(identity_key, private),
                registration,
            },
            address,
        })
    }
    async fn decrypt(&mut self, wire: &[u8]) -> Result<Vec<u8>, String> {
        let message = SignalMessage::try_from(wire).map_err(|e| format!("parse: {e:?}"))?;
        let mut rng = rand::make_rng::<rand::rngs::StdRng>();
        message_decrypt_signal(
            &message,
            &self.address,
            &mut self.sessions,
            &mut self.identity,
            &mut rng,
        )
        .await
        .map(|r| r.plaintext)
        .map_err(|e| format!("decrypt: {e:?}"))
    }
    async fn encrypt(&mut self, text: &[u8]) -> Result<(MessageType, Vec<u8>), String> {
        let sent = message_encrypt(text, &self.address, &mut self.sessions, &mut self.identity)
            .await
            .map_err(|e| format!("encrypt: {e:?}"))?;
        let kind = match sent {
            CiphertextMessage::PreKeySignalMessage(_) => MessageType::PreKey,
            _ => MessageType::Signal,
        };
        Ok((kind, sent.serialize().to_vec()))
    }
    fn project(&self) -> Result<Value, String> {
        let record = self.sessions.0[&self.address].clone();
        let legacy = record
            .into_legacy_session_v1_operational()
            .map_err(|e| format!("project: {e:?}"))?;
        Ok(from_legacy(legacy))
    }
}

// ---------- part A: upstream's 19-release corpus (control) ----------

fn read(path: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}
fn creds_private(creds: &Value) -> Vec<u8> {
    b(&creds["signedIdentityKey"]["private"]).unwrap().to_vec()
}
fn id_map(keys: &Value) -> std::collections::BTreeMap<String, String> {
    let mut map = std::collections::BTreeMap::new();
    for (category, ids) in keys.as_object().unwrap() {
        for id in ids.as_array().unwrap() {
            let id = id.as_str().unwrap();
            map.insert(
                format!(
                    "{category}-{}.json",
                    id.replace('/', "__").replace(':', "-")
                ),
                id.to_owned(),
            );
        }
    }
    map
}

async fn corpus(root: &Path) -> Vec<(String, String)> {
    let mut results = Vec::new();
    let mut versions: Vec<_> = std::fs::read_dir(root)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    versions.sort();
    for version in versions {
        let dir = root.join(&version);
        let manifest = read(&dir.join("manifest.json"));
        let outcome: Result<String, String> = async {
            let bob_creds = read(&dir.join("bob/creds.json"));
            let alice_id = manifest["keyIds"]["bob"]["session"][0].as_str().unwrap().to_owned();
            let row = read(&dir.join(format!("bob/session-{alice_id}.json")));
            let mut wa = Wa::import(&row, &creds_private(&bob_creds), bob_creds["registrationId"].as_u64().unwrap() as u32)?;
            let mut decrypted = 0;
            for m in manifest["pending"].as_array().unwrap() {
                if m["kind"] != "dm" || m["receiver"] != "bob" {
                    continue;
                }
                let wire = STANDARD.decode(m["ciphertext"].as_str().unwrap()).unwrap();
                let plain = wa.decrypt(&wire).await.map_err(|e| format!("pending {}: {e}", m["id"]))?;
                if plain != m["plaintext"].as_str().unwrap().as_bytes() {
                    return Err(format!("pending {}: wrong plaintext", m["id"]));
                }
                decrypted += 1;
            }
            // Rollback: project, load in baileys-rs, continue both ways there.
            let projected = wa.project()?;
            Record::from_json(projected.clone()).map_err(|e| format!("baileys-rs rejects the projection: {e:?}"))?;
            let tmp = tempfile::tempdir().unwrap();
            let open = |name: &str| {
                let store = SqliteAuthStore::open_file(tmp.path().join(format!("{name}.sqlite3"))).unwrap();
                store.import_baileys_folder(dir.join(name), &id_map(&manifest["keyIds"][name])).unwrap();
                store
            };
            let (alice, bob) = (open("alice"), open("bob"));
            bob.set(&[KeyMutation::put(alice_id.clone(), KeyValue::Session(projected))]).unwrap();
            let (ra, rb) = (direct::Repository::new(alice.clone()), direct::Repository::new(bob.clone()));
            let ja = manifest["parties"]["alice"]["jid"].as_str().unwrap();
            let jb = manifest["parties"]["bob"]["jid"].as_str().unwrap();
            for round in 0..3 {
                let t = format!("a->b {round}");
                let sent = ra.encrypt(jb, t.as_bytes()).map_err(|e| format!("rs a->b: {e:?}"))?;
                if !matches!(sent.kind, MessageType::Signal) { return Err("rs a->b started a new session".into()); }
                let p = rb.decrypt(ja, sent.kind, &sent.ciphertext).map_err(|e| format!("rs b decrypt after rollback: {e:?}"))?;
                if p != t.as_bytes() { return Err("rs b wrong plaintext".into()); }
                let t = format!("b->a {round}");
                let sent = rb.encrypt(ja, t.as_bytes()).map_err(|e| format!("rs b->a after rollback: {e:?}"))?;
                if !matches!(sent.kind, MessageType::Signal) { return Err("rs b->a started a new session".into()); }
                let p = ra.decrypt(jb, sent.kind, &sent.ciphertext).map_err(|e| format!("rs a decrypt: {e:?}"))?;
                if p != t.as_bytes() { return Err("rs a wrong plaintext".into()); }
            }
            Ok(format!("{decrypted} pending decrypted in wacore; projection loads and continues in baileys-rs"))
        }
        .await;
        results.push((version, outcome.unwrap_or_else(|e| format!("FAIL {e}"))));
    }
    results
}

// ---------- part B: rows written by baileys-rs ----------

fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
struct Fx {
    ai: BKeyPair,
    bi: BKeyPair,
    bs: BKeyPair,
    bp: BKeyPair,
    bundle: Bundle,
}
fn fx() -> Fx {
    let f: Value = serde_json::from_slice(
        &std::fs::read(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/direct.json"
        ))
        .unwrap(),
    )
    .unwrap();
    let key = |p: &str, n: &str| {
        BKeyPair::from_private(hex(f[p][n].as_str().unwrap()).try_into().unwrap())
    };
    let bb = &f["bundle"];
    Fx {
        ai: key("alice", "identity"),
        bi: key("bob", "identity"),
        bs: key("bob", "signed"),
        bp: key("bob", "pre"),
        bundle: Bundle {
            registration_id: bb["registrationId"].as_u64().unwrap() as u32,
            identity: hex(bb["identityKey"].as_str().unwrap()),
            signed: PublicPreKey {
                id: 5,
                public: hex(bb["signedPreKey"]["publicKey"].as_str().unwrap()),
            },
            signature: hex(bb["signedPreKey"]["signature"].as_str().unwrap()),
            pre_key: Some(PublicPreKey {
                id: 7,
                public: hex(bb["preKey"]["publicKey"].as_str().unwrap()),
            }),
        },
    }
}
const BOB_REG: u32 = 11;
const ALICE_REG: u32 = 1;

/// alice (initiator) and bob, after alice's first message reached bob.
fn start(f: &Fx) -> (Record, Record) {
    let mut alice = Record::default();
    alice.initialize(&f.ai, &f.bundle).unwrap();
    let first = alice.encrypt(&f.ai, ALICE_REG, b"hello").unwrap();
    let mut bob = Record::default();
    bob.decrypt(&f.bi, &f.bs, Some(&f.bp), first.kind, &first.ciphertext)
        .unwrap();
    (alice, bob)
}
fn ab(f: &Fx, alice: &mut Record, bob: &mut Record, text: &str) {
    let m = alice.encrypt(&f.ai, ALICE_REG, text.as_bytes()).unwrap();
    assert_eq!(
        bob.decrypt(&f.bi, &f.bs, Some(&f.bp), m.kind, &m.ciphertext)
            .unwrap(),
        text.as_bytes()
    );
}
fn ba(f: &Fx, alice: &mut Record, bob: &mut Record, text: &str) {
    let m = bob.encrypt(&f.bi, BOB_REG, text.as_bytes()).unwrap();
    assert_eq!(
        alice
            .decrypt(&f.ai, &f.ai, None, m.kind, &m.ciphertext)
            .unwrap(),
        text.as_bytes()
    );
}

/// Import bob's row into wacore, decrypt `wire`, then continue in wacore and
/// roll back: project, reload in baileys-rs, and exchange more messages there.
async fn bob_case(
    f: &Fx,
    alice: &mut Record,
    bob: &Record,
    wire: &[u8],
    expected: &[u8],
) -> Result<String, String> {
    let mut wa = Wa::import(&bob.to_json().unwrap(), &f.bi.private, BOB_REG)?;
    let plain = wa.decrypt(wire).await?;
    if plain != expected {
        return Err("wrong plaintext".into());
    }
    let (kind, reply) = wa.encrypt(b"wacore reply").await?;
    let got = alice
        .decrypt(&f.ai, &f.ai, None, kind, &reply)
        .map_err(|e| format!("baileys-rs alice can't read wacore's reply: {e:?}"))?;
    if got != b"wacore reply" {
        return Err("wrong reply".into());
    }
    let mut back = Record::from_json(wa.project()?)
        .map_err(|e| format!("baileys-rs rejects the projection: {e:?}"))?;
    ab(f, alice, &mut back, "after rollback a->b");
    ba(f, alice, &mut back, "after rollback b->a");
    Ok("decrypts in wacore, replies, and rolls back".into())
}

async fn rows() -> Vec<(String, String)> {
    let f = fx();
    let mut out = Vec::new();

    // B1: alice's row still carries a pending pre-key (bob hasn't replied yet).
    {
        let mut alice = Record::default();
        alice.initialize(&f.ai, &f.bundle).unwrap();
        let first = alice.encrypt(&f.ai, ALICE_REG, b"hello").unwrap();
        let has_pending = alice
            .to_json()
            .unwrap()
            .to_string()
            .contains("pendingPreKey");
        let r: Result<String, String> = async {
            let mut bob = Record::default();
            bob.decrypt(&f.bi, &f.bs, Some(&f.bp), first.kind, &first.ciphertext)
                .unwrap();
            let reply = bob.encrypt(&f.bi, BOB_REG, b"reply").unwrap();
            let mut wa = Wa::import(&alice.to_json().unwrap(), &f.ai.private, ALICE_REG)?;
            let p = wa.decrypt(&reply.ciphertext).await?;
            if p != b"reply" {
                return Err("wrong plaintext".into());
            }
            let mut back = Record::from_json(wa.project()?)
                .map_err(|e| format!("rollback rejected: {e:?}"))?;
            ab(&f, &mut back, &mut bob, "after rollback");
            Ok(format!(
                "pendingPreKey present: {has_pending}; decrypts the reply and rolls back"
            ))
        }
        .await;
        out.push((
            "B1 initiator with a pending pre-key".into(),
            r.unwrap_or_else(|e| format!("FAIL {e}")),
        ));
    }

    // B2: bob holds skipped keys; a skipped message arrives late.
    {
        let (mut alice, mut bob) = start(&f);
        ba(&f, &mut alice, &mut bob, "turn");
        let sent: Vec<_> = (0..5)
            .map(|i| {
                alice
                    .encrypt(&f.ai, ALICE_REG, format!("m{i}").as_bytes())
                    .unwrap()
            })
            .collect();
        bob.decrypt(&f.bi, &f.bs, None, sent[4].kind, &sent[4].ciphertext)
            .unwrap();
        let r = bob_case(&f, &mut alice, &bob, &sent[1].ciphertext, b"m1").await;
        out.push((
            "B2 skipped keys, late message".into(),
            r.unwrap_or_else(|e| format!("FAIL {e}")),
        ));
    }

    // B3: an old skipped key on a receiving chain older than the newest 5.
    {
        let (mut alice, mut bob) = start(&f);
        ba(&f, &mut alice, &mut bob, "turn");
        let old = alice.encrypt(&f.ai, ALICE_REG, b"old").unwrap();
        let _newer = alice.encrypt(&f.ai, ALICE_REG, b"newer").unwrap();
        bob.decrypt(&f.bi, &f.bs, None, _newer.kind, &_newer.ciphertext)
            .unwrap();
        for i in 0..7 {
            ba(&f, &mut alice, &mut bob, &format!("pong {i}"));
            ab(&f, &mut alice, &mut bob, &format!("ping {i}"));
        }
        let chains = bob.to_json().unwrap()["_sessions"]
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap()["_chains"]
            .as_object()
            .unwrap()
            .len();
        let rs = bob
            .clone()
            .decrypt(&f.bi, &f.bs, None, old.kind, &old.ciphertext)
            .is_ok();
        let r = bob_case(&f, &mut alice, &bob, &old.ciphertext, b"old").await;
        out.push((
            format!("B3 skipped key {chains} chains back (baileys-rs decrypts: {rs})"),
            r.unwrap_or_else(|e| format!("FAIL {e}")),
        ));
    }

    // B4: bob has an archived session; a late message on it arrives.
    {
        let (mut alice, mut bob) = start(&f);
        ba(&f, &mut alice, &mut bob, "turn");
        let late = alice
            .encrypt(&f.ai, ALICE_REG, b"late on old session")
            .unwrap();
        // alice starts over: a new session, which archives bob's first one.
        let mut alice2 = Record::default();
        alice2.initialize(&f.ai, &f.bundle).unwrap();
        let first = alice2.encrypt(&f.ai, ALICE_REG, b"new session").unwrap();
        bob.decrypt(&f.bi, &f.bs, Some(&f.bp), first.kind, &first.ciphertext)
            .unwrap();
        let sessions = bob.to_json().unwrap()["_sessions"]
            .as_object()
            .unwrap()
            .len();
        let r: Result<String, String> = async {
            let mut wa = Wa::import(&bob.to_json().unwrap(), &f.bi.private, BOB_REG)?;
            let p = wa.decrypt(&late.ciphertext).await?;
            if p != b"late on old session" {
                return Err("wrong plaintext".into());
            }
            Record::from_json(wa.project()?).map_err(|e| format!("rollback rejected: {e:?}"))?;
            Ok(format!(
                "{sessions} sessions in the row; decrypts on the archived one; projection loads"
            ))
        }
        .await;
        out.push((
            "B4 archived session, late message".into(),
            r.unwrap_or_else(|e| format!("FAIL {e}")),
        ));
    }

    // B5: a chain at the 2000-key cap; B6: with skippedMessageKeyLimit 4000.
    for (label, limit) in [
        ("B5 chain with 2000 skipped keys", None),
        ("B6 same, skippedMessageKeyLimit 4000", Some(4000)),
    ] {
        let (mut alice, mut bob) = start(&f);
        ba(&f, &mut alice, &mut bob, "turn");
        let sent: Vec<_> = (0..=2002)
            .map(|i| {
                alice
                    .encrypt(&f.ai, ALICE_REG, format!("k{i}").as_bytes())
                    .unwrap()
            })
            .collect();
        bob.decrypt(&f.bi, &f.bs, None, sent[1000].kind, &sent[1000].ciphertext)
            .unwrap();
        bob.decrypt(&f.bi, &f.bs, None, sent[2001].kind, &sent[2001].ciphertext)
            .unwrap();
        let mut row = bob.to_json().unwrap();
        if let Some(limit) = limit {
            row["skippedMessageKeyLimit"] = json!(limit);
        }
        let r: Result<String, String> = async {
            let mut wa = Wa::import(&row, &f.bi.private, BOB_REG)?;
            let p = wa.decrypt(&sent[3].ciphertext).await?;
            if p != b"k3" {
                return Err("wrong plaintext".into());
            }
            Record::from_json(wa.project()?).map_err(|e| format!("rollback rejected: {e:?}"))?;
            Ok("imports, decrypts a skipped key, projection loads".into())
        }
        .await;
        out.push((label.into(), r.unwrap_or_else(|e| format!("FAIL {e}"))));
    }
    out
}

#[tokio::main]
async fn main() {
    let root = Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/upstream-migration"
    ));
    println!("== A: upstream corpus (bob's row for alice)");
    for (v, r) in corpus(root).await {
        println!("{v:12} {r}");
    }
    println!("== B: rows written by baileys-rs");
    for (c, r) in rows().await {
        println!("{c}: {r}");
    }
}
