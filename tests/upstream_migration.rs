//! Upstream's auth-state migration matrix (`__tests__/Migration/migration-matrix.test.ts`
//! at v7.1.1), run against this port. `tests/fixtures/upstream-migration/` holds
//! the multi-file auth folders upstream wrote with every release from 6.7.24 to
//! 7.0.2 (MIT, copied unchanged), each with a manifest of the records written
//! and of messages left pending. Every folder must import, list exactly the
//! records upstream wrote, decrypt the pending messages, and carry on both
//! conversations without starting new sessions.
use baileys_rs::{
    auth::SqliteAuthStore,
    signal::{
        SenderKeyName,
        direct::{MessageType, Repository},
        group,
    },
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

const PARTIES: [&str; 2] = ["alice", "bob"];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/upstream-migration")
}

fn manifest(version: &str) -> Value {
    serde_json::from_slice(&std::fs::read(root().join(version).join("manifest.json")).unwrap())
        .unwrap()
}

/// The multi-file adapter's lossy file names (`/` → `__`, `:` → `-`), mapped
/// back to the ids the manifest lists.
fn id_map(keys: &Value) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for (category, ids) in keys.as_object().unwrap() {
        for id in ids.as_array().unwrap() {
            let id = id.as_str().unwrap();
            let file = format!(
                "{category}-{}.json",
                id.replace('/', "__").replace(':', "-")
            );
            map.insert(file, id.to_owned());
        }
    }
    map
}

struct Party {
    store: SqliteAuthStore,
    direct: Repository,
    group: group::Repository,
    _dir: tempfile::TempDir,
}

fn open(version: &str, manifest: &Value, name: &str) -> Party {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteAuthStore::open_file(dir.path().join("auth.sqlite3")).unwrap();
    let folder = root()
        .join(version)
        .join(manifest["parties"][name]["dir"].as_str().unwrap());
    store
        .import_baileys_folder(&folder, &id_map(&manifest["keyIds"][name]))
        .unwrap_or_else(|error| panic!("{version} {name}: import failed: {error:?}"));
    Party {
        direct: Repository::new(store.clone()),
        group: group::Repository::new(store.clone()),
        store,
        _dir: dir,
    }
}

fn stored_ids(store: &SqliteAuthStore) -> BTreeMap<String, BTreeSet<String>> {
    let sql = rusqlite::Connection::open(store.path().unwrap()).unwrap();
    let mut statement = sql.prepare("SELECT category, id FROM signal_keys").unwrap();
    let mut ids: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for row in statement
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .unwrap()
    {
        let (category, id) = row.unwrap();
        ids.entry(category).or_default().insert(id);
    }
    ids
}

fn versions() -> Vec<String> {
    let mut versions: Vec<_> = std::fs::read_dir(root())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    versions.sort();
    versions
}

fn check(version: &str) -> Vec<String> {
    let manifest = manifest(version);
    let mut failures = Vec::new();
    let mut fail = |what: String| failures.push(format!("{version}: {what}"));
    let parties: BTreeMap<&str, Party> = PARTIES
        .iter()
        .map(|name| (*name, open(version, &manifest, name)))
        .collect();
    let jid = |name: &str| {
        manifest["parties"][name]["jid"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let peer = |name: &str| if name == "alice" { "bob" } else { "alice" };

    for name in PARTIES {
        let party = &parties[name];
        let creds_file = root().join(version).join(name).join("creds.json");
        let original: Value = serde_json::from_slice(&std::fs::read(creds_file).unwrap()).unwrap();
        let creds = party.store.load_credentials().unwrap();
        if u64::from(creds.registration_id) != original["registrationId"].as_u64().unwrap() {
            fail(format!("{name}: registration id changed"));
        }
        let stored = stored_ids(&party.store);
        for (category, ids) in manifest["keyIds"][name].as_object().unwrap() {
            let expected: BTreeSet<String> = ids
                .as_array()
                .unwrap()
                .iter()
                .map(|id| id.as_str().unwrap().to_owned())
                .collect();
            let actual = stored.get(category).cloned().unwrap_or_default();
            if actual != expected {
                fail(format!(
                    "{name}: {category} ids {actual:?}, upstream wrote {expected:?}"
                ));
            }
        }
    }

    for message in manifest["pending"].as_array().unwrap() {
        let id = message["id"].as_str().unwrap();
        let receiver = &parties[message["receiver"].as_str().unwrap()];
        let ciphertext = STANDARD
            .decode(message["ciphertext"].as_str().unwrap())
            .unwrap();
        let result = if message["kind"] == "dm" {
            let kind = if message["type"] == "pkmsg" {
                MessageType::PreKey
            } else {
                MessageType::Signal
            };
            receiver
                .direct
                .decrypt(message["jid"].as_str().unwrap(), kind, &ciphertext)
        } else {
            let name = SenderKeyName::new(
                message["group"].as_str().unwrap(),
                message["authorJid"].as_str().unwrap(),
            )
            .unwrap();
            receiver.group.decrypt(&name, &ciphertext)
        };
        match result {
            Ok(plaintext) if plaintext == message["plaintext"].as_str().unwrap().as_bytes() => {}
            Ok(_) => fail(format!("pending {id}: wrong plaintext")),
            Err(error) => fail(format!("pending {id}: {error:?}")),
        }
    }

    // Both directions continue on the stored sessions: a pkmsg would mean a new
    // session was started instead.
    for round in 1..=3 {
        for from in PARTIES {
            let to = peer(from);
            let text = format!("after upgrade {from}->{to} round {round}");
            let sent = match parties[from].direct.encrypt(&jid(to), text.as_bytes()) {
                Ok(sent) => sent,
                Err(error) => {
                    fail(format!("dm {from}->{to}: encrypt: {error:?}"));
                    continue;
                }
            };
            if !matches!(sent.kind, MessageType::Signal) {
                fail(format!("dm {from}->{to}: started a new session"));
            }
            match parties[to]
                .direct
                .decrypt(&jid(from), sent.kind, &sent.ciphertext)
            {
                Ok(plaintext) if plaintext == text.as_bytes() => {}
                Ok(_) => fail(format!("dm {from}->{to}: wrong plaintext")),
                Err(error) => fail(format!("dm {from}->{to}: decrypt: {error:?}")),
            }
        }
    }

    let group_id = manifest["group"].as_str().unwrap();
    for from in PARTIES {
        let name = SenderKeyName::new(group_id, &jid(from)).unwrap();
        if !parties[from].group.has_sender_key(&name).unwrap() {
            fail(format!("group {from}: no stored sender key"));
            continue;
        }
        for i in 1..=2 {
            let text = format!("after upgrade group {from} #{i}");
            // No distribution message is processed: the receiver must still hold the chain.
            let sent = parties[from].group.encrypt(&name, text.as_bytes()).unwrap();
            match parties[peer(from)].group.decrypt(&name, &sent.ciphertext) {
                Ok(plaintext) if plaintext == text.as_bytes() => {}
                Ok(_) => fail(format!("group {from} #{i}: wrong plaintext")),
                Err(error) => fail(format!("group {from} #{i}: {error:?}")),
            }
        }
    }

    if manifest["addressing"] == "lid" {
        for name in PARTIES {
            let other = &manifest["parties"][peer(name)];
            let mappings = parties[name].direct.lid_mapping();
            let lid = mappings
                .get_lid_for_pn(other["pnJid"].as_str().unwrap())
                .unwrap();
            if lid.as_deref() != other["lidJid"].as_str() {
                fail(format!("{name}: LID for the peer's PN is {lid:?}"));
            }
            let pn = mappings
                .get_pn_for_lid(other["lidJid"].as_str().unwrap())
                .unwrap();
            if pn.as_deref() != other["pnJid"].as_str() {
                fail(format!("{name}: PN for the peer's LID is {pn:?}"));
            }
        }
        // Sending to the phone number lands on the existing LID session.
        let pn = manifest["parties"]["bob"]["pnJid"].as_str().unwrap();
        match parties["alice"]
            .direct
            .encrypt(pn, b"addressed by phone number")
        {
            Ok(sent) if matches!(sent.kind, MessageType::Signal) => {
                let plain =
                    parties["bob"]
                        .direct
                        .decrypt(&jid("alice"), sent.kind, &sent.ciphertext);
                if plain.as_deref().ok() != Some(&b"addressed by phone number"[..]) {
                    fail(format!("dm by phone number: {plain:?}"));
                }
            }
            Ok(_) => fail("dm by phone number: started a new session".into()),
            Err(error) => fail(format!("dm by phone number: {error:?}")),
        }
    }
    failures
}

#[test]
fn imports_and_continues_every_upstream_release_auth_folder() {
    let versions = versions();
    assert!(versions.len() >= 19, "fixtures missing: {versions:?}");
    let failures: Vec<String> = versions.iter().flat_map(|v| check(v)).collect();
    assert!(
        failures.is_empty(),
        "{} failures:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
