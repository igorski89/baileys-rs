//! Upstream master's pre-key upload pause and digest check
//! (`__tests__/Utils/prekey-digest.test.ts`).
use baileys_rs::auth::Credentials;
use baileys_rs::binary::{BinaryNode, NodeContent};
use baileys_rs::crypto::KeyPair;
use baileys_rs::prekeys::{
    Digest, DigestError, DigestResult, PendingPreKeyUpload, compare, in_repair_cooldown,
    parse_digest, reserve_repair_id, upload_wait,
};
use sha1::Digest as _;
use std::collections::BTreeMap;

const HOUR: u64 = 3600;
const MINUTE: u64 = 60;
const NOW: u64 = 1_800_000_000;

fn pending(since: Option<u64>, sent_at: Option<u64>) -> Option<PendingPreKeyUpload> {
    Some(PendingPreKeyUpload { since, sent_at })
}

#[test]
fn the_pause_after_an_unconfirmed_upload_is_upstreams() {
    let cases: &[(&str, Option<PendingPreKeyUpload>, u64)] = &[
        ("no upload", None, 0),
        ("an upload that was not sent yet", pending(None, None), 0),
        (
            "the first upload",
            pending(Some(NOW), Some(NOW)),
            10 * MINUTE,
        ),
        (
            "four minutes ago",
            pending(Some(NOW - 4 * MINUTE), Some(NOW - 4 * MINUTE)),
            6 * MINUTE,
        ),
        (
            "ten minutes ago",
            pending(Some(NOW - 10 * MINUTE), Some(NOW - 10 * MINUTE)),
            0,
        ),
        (
            "for an hour",
            pending(Some(NOW - HOUR), Some(NOW)),
            30 * MINUTE,
        ),
        (
            "for three days",
            pending(Some(NOW - 72 * HOUR), Some(NOW)),
            2 * HOUR,
        ),
        (
            "without the first time",
            pending(None, Some(NOW)),
            10 * MINUTE,
        ),
        (
            "a first time in the future",
            pending(Some(NOW + 72 * HOUR), Some(NOW)),
            10 * MINUTE,
        ),
        (
            "just ahead of the clock",
            pending(Some(NOW), Some(NOW + 1)),
            0,
        ),
        (
            "far in the future",
            pending(Some(NOW), Some(NOW + 72 * HOUR)),
            0,
        ),
    ];
    for (name, pending, expected) in cases {
        assert_eq!(upload_wait(pending.as_ref(), NOW), *expected, "{name}");
    }
}

#[test]
fn unconfirmed_uploads_allow_19_batches_on_the_first_day_then_12() {
    let mut sent = Vec::new();
    let mut state: Option<PendingPreKeyUpload> = None;
    let mut now = NOW;
    while now < NOW + 72 * HOUR {
        if upload_wait(state.as_ref(), now) == 0 {
            sent.push(now);
            state = pending(Some(state.and_then(|p| p.since).unwrap_or(now)), Some(now));
        }
        now += 10;
    }
    let days: Vec<_> = (0..3)
        .map(|day| {
            sent.iter()
                .filter(|at| (**at - NOW) / (24 * HOUR) == day)
                .count()
        })
        .collect();
    assert_eq!(days, [19, 12, 12]);
}

#[test]
fn pending_uploads_read_every_upstream_shape() {
    let base = serde_json::to_value(Credentials::generate().unwrap()).unwrap();
    let read = |value: serde_json::Value| {
        let mut json = base.clone();
        json["pendingPreKeyUpload"] = value;
        serde_json::from_value::<Credentials>(json)
            .unwrap()
            .pending_pre_key_upload
    };
    assert_eq!(read(serde_json::json!(false)), None);
    assert_eq!(read(serde_json::json!({})), pending(None, None));
    assert_eq!(
        read(serde_json::json!({"since": 5, "sentAt": 7})),
        pending(Some(5), Some(7))
    );
    assert_eq!(read(serde_json::Value::Null), None);
    // A missing field, as older credentials have, reads as no upload.
    assert!(base.get("pendingPreKeyUpload").is_none());
    let creds: Credentials = serde_json::from_value(base.clone()).unwrap();
    assert_eq!(creds.pending_pre_key_upload, None);
    // Our own writes keep upstream's names, and the field isn't left in `extra`.
    let mut creds = creds;
    creds.pending_pre_key_upload = pending(Some(5), Some(7));
    creds.last_pre_key_repair_timestamp = Some(9);
    let json = serde_json::to_value(&creds).unwrap();
    assert_eq!(
        json["pendingPreKeyUpload"],
        serde_json::json!({"since": 5, "sentAt": 7})
    );
    assert_eq!(json["lastPreKeyRepairTimestamp"], 9);
    let back: Credentials = serde_json::from_value(json).unwrap();
    assert_eq!(back.pending_pre_key_upload, pending(Some(5), Some(7)));
    assert!(!back.extra.contains_key("pendingPreKeyUpload"));
    // Upstream's lastPreKeyMatch is kept as it is.
    let mut json = base.clone();
    let matched = serde_json::json!({"timestamp": 1, "newestPreKeyId": 2, "signedPreKeyId": 3});
    json["lastPreKeyMatch"] = matched.clone();
    let creds: Credentials = serde_json::from_value(json).unwrap();
    assert_eq!(creds.last_pre_key_match, Some(matched.clone()));
    assert_eq!(
        serde_json::to_value(&creds).unwrap()["lastPreKeyMatch"],
        matched
    );
}

#[test]
fn a_repair_starts_at_a_random_higher_id_unless_a_whole_batch_waits() {
    let mut asked = None;
    let id = reserve_repair_id(100, 90, 812, |min, max| {
        asked = Some((min, max));
        min + 7
    });
    assert_eq!(asked, Some((100, 1 << 23)));
    assert_eq!(id, Some(107));
    assert_eq!(
        reserve_repair_id(1000, 100, 812, |_, _| unreachable!()),
        None
    );
    assert_eq!(
        reserve_repair_id(1 << 23, 1 << 23, 812, |_, _| unreachable!()),
        Some(1 << 23)
    );
    let random = baileys_rs::prekeys::random_id(10, 20);
    assert!((10..20).contains(&random));
}

#[test]
fn the_repair_cooldown_lasts_six_hours_and_ignores_a_future_time() {
    let mut creds = Credentials::generate().unwrap();
    assert!(!in_repair_cooldown(&creds, NOW));
    creds.last_pre_key_repair_timestamp = Some(NOW - 6 * HOUR + 1);
    assert!(in_repair_cooldown(&creds, NOW));
    creds.last_pre_key_repair_timestamp = Some(NOW - 6 * HOUR);
    assert!(!in_repair_cooldown(&creds, NOW));
    creds.last_pre_key_repair_timestamp = Some(NOW + 10);
    assert!(!in_repair_cooldown(&creds, NOW));
}

fn bytes(tag: &str, content: Vec<u8>) -> BinaryNode {
    BinaryNode::new(tag).with_content(NodeContent::Bytes(content))
}

fn children(tag: &str, nodes: Vec<BinaryNode>) -> BinaryNode {
    BinaryNode::new(tag).with_content(NodeContent::Children(nodes))
}

struct Setup {
    creds: Credentials,
    keys: BTreeMap<u32, KeyPair>,
}

impl Setup {
    fn new() -> Self {
        Self {
            creds: Credentials::generate().unwrap(),
            keys: (1..=3)
                .map(|id| (id, KeyPair::generate().unwrap()))
                .collect(),
        }
    }
    fn hash(&self, ids: &[u32]) -> Vec<u8> {
        let mut hash = sha1::Sha1::new();
        hash.update(self.creds.signed_identity_key.public);
        hash.update(self.creds.signed_pre_key.key_pair.public);
        hash.update(&self.creds.signed_pre_key.signature);
        for id in ids {
            hash.update(self.keys[id].public);
        }
        hash.finalize().to_vec()
    }
    /// What the server says when it holds exactly these keys.
    fn reply(&self, ids: &[u32], hash: Vec<u8>) -> BinaryNode {
        let signed = &self.creds.signed_pre_key;
        children(
            "iq",
            vec![children(
                "digest",
                vec![
                    bytes(
                        "registration",
                        u32::from(self.creds.registration_id).to_be_bytes().to_vec(),
                    ),
                    bytes("type", vec![5]),
                    bytes("identity", self.creds.signed_identity_key.public.to_vec()),
                    children(
                        "skey",
                        vec![
                            bytes("id", signed.key_id.to_be_bytes()[1..].to_vec()),
                            bytes("value", signed.key_pair.public.to_vec()),
                            bytes("signature", signed.signature.clone()),
                        ],
                    ),
                    children(
                        "list",
                        ids.iter()
                            .map(|id| bytes("id", id.to_be_bytes()[1..].to_vec()))
                            .collect(),
                    ),
                    bytes("hash", hash),
                ],
            )],
        )
    }
    fn stored(&self) -> BTreeMap<u32, [u8; 32]> {
        self.keys.iter().map(|(id, k)| (*id, k.public)).collect()
    }
    fn result(&self, reply: &BinaryNode) -> DigestResult {
        compare(&parse_digest(reply).unwrap(), &self.creds, &self.stored())
    }
}

/// A fixed vector: the hash a server would send for fixed keys. It pins the
/// byte layout (identity, signed key, signature, then each key) rather than
/// only agreeing with our own hashing.
#[test]
fn the_digest_hash_matches_a_fixed_vector() {
    let mut setup = Setup::new();
    setup.creds.signed_identity_key.public = [1; 32];
    setup.creds.signed_pre_key.key_pair.public = [2; 32];
    setup.creds.signed_pre_key.signature = vec![3; 64];
    for (id, key) in setup.keys.iter_mut() {
        key.public = [*id as u8 + 3; 32];
    }
    // sha1(01*32 || 02*32 || 03*64 || 04*32 || 05*32 || 06*32), from Python's hashlib
    let expected = unhex("88ac062b2a20ef9291c02e977cd782945f1d6ee9");
    let reply = setup.reply(&[1, 2, 3], expected);
    assert_eq!(setup.result(&reply), DigestResult::Ok);
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

#[test]
fn a_hash_over_the_list_order_or_the_id_order_matches() {
    let setup = Setup::new();
    for (ids, hash_ids) in [([3, 1, 2], [3, 1, 2]), ([3, 1, 2], [1, 2, 3])] {
        let reply = setup.reply(&ids, setup.hash(&hash_ids));
        assert_eq!(setup.result(&reply), DigestResult::Ok);
    }
    let reply = setup.reply(&[3, 1, 2], setup.hash(&[2, 1, 3]));
    assert_eq!(setup.result(&reply), DigestResult::Hash);
}

#[test]
fn each_difference_is_named_as_upstream_does() {
    let setup = Setup::new();
    let good = setup.reply(&[1, 2, 3], setup.hash(&[1, 2, 3]));
    assert_eq!(setup.result(&good), DigestResult::Ok);
    assert_eq!(
        setup.result(&setup.reply(&[1, 2, 3], vec![0; 20])),
        DigestResult::Hash
    );
    assert_eq!(
        setup.result(&setup.reply(&[1, 2, 3], vec![0; 32])),
        DigestResult::Unsupported
    );
    assert_eq!(
        setup.result(&setup.reply(&[1, 2, 4], setup.hash(&[1, 2, 3]))),
        DigestResult::PreKey
    );
    let mut other = Setup::new();
    other.keys = setup.keys.clone();
    let mut creds = setup.creds.clone();
    creds.registration_id = creds.registration_id % 16000 + 1;
    let digest = parse_digest(&good).unwrap();
    assert_eq!(
        compare(&digest, &creds, &setup.stored()),
        DigestResult::Registration
    );
    let mut creds = setup.creds.clone();
    creds.signed_identity_key.public = [9; 32];
    assert_eq!(
        compare(&digest, &creds, &setup.stored()),
        DigestResult::Identity
    );
    let mut creds = setup.creds.clone();
    creds.signed_pre_key.key_id += 1;
    assert_eq!(
        compare(&digest, &creds, &setup.stored()),
        DigestResult::SignedPreKey
    );
    // The same ID with another key is only seen by the hash.
    let mut creds = setup.creds.clone();
    creds.signed_pre_key.key_pair.public = [8; 32];
    assert_eq!(
        compare(&digest, &creds, &setup.stored()),
        DigestResult::Hash
    );
    // An empty list has no content and compares the bundle alone.
    let empty = setup.reply(&[], setup.hash(&[]));
    let mut digest = parse_digest(&empty).unwrap();
    assert!(digest.pre_key_ids.is_empty());
    assert_eq!(
        compare(&digest, &setup.creds, &BTreeMap::new()),
        DigestResult::Ok
    );
    digest.hash = vec![1; 20];
    assert_eq!(
        compare(&digest, &setup.creds, &BTreeMap::new()),
        DigestResult::Hash
    );
}

#[test]
fn an_incomplete_digest_is_an_error_not_a_mismatch() {
    let setup = Setup::new();
    let good = setup.reply(&[1, 2, 3], setup.hash(&[1, 2, 3]));
    assert_eq!(
        parse_digest(&BinaryNode::new("iq")),
        Err(DigestError::Missing)
    );
    let edit = |tag: &str, content: Option<NodeContent>| {
        let mut reply = good.clone();
        let Some(NodeContent::Children(list)) = &mut reply.content else {
            panic!()
        };
        let Some(NodeContent::Children(digest)) = &mut list[0].content else {
            panic!()
        };
        for child in digest.iter_mut() {
            if child.tag == tag {
                child.content = content.clone();
            }
        }
        parse_digest(&reply)
    };
    assert_eq!(
        edit("list", Some(NodeContent::Text("x".into()))),
        Err(DigestError::Malformed("list"))
    );
    assert_eq!(
        edit("registration", Some(NodeContent::Bytes(vec![1, 2, 3]))),
        Err(DigestError::Malformed("registration"))
    );
    assert_eq!(
        edit("hash", Some(NodeContent::Bytes(vec![1; 21]))),
        Err(DigestError::Malformed("hash"))
    );
    assert_eq!(
        edit("identity", None),
        Err(DigestError::Malformed("identity"))
    );
    let mut reply = good.clone();
    let Some(NodeContent::Children(list)) = &mut reply.content else {
        panic!()
    };
    let Some(NodeContent::Children(digest)) = &mut list[0].content else {
        panic!()
    };
    digest.retain(|c| c.tag != "list");
    assert_eq!(parse_digest(&reply), Err(DigestError::Malformed("list")));
    let parsed: Digest = parse_digest(&good).unwrap();
    assert_eq!(parsed.pre_key_ids, [1, 2, 3]);
}
