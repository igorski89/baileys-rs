//! Upstream master's pre-key upload pause and key-bundle digest check
//! (#3397, #3450, `Utils/prekey-digest.ts`).
use crate::auth::Credentials;
use crate::binary::{BinaryNode, NodeContent};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// How long to wait before uploading keys for another mismatch, so a login
/// loop cannot flood the server.
pub const REPAIR_COOLDOWN_SECONDS: u64 = 6 * 60 * 60;
const LEGACY_HASH_BYTES: usize = 20;
/// This hash also covers post-quantum keys, which we don't have.
const POST_QUANTUM_HASH_BYTES: usize = 32;
/// Half of the 24-bit IDs, so there are always enough left after a jump.
pub const MAX_REPAIR_PREKEY_ID: u32 = 1 << 23;
/// The pause after an upload without a confirmation: about the longest one
/// of WAWebUploadPreKeysJob.
pub const MIN_PREKEY_UPLOAD_PAUSE_SECONDS: u64 = 10 * 60;
/// Each such upload leaves a batch in the store, so the pause grows while
/// none is confirmed.
const MAX_PREKEY_UPLOAD_PAUSE_SECONDS: u64 = 2 * 60 * 60;

/// Upstream's `pendingPreKeyUpload` while set: an upload of one-time keys
/// that the server hasn't confirmed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingPreKeyUpload {
    /// When the first batch without a confirmation was sent, in Unix seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<u64>,
    /// When the last one was sent; not set if none was sent yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent_at: Option<u64>,
}

/// Reads upstream's `false | { since?, sentAt? }`; `false` and `null` are
/// `None`. Numbers that aren't whole seconds are dropped, as upstream's
/// arithmetic would make them meaningless.
pub mod pending_serde {
    use super::PendingPreKeyUpload;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(
        value: &Option<PendingPreKeyUpload>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(pending) => pending.serialize(serializer),
            None => false.serialize(serializer),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<PendingPreKeyUpload>, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        Ok(match value {
            serde_json::Value::Object(map) => {
                let seconds = |name: &str| map.get(name).and_then(serde_json::Value::as_u64);
                Some(PendingPreKeyUpload {
                    since: seconds("since"),
                    sent_at: seconds("sentAt"),
                })
            }
            // `true` was never written by upstream; it reads as an upload of
            // unknown time, which waits for nothing.
            serde_json::Value::Bool(true) => Some(PendingPreKeyUpload::default()),
            _ => None,
        })
    }
}

/// Upstream's `getPreKeyUploadWait`: how many seconds the next upload should
/// still wait, because the last one got no confirmation.
pub fn upload_wait(pending: Option<&PendingPreKeyUpload>, now: u64) -> u64 {
    let Some(PendingPreKeyUpload {
        since,
        sent_at: Some(sent_at),
    }) = pending.copied()
    else {
        return 0;
    };
    let since = since.unwrap_or(sent_at);
    if sent_at == 0 || since == 0 {
        return 0;
    }
    let grown = ((sent_at as i128 - since as i128).div_euclid(2))
        .max(MIN_PREKEY_UPLOAD_PAUSE_SECONDS as i128);
    let pause = grown.min(MAX_PREKEY_UPLOAD_PAUSE_SECONDS as i128);
    let wait = sent_at as i128 + pause - now as i128;
    // Longer than the pause if the clock was set back after the upload.
    if wait > 0 && wait <= pause {
        wait as u64
    } else {
        0
    }
}

/// Upstream's `reserveRepairPreKeyIds`: the ID a repair starts at, when it
/// can't send a whole waiting batch again. Another process with the same
/// keys may repair at this moment, so it continues at a random higher ID.
pub fn reserve_repair_id(
    next_pre_key_id: u32,
    first_unuploaded_pre_key_id: u32,
    count: u32,
    random: impl FnOnce(u32, u32) -> u32,
) -> Option<u32> {
    if next_pre_key_id.saturating_sub(first_unuploaded_pre_key_id) >= count {
        return None;
    }
    Some(if next_pre_key_id < MAX_REPAIR_PREKEY_ID {
        random(next_pre_key_id, MAX_REPAIR_PREKEY_ID)
    } else {
        next_pre_key_id
    })
}

/// A uniformly random ID in `min..max`, as Node's `randomInt`.
pub fn random_id(min: u32, max: u32) -> u32 {
    let span = max.saturating_sub(min).max(1);
    let zone = u32::MAX - u32::MAX % span;
    loop {
        let mut bytes = [0; 4];
        if getrandom::fill(&mut bytes).is_err() {
            return min;
        }
        let value = u32::from_be_bytes(bytes);
        if value < zone {
            return min + value % span;
        }
    }
}

/// A digest reply that can't be read; upstream's 502 Boom.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DigestError {
    #[error("encrypt/get digest returned no digest node")]
    Missing,
    #[error("malformed <{0}> in the pre-key digest")]
    Malformed(&'static str),
}

/// What the server holds for this device (WASmaxPreKeysFetchDigestRPC).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Digest {
    pub registration_id: u64,
    pub identity: Vec<u8>,
    pub signed_pre_key_id: u64,
    pub signed_pre_key: Vec<u8>,
    pub signature: Vec<u8>,
    pub pre_key_ids: Vec<u32>,
    pub hash: Vec<u8>,
}

fn read_bytes<'a>(
    node: Option<&'a BinaryNode>,
    tag: &'static str,
    lengths: &[usize],
) -> Result<&'a [u8], DigestError> {
    node.and_then(|n| n.child_buffer(tag))
        .filter(|b| lengths.contains(&b.len()))
        .ok_or(DigestError::Malformed(tag))
}

fn read_uint(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0, |v, b| v * 256 + u64::from(*b))
}

/// Upstream's `parsePreKeyDigest`: an incomplete reply is an error, so a
/// broken reply never causes an upload.
pub fn parse_digest(reply: &BinaryNode) -> Result<Digest, DigestError> {
    let digest = reply.child("digest").ok_or(DigestError::Missing)?;
    let signed = digest.child("skey");
    let list = digest.child("list").ok_or(DigestError::Malformed("list"))?;
    let ids = match &list.content {
        None => Vec::new(),
        Some(NodeContent::Children(children)) => children
            .iter()
            .filter(|c| c.tag == "id")
            .map(|c| match &c.content {
                Some(NodeContent::Bytes(b)) if b.len() == 3 => Ok(read_uint(b) as u32),
                _ => Err(DigestError::Malformed("id")),
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err(DigestError::Malformed("list")),
    };
    Ok(Digest {
        registration_id: read_uint(read_bytes(Some(digest), "registration", &[4])?),
        identity: read_bytes(Some(digest), "identity", &[32])?.to_vec(),
        signed_pre_key_id: read_uint(read_bytes(signed, "id", &[3])?),
        signed_pre_key: read_bytes(signed, "value", &[32])?.to_vec(),
        signature: read_bytes(signed, "signature", &[64])?.to_vec(),
        pre_key_ids: ids,
        hash: read_bytes(
            Some(digest),
            "hash",
            &[LEGACY_HASH_BYTES, POST_QUANTUM_HASH_BYTES],
        )?
        .to_vec(),
    })
}

/// Upstream's `PreKeyDigestResult`, plus `NotFound` for a 404 (the server
/// has no record of this device).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DigestResult {
    Ok,
    Unsupported,
    Registration,
    Identity,
    SignedPreKey,
    PreKey,
    Hash,
    NotFound,
}

impl DigestResult {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Unsupported => "unsupported",
            Self::Registration => "registration",
            Self::Identity => "identity",
            Self::SignedPreKey => "signed-pre-key",
            Self::PreKey => "pre-key",
            Self::Hash => "hash",
            Self::NotFound => "not-found",
        }
    }
    /// Whether this result asks for new keys (`ok` and `unsupported` don't).
    pub fn needs_repair(self) -> bool {
        !matches!(self, Self::Ok | Self::Unsupported)
    }
}

/// What a digest can be told apart by without reading pre-keys.
pub fn compare_bundle(digest: &Digest, credentials: &Credentials) -> Option<DigestResult> {
    if digest.hash.len() != LEGACY_HASH_BYTES {
        return Some(DigestResult::Unsupported);
    }
    if digest.registration_id != u64::from(credentials.registration_id) {
        return Some(DigestResult::Registration);
    }
    if digest.identity != credentials.signed_identity_key.public {
        return Some(DigestResult::Identity);
    }
    if digest.signed_pre_key_id != u64::from(credentials.signed_pre_key.key_id) {
        return Some(DigestResult::SignedPreKey);
    }
    None
}

/// Upstream's full comparison, given the public halves of the listed keys
/// that the store has. WAWebDigestKeyJob hashes the keys by ID,
/// WARequestPreKeyDigestProtocol in the order of the list; either matches.
pub fn compare(
    digest: &Digest,
    credentials: &Credentials,
    stored: &BTreeMap<u32, [u8; 32]>,
) -> DigestResult {
    use sha1::Digest as _;
    if let Some(result) = compare_bundle(digest, credentials) {
        return result;
    }
    if digest.pre_key_ids.iter().any(|id| !stored.contains_key(id)) {
        return DigestResult::PreKey;
    }
    let mut sorted = digest.pre_key_ids.clone();
    sorted.sort_unstable();
    let matches = [sorted, digest.pre_key_ids.clone()].iter().any(|ids| {
        let mut hash = sha1::Sha1::new();
        hash.update(credentials.signed_identity_key.public);
        hash.update(credentials.signed_pre_key.key_pair.public);
        hash.update(&credentials.signed_pre_key.signature);
        for id in ids {
            hash.update(stored[id]);
        }
        hash.finalize().as_slice() == digest.hash.as_slice()
    });
    if matches {
        DigestResult::Ok
    } else {
        DigestResult::Hash
    }
}

/// Whether a repair is held back by the 6-hour cooldown; the time is saved
/// for a restart, and a saved time in the future doesn't count.
pub fn in_repair_cooldown(credentials: &Credentials, now: u64) -> bool {
    let last = credentials.last_pre_key_repair_timestamp.unwrap_or(0);
    now >= last && now - last < REPAIR_COOLDOWN_SECONDS
}

/// The current Unix time in seconds.
pub fn now_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Upstream master #3595 (f837f9aa): devices paired in this process, whose
/// first login uploads the pre-keys without asking the server how many it
/// has (it has none). Upstream keeps a `WeakSet` of `creds.account` objects;
/// here an entry is the store the pairing was saved in and the account. A
/// `Weak` keeps a dropped store's address from being reused, and a restart
/// starts empty, as upstream's set does.
type PairedDevice = (
    std::sync::Weak<std::sync::Mutex<rusqlite::Connection>>,
    Vec<u8>,
);
static NEWLY_PAIRED: std::sync::Mutex<Vec<PairedDevice>> = std::sync::Mutex::new(Vec::new());

fn account_bytes(account: &crate::proto::AdvSignedDeviceIdentity) -> Vec<u8> {
    prost::Message::encode_to_vec(account)
}
/// Mark a device as paired in this process.
pub(crate) fn mark_newly_paired(
    store: &crate::auth::SqliteAuthStore,
    account: &crate::proto::AdvSignedDeviceIdentity,
) {
    let mut paired = NEWLY_PAIRED.lock().unwrap_or_else(|e| e.into_inner());
    paired.retain(|(weak, _)| weak.strong_count() > 0);
    paired.push((store.downgrade(), account_bytes(account)));
}
/// Upstream's `newlyPairedDevices.delete(creds.account)`: whether the device
/// was paired in this process; the mark is used up either way.
pub(crate) fn take_newly_paired(
    store: &crate::auth::SqliteAuthStore,
    account: &crate::proto::AdvSignedDeviceIdentity,
) -> bool {
    let bytes = account_bytes(account);
    let mut paired = NEWLY_PAIRED.lock().unwrap_or_else(|e| e.into_inner());
    paired.retain(|(weak, _)| weak.strong_count() > 0);
    let before = paired.len();
    paired.retain(|(weak, account)| !(store.same_store(weak) && *account == bytes));
    paired.len() != before
}
/// Upstream's `firstUpload`: a device paired in this process, with no keys
/// made or sent yet, uploads at once.
pub(crate) fn is_first_upload(
    store: &crate::auth::SqliteAuthStore,
    credentials: &Credentials,
) -> bool {
    credentials
        .account
        .as_ref()
        .is_some_and(|account| take_newly_paired(store, account))
        && credentials.next_pre_key_id == 1
        && credentials.first_unuploaded_pre_key_id == 1
        && credentials.pending_pre_key_upload.is_none()
}
