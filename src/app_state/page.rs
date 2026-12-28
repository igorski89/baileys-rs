//! One page of a collection: an optional snapshot, then patches. Follows upstream
//! 7.2.2's `applyAppStatePage` and the core it calls.
use super::{
    BlobDownloader, ChatMutation, CollectionResponse, Error, KeyProvider, MutationKeys,
    MutationMap, codec::equal, new_lthash_state, patch_mac, snapshot_mac, subtract_then_add,
    value_mac,
};
use crate::{
    auth::{LtHashState, ValueMac},
    crypto, proto,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message as _;
use std::collections::{HashMap, HashSet};
use zeroize::Zeroizing;

const SET: i32 = proto::syncd_mutation::SyncdOperation::Set as i32;
const REMOVE: i32 = proto::syncd_mutation::SyncdOperation::Remove as i32;
const MAC_SIZE: usize = 32;
const IV_SIZE: usize = 16;

/// Which MACs to check. Both are off by default, as upstream.
#[derive(Debug, Clone, Copy, Default)]
pub struct Verification {
    pub snapshot: bool,
    pub patch: bool,
}
pub struct Page {
    pub state: LtHashState,
    /// The actions of every step that ended above the minimum version, keyed by
    /// their index; the last one for an index counts.
    pub mutations: MutationMap,
    /// `regular` only: every business agent and chat assignment action of the
    /// page, in order and not collapsed by index, those at or below the
    /// minimum version too (upstream's `assignments`). They are not in
    /// `mutations`.
    pub assignments: Vec<ChatMutation>,
    /// How many of `assignments` come first and are at or below the minimum
    /// version (upstream's `historicalAssignments`).
    pub historical_assignments: usize,
}
/// Upstream's test for the two `regular` indexes that hold chat assignments.
pub fn is_assignment_index(index: &serde_json::Value) -> bool {
    matches!(
        index.get(0).and_then(serde_json::Value::as_str),
        Some("deviceAgent" | "agentChatAssignment")
    )
}
/// The expanded keys of a page, or `None` for one this device does not have.
/// It matters only once something needs it.
struct Keys<'a>(HashMap<&'a [u8], &'a MutationKeys>);
impl Keys<'_> {
    fn get(&self, id: &[u8]) -> Result<&MutationKeys, Error> {
        self.0
            .get(id)
            .copied()
            .ok_or_else(|| Error::MissingKey(STANDARD.encode(id)))
    }
}
/// Every stored version of each key id, the one received last first (upstream
/// 7.3.0, 0d46ab01). An id without one is absent.
struct Candidates(HashMap<Vec<u8>, Vec<MutationKeys>>);
impl Candidates {
    /// The processor takes one key per id. When an id has more than one stored
    /// version, the batch gets the one whose value MAC matches the first of its
    /// records that has a MAC; otherwise the newest.
    fn keys_for<'a>(
        &'a self,
        records: impl IntoIterator<Item = (i32, Option<&'a proto::SyncdRecord>)>,
    ) -> Keys<'a> {
        let mut keys: HashMap<&[u8], &MutationKeys> = self
            .0
            .iter()
            .map(|(id, versions)| (id.as_slice(), &versions[0]))
            .collect();
        let mut resolved = HashSet::new();
        for (operation, record) in records {
            let Some(record) = record else { continue };
            let (Some(id), Some(blob)) = (id_of(record.key_id.as_ref()), value_of(record)) else {
                continue;
            };
            if id.is_empty() || blob.len() <= MAC_SIZE || resolved.contains(id) {
                continue;
            }
            let Some((id, versions)) = self.0.get_key_value(id) else {
                continue;
            };
            if versions.len() < 2 {
                continue;
            }
            let (content, mac) = blob.split_at(blob.len() - MAC_SIZE);
            if let Some(found) = versions.iter().find(|key| {
                equal(
                    &value_mac(operation, content, id, key.value_mac_key.as_ref()),
                    mac,
                )
            }) {
                keys.insert(id.as_slice(), found);
                resolved.insert(id.as_slice());
            }
        }
        Keys(keys)
    }
}
fn id_of(key: Option<&proto::KeyId>) -> Option<&[u8]> {
    key.and_then(|k| k.id.as_deref())
}
fn index_of(record: &proto::SyncdRecord) -> Option<&[u8]> {
    record
        .index
        .as_ref()
        .and_then(|index| index.blob.as_deref())
}
fn value_of(record: &proto::SyncdRecord) -> Option<&[u8]> {
    record
        .value
        .as_ref()
        .and_then(|value| value.blob.as_deref())
}
/// The part of a value that enters the hash. A value too short for a MAC is
/// folded as JavaScript's `slice` would cut it, since the sender did the same.
fn mac_tail(value: &[u8]) -> &[u8] {
    let start = if value.len() >= MAC_SIZE {
        value.len() - MAC_SIZE
    } else {
        (2 * value.len()).saturating_sub(MAC_SIZE)
    };
    &value[start..]
}
struct Decoded<'a> {
    index_mac: &'a [u8],
    value_mac: &'a [u8],
    mutation: Option<ChatMutation>,
}
fn decode_record<'a>(
    operation: i32,
    record: &'a proto::SyncdRecord,
    keys: &Keys,
    validate: bool,
) -> Result<Decoded<'a>, Error> {
    let id = id_of(record.key_id.as_ref()).ok_or(Error::Input("record key id"))?;
    let key = keys.get(id)?;
    let value = value_of(record).ok_or(Error::Input("record value"))?;
    if value.len() < IV_SIZE + MAC_SIZE {
        return Err(Error::Input("record value length"));
    }
    let (encrypted, mac) = value.split_at(value.len() - MAC_SIZE);
    if validate
        && !equal(
            &value_mac(operation, encrypted, id, key.value_mac_key.as_ref()),
            mac,
        )
    {
        return Err(Error::Mac("content"));
    }
    let index_mac = index_of(record).ok_or(Error::Input("record index"))?;
    let action = crypto::aes_decrypt(encrypted, key.value_encryption_key.as_ref())
        .ok()
        .map(Zeroizing::new)
        .and_then(|plain| proto::SyncActionData::decode(plain.as_slice()).ok());
    // A record that cannot be read is skipped but counted in the hash, as
    // upstream's 7.2.0 notes say (#3018). Its 7.2.2 core fails the page instead,
    // and then the collection can never sync again.
    let Some(action) = action else {
        return Ok(Decoded {
            index_mac,
            value_mac: mac,
            mutation: None,
        });
    };
    let index = action.index.as_deref().unwrap_or_default();
    if validate
        && !equal(
            &crypto::hmac_sha256(index, key.index_key.as_ref()),
            index_mac,
        )
    {
        return Err(Error::Mac("index"));
    }
    // An index that is not a list of strings names no action.
    let parts: Vec<String> = serde_json::from_slice(index).unwrap_or_default();
    Ok(Decoded {
        index_mac,
        value_mac: mac,
        mutation: Some(ChatMutation {
            sync_action: proto::SyncActionData {
                index: Some(serde_json::to_vec(&parts)?),
                value: action.value,
                ..Default::default()
            },
            index: parts.into(),
            operation,
        }),
    })
}
fn remember(state: &mut LtHashState, index: &[u8], mac: &[u8]) {
    state.index_value_map.insert(
        STANDARD.encode(index),
        ValueMac {
            value_mac: mac.to_vec(),
        },
    );
}
fn apply_snapshot(
    name: &str,
    snapshot: &proto::SyncdSnapshot,
    keys: &Keys,
    validate: bool,
) -> Result<(LtHashState, Vec<ChatMutation>), Error> {
    if snapshot.records.iter().any(|r| value_of(r).is_none()) {
        return Err(Error::Input("record value"));
    }
    // The last record of an index counts, where it stands in the list.
    let mut seen = HashSet::new();
    let mut records: Vec<_> = snapshot
        .records
        .iter()
        .rev()
        .filter(|record| seen.insert(index_of(record).unwrap_or_default()))
        .collect();
    records.reverse();
    let added: Vec<_> = records
        .iter()
        .filter_map(|record| value_of(record).map(|value| mac_tail(value).to_vec()))
        .collect();
    let mut state = new_lthash_state();
    state.version = snapshot
        .version
        .as_ref()
        .and_then(|v| v.version)
        .unwrap_or(0);
    state.hash = subtract_then_add(&state.hash, &[], &added)?.to_vec();
    if validate {
        let (Some(mac), Some(id)) = (snapshot.mac.as_deref(), id_of(snapshot.key_id.as_ref()))
        else {
            return Err(Error::Input("snapshot MAC"));
        };
        let key = keys.get(id)?;
        let expected = snapshot_mac(
            &state.hash,
            state.version,
            name,
            key.snapshot_mac_key.as_ref(),
        )?;
        if !equal(&expected, mac) {
            return Err(Error::Mac("snapshot"));
        }
    }
    let mut mutations = vec![];
    for record in records {
        let decoded = decode_record(SET, record, keys, validate)?;
        remember(&mut state, decoded.index_mac, decoded.value_mac);
        mutations.extend(decoded.mutation);
    }
    Ok((state, mutations))
}
/// The values a patch takes out of the hash and puts into it.
fn patch_operands(
    mutations: &[(i32, Option<&proto::SyncdRecord>)],
    state: &LtHashState,
) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let index =
        |record: &Option<&proto::SyncdRecord>| record.and_then(index_of).map(<[u8]>::to_vec);
    // When an index is set and removed in one patch, the removal takes out its
    // previous value. That needs every mutation to name its index.
    let removed: HashSet<_> = if mutations.iter().all(|(_, record)| index(record).is_some()) {
        mutations
            .iter()
            .filter(|(operation, _)| *operation == REMOVE)
            .filter_map(|(_, record)| index(record))
            .collect()
    } else {
        HashSet::new()
    };
    let mut set_here = HashMap::new();
    let (mut subtract, mut add) = (vec![], vec![]);
    for (operation, record) in mutations {
        let value = record
            .and_then(value_of)
            .map(|value| mac_tail(value).to_vec());
        let is_set = *operation == SET;
        if is_set {
            add.extend(value.clone());
        }
        let Some(index) = index(record) else { continue };
        if is_set && removed.contains(&index) {
            continue;
        }
        let stored = || {
            state
                .index_value_map
                .get(&STANDARD.encode(&index))
                .map(|previous| previous.value_mac.clone())
        };
        // A removal takes out what was stored, never what this patch set.
        let previous = match set_here.get(&index) {
            Some(value) if is_set => Some(Vec::clone(value)),
            _ => stored(),
        };
        subtract.extend(previous);
        if let Some(value) = value.filter(|_| is_set) {
            set_here.insert(index, value);
        }
    }
    (subtract, add)
}
fn apply_patch(
    name: &str,
    patch: &proto::SyncdPatch,
    initial: &LtHashState,
    keys: &Keys,
    validate: bool,
) -> Result<(LtHashState, Vec<ChatMutation>), Error> {
    let version = patch.version.as_ref().and_then(|v| v.version).unwrap_or(0);
    let expected = initial.version.saturating_add(1);
    let blank = initial.version == 0 && initial.hash.iter().all(|byte| *byte == 0);
    if !blank && version != expected {
        return Err(Error::PatchVersion {
            expected,
            got: version,
        });
    }
    let mutations: Vec<_> = patch
        .mutations
        .iter()
        .map(|mutation| match mutation.operation.unwrap_or(SET) {
            operation @ (SET | REMOVE) => Ok((operation, mutation.record.as_ref())),
            _ => Err(Error::Input("patch operation")),
        })
        .collect::<Result<_, _>>()?;
    let macs = if validate {
        let id = id_of(patch.key_id.as_ref())
            .filter(|id| !id.is_empty())
            .ok_or(Error::Input("patch key id"))?;
        let own = patch.patch_mac.as_deref().ok_or(Error::Mac("patch"))?;
        let snapshot = patch
            .snapshot_mac
            .as_deref()
            .ok_or(Error::Mac("snapshot"))?;
        Some((id, own, snapshot))
    } else {
        None
    };
    let (subtract, add) = patch_operands(&mutations, initial);
    let mut state = LtHashState {
        version,
        hash: subtract_then_add(&initial.hash, &subtract, &add)?.to_vec(),
        index_value_map: initial.index_value_map.clone(),
        chat_assignments: None,
    };
    let mut diverged = false;
    if let Some((id, own, snapshot)) = macs {
        let key = keys.get(id)?;
        let values: Vec<_> = mutations
            .iter()
            .filter_map(|(_, record)| record.and_then(value_of))
            .map(|value| mac_tail(value).to_vec())
            .collect();
        let expected = patch_mac(snapshot, &values, version, name, key.patch_mac_key.as_ref())?;
        if !equal(&expected, own) {
            return Err(Error::Mac("patch"));
        }
        let expected = snapshot_mac(&state.hash, version, name, key.snapshot_mac_key.as_ref())?;
        // Our hash is not the sender's. Reported once the records are read, as
        // upstream, which names a damaged record first.
        diverged = !equal(&expected, snapshot);
        let mut seen = HashSet::new();
        for (operation, record) in &mutations {
            if let Some(index) = record.and_then(index_of)
                && !seen.insert((*operation, index))
            {
                return Err(Error::Input("patch: an index is repeated"));
            }
        }
    }
    let mut actions = vec![];
    let mut added = vec![];
    for (operation, record) in mutations {
        let Some(record) = record else { continue };
        let decoded = decode_record(operation, record, keys, validate)?;
        if operation == REMOVE {
            state
                .index_value_map
                .remove(&STANDARD.encode(decoded.index_mac));
        } else {
            added.push((decoded.index_mac, decoded.value_mac));
        }
        actions.extend(decoded.mutation);
    }
    if diverged {
        return Err(Error::Mac("snapshot"));
    }
    for (index, mac) in added {
        remember(&mut state, index, mac);
    }
    Ok((state, actions))
}
/// Apply one page to a collection's state. The caller saves the result; nothing
/// is kept of a page that fails.
pub async fn apply_page(
    name: &str,
    mut page: CollectionResponse,
    initial: &LtHashState,
    provider: &KeyProvider,
    downloader: &BlobDownloader,
    verify: Verification,
    minimum_version: u64,
) -> Result<Page, Error> {
    for patch in &mut page.patches {
        if let Some(reference) = patch.external_mutations.take() {
            let external = downloader.download_patch(reference).await?;
            patch.mutations.extend(external.mutations);
        }
    }
    let mut wanted = HashSet::new();
    let mut want = |key: Option<&proto::KeyId>| {
        wanted.extend(id_of(key).filter(|id| !id.is_empty()).map(<[u8]>::to_vec));
    };
    if let Some(snapshot) = &page.snapshot {
        if verify.snapshot {
            want(snapshot.key_id.as_ref());
        }
        for record in &snapshot.records {
            want(record.key_id.as_ref());
        }
    }
    for patch in &page.patches {
        if verify.patch {
            want(patch.key_id.as_ref());
        }
        for record in patch.mutations.iter().filter_map(|m| m.record.as_ref()) {
            want(record.key_id.as_ref());
        }
    }
    let mut candidates = Candidates(HashMap::new());
    for id in wanted {
        let mut secrets: Vec<Zeroizing<Vec<u8>>> = vec![];
        for version in super::sync_key_version_ids(&STANDARD.encode(&id)) {
            let secret = provider
                .get(version)
                .await?
                .and_then(|key| key.key_data)
                .filter(|secret| !secret.is_empty())
                .map(Zeroizing::new);
            if let Some(secret) = secret.filter(|s| !secrets.contains(s)) {
                secrets.push(secret);
            }
        }
        if !secrets.is_empty() {
            let versions = secrets
                .iter()
                .map(|secret| MutationKeys::derive(secret))
                .collect::<Result<_, _>>()?;
            candidates.0.insert(id, versions);
        }
    }
    let mut state = initial.clone();
    let mut mutations = MutationMap::new();
    let mut assignments = vec![];
    let mut historical_assignments = 0;
    let mut advance = |(next, actions): (LtHashState, Vec<ChatMutation>)| {
        let fresh = next.version > minimum_version;
        for action in actions {
            if name == "regular" && is_assignment_index(&action.index) {
                // Not collapsed, so a repeated SET or an ignored REMOVE stays.
                assignments.push(action);
                if !fresh {
                    historical_assignments += 1;
                }
            } else if fresh {
                mutations.insert(action.index.to_string(), action);
            }
        }
        next
    };
    if let Some(snapshot) = &page.snapshot {
        let keys = candidates.keys_for(snapshot.records.iter().map(|record| (SET, Some(record))));
        state = advance(apply_snapshot(name, snapshot, &keys, verify.snapshot)?);
    }
    for patch in &page.patches {
        let keys = candidates.keys_for(
            patch
                .mutations
                .iter()
                .map(|m| (m.operation.unwrap_or(SET), m.record.as_ref())),
        );
        state = advance(apply_patch(name, patch, &state, &keys, verify.patch)?);
    }
    Ok(Page {
        state,
        mutations,
        assignments,
        historical_assignments,
    })
}
