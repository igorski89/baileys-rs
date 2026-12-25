//! App-state sync keys shared again under the same id (upstream 7.3.0,
//! 0d46ab01 and a9b686a8). An id is only the sharing device and an epoch, and
//! WhatsApp can share two different keys under one id; records encrypted with
//! either can stay live. The key received last stays under the plain id; the
//! ones it replaced are kept under `<id>.1` (replaced most recently) to `<id>.3`.
use super::Error;
use crate::{
    auth::{AuthTransaction, KeyCategory, KeyMutation, KeyValue},
    proto::message::AppStateSyncKeyData,
};

/// How many versions of one key id are kept, the plain id included.
pub const SYNC_KEY_VERSIONS: usize = 4;

/// The plain id, then `<id>.1` to `<id>.3`.
pub fn sync_key_version_ids(id: &str) -> Vec<String> {
    std::iter::once(id.to_owned())
        .chain((1..SYNC_KEY_VERSIONS).map(|i| format!("{id}.{i}")))
        .collect()
}

fn same(a: Option<&[u8]>, b: Option<&[u8]>) -> bool {
    matches!((a, b), (Some(a), Some(b)) if !a.is_empty() && a == b)
}

fn secret(key: Option<&AppStateSyncKeyData>) -> Option<&[u8]> {
    key.and_then(|k| k.key_data.as_deref())
        .filter(|s| !s.is_empty())
}

/// Store a shared key without losing a different one stored earlier under its
/// id; when all slots are used the oldest is dropped. Returns whether the key
/// it replaced was kept. A share without key data deletes the plain id, unless
/// it holds a key: upstream then fails reading the missing data, and so the
/// whole share, which is rolled back.
pub fn store_sync_key(
    tx: &mut AuthTransaction<'_>,
    id: &str,
    data: Option<AppStateSyncKeyData>,
) -> Result<bool, Error> {
    let ids = sync_key_version_ids(id);
    let stored: Vec<Option<AppStateSyncKeyData>> = {
        let found = tx.get(KeyCategory::AppStateSyncKey, &ids)?;
        ids.iter()
            .map(|id| match found.get(id) {
                Some(KeyValue::AppStateSyncKey(key)) => Some(key.clone()),
                _ => None,
            })
            .collect()
    };
    let new = secret(data.as_ref()).map(<[u8]>::to_vec);
    let current = stored[0].as_ref();
    if secret(current).is_some() && data.is_none() {
        return Err(Error::Input("app-state sync key data"));
    }
    let keep = secret(current).is_some() && !same(secret(current), new.as_deref());
    let mut writes = vec![match data {
        Some(data) => KeyMutation::put(id, KeyValue::AppStateSyncKey(data)),
        None => KeyMutation::delete(KeyCategory::AppStateSyncKey, id),
    }];
    if keep {
        let mut earlier = vec![current.cloned().expect("checked above")];
        for key in stored[1..].iter().flatten() {
            let bytes = secret(Some(key));
            if bytes.is_some()
                && !same(bytes, new.as_deref())
                && !earlier.iter().any(|k| same(secret(Some(k)), bytes))
            {
                earlier.push(key.clone());
            }
        }
        for (i, version) in ids[1..].iter().enumerate() {
            match earlier.get(i) {
                Some(key) => writes.push(KeyMutation::put(
                    version.clone(),
                    KeyValue::AppStateSyncKey(key.clone()),
                )),
                None if stored[i + 1].is_some() => writes.push(KeyMutation::delete(
                    KeyCategory::AppStateSyncKey,
                    version.clone(),
                )),
                None => {}
            }
        }
    }
    tx.set(&writes)?;
    Ok(keep)
}
