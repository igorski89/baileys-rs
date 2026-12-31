//! PN to LID session migration, as upstream 7.3.1's `migrateSession`.
use super::Error;
use crate::{
    auth::{KeyCategory, KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
    jid::Jid,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

/// Settings of the migrated-session cache that upstream 7.0.2 had. Upstream
/// 7.1.0 dropped that cache (158ea16), and so has this port: this has no
/// effect any more.
#[derive(Debug, Clone)]
pub struct Config {
    pub ttl: Duration,
    pub capacity: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(3 * 24 * 60 * 60),
            capacity: 16384,
        }
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Result {
    pub migrated: usize,
    pub skipped: usize,
    pub total: usize,
}

/// The devices of each phone number with a session stored under its plain
/// address (`<user>.<device>`), from the store's session ids: upstream 7.3.1's
/// `devicesFromSessionIds`, for contacts without a `device-list` (6.x stores,
/// or a contact we never asked for devices). Built once per repository, on the
/// first migration that needs it; a failed build is not kept.
pub(super) type LegacyDevices = Arc<Mutex<Option<DeviceIndex>>>;
type DeviceIndex = Arc<HashMap<String, Vec<String>>>;

fn legacy_devices(
    store: &SqliteAuthStore,
    index: &Mutex<Option<DeviceIndex>>,
    user: &str,
) -> std::result::Result<Option<Vec<String>>, Error> {
    let mut index = index.lock().map_err(|_| Error::Invalid)?;
    if index.is_none() {
        let ids = store.transaction(|tx| tx.key_ids(KeyCategory::Session))?;
        let mut built: HashMap<String, Vec<String>> = HashMap::new();
        for id in ids {
            // /^(\d+)\.(\d+)$/: hosted (`_128`), LID and status rows don't match.
            let Some((pn, device)) = id.split_once('.') else {
                continue;
            };
            let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
            if digits(pn) && digits(device) {
                built
                    .entry(pn.to_owned())
                    .or_default()
                    .push(device.to_owned());
            }
        }
        *index = Some(Arc::new(built));
    }
    Ok(index.as_ref().and_then(|index| index.get(user).cloned()))
}

/// JavaScript's `Number(device)` for the device strings of a device list, as
/// far as it gives an integer: surrounding whitespace is ignored, an empty
/// string is 0, `0x`/`0o`/`0b` prefixes are read in their base and decimal
/// notation (`1e2`, `1.0`) as a float. Anything else is not a device.
fn js_number(device: &str) -> Option<f64> {
    let trimmed = device.trim_matches(|c: char| c.is_whitespace() || c == '\u{feff}');
    if trimmed.is_empty() {
        return Some(0.0);
    }
    for (prefix, radix) in [
        ("0x", 16),
        ("0X", 16),
        ("0o", 8),
        ("0O", 8),
        ("0b", 2),
        ("0B", 2),
    ] {
        if let Some(digits) = trimmed.strip_prefix(prefix) {
            return u128::from_str_radix(digits, radix)
                .ok()
                .filter(|_| !digits.starts_with(['+', '-']))
                .map(|n| n as f64);
        }
    }
    // Rust also reads `inf` and `nan`, which JavaScript doesn't; neither is
    // an integer, so both end up skipped either way.
    let unsigned = trimmed.trim_start_matches(['+', '-']);
    if !unsigned.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
        return None;
    }
    trimmed.parse::<f64>().ok()
}

/// Upstream's `hasOpenSession` on a stored row: a libsignal-node record
/// (`_sessions`) with an entry that is usable (a numeric registration id, its
/// own or the record's, and a current ratchet) and open (`closed` is -1).
/// Anything else, unreadable rows included, holds no open session.
pub(crate) fn has_open_session(row: Option<&serde_json::Value>) -> bool {
    let Some(serde_json::Value::Object(record)) = row else {
        return false;
    };
    let Some(sessions) = record.get("_sessions") else {
        return false;
    };
    let entries: Vec<&serde_json::Value> = match sessions {
        serde_json::Value::Object(map) => map.values().collect(),
        serde_json::Value::Array(list) => list.iter().collect(),
        _ => Vec::new(),
    };
    let record_registration = record.get("registrationId");
    entries.into_iter().any(|entry| {
        let serde_json::Value::Object(entry) = entry else {
            return false;
        };
        let registration = match entry.get("registrationId") {
            Some(serde_json::Value::Number(_)) => true,
            _ => matches!(record_registration, Some(serde_json::Value::Number(_))),
        };
        registration
            && entry.get("currentRatchet").is_some_and(truthy)
            && entry
                .get("indexInfo")
                .and_then(|info| info.get("closed"))
                .and_then(serde_json::Value::as_f64)
                == Some(-1.0)
    })
}
fn truthy(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Null => false,
        serde_json::Value::Bool(b) => *b,
        serde_json::Value::Number(n) => n.as_f64().is_some_and(|n| n != 0.0),
        serde_json::Value::String(s) => !s.is_empty(),
        _ => true,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Table {
    Chat,
    Status,
}
struct Route {
    table: Table,
    plain: String,
    hosted: Option<String>,
    target: String,
    device: String,
}

/// Upstream 7.3.1's `migrateSession`. Each device of the phone number (its
/// `device-list`, else the session-id index, else the primary device, plus
/// the device asked for) moves its open chat session and its open status
/// session to the LID address of the same device, in one SQLite transaction:
/// - the target is on `lid`, or `hosted.lid` for device 99, whatever `to` is;
/// - device 99 has two possible sources, the plain `<pn>.99` row of older
///   releases and the hosted `<pn>_128.99` one; an open hosted row wins;
/// - a target that already holds an open session is kept, and its source
///   left where it is;
/// - a closed or unreadable source stays where it is;
/// - rows move verbatim; identity keys are left in place.
///
/// A device counts once in `total` (it has a source row) and in `migrated`
/// (one of its rows moved), whether chat or status.
pub(super) fn migrate(
    store: &SqliteAuthStore,
    index: &LegacyDevices,
    from: &str,
    to: &str,
) -> std::result::Result<Result, Error> {
    let lid_side = |j: &str| j.ends_with("@lid") || j.ends_with("@hosted.lid");
    if from.is_empty() || !lid_side(to) {
        return Ok(Result::default());
    }
    if !(from.ends_with("@s.whatsapp.net") || from.ends_with("@hosted")) {
        return Ok(Result {
            total: 1,
            ..Default::default()
        });
    }
    // Upstream decodes a device it can't read as NaN, which no device matches;
    // a JID this port can't parse has nothing to move either.
    let (Some(pn), Some(lid)) = (Jid::parse(from), Jid::parse(to)) else {
        return Ok(Result {
            total: 1,
            ..Default::default()
        });
    };
    let listed = match store
        .get(KeyCategory::DeviceList, std::slice::from_ref(&pn.user))?
        .remove(&pn.user)
    {
        Some(KeyValue::DeviceList(devices)) => Some(devices),
        Some(_) => return Err(Error::Invalid),
        None => None,
    };
    // Upstream master #3269: up to 7.3.0 each login replaced our own list with
    // only this device. Every account has device 0 (the phone), so a list
    // without it is incomplete and is filled in from the session ids too.
    let listed = match listed {
        Some(devices) if devices.iter().any(|d| d == "0") => devices,
        listed => listed
            .unwrap_or_default()
            .into_iter()
            .chain(legacy_devices(store, index, &pn.user)?.unwrap_or_else(|| vec!["0".into()]))
            .collect(),
    };
    // A Set in upstream: insertion order, each device once.
    let mut devices = Vec::new();
    let mut unique = HashSet::new();
    for device in listed
        .into_iter()
        .chain(std::iter::once(pn.device.unwrap_or(0).to_string()))
        // Upstream master #3647: the LID's own device too, when it names one.
        .chain(lid.device.filter(|d| *d != 0).map(|d| d.to_string()))
    {
        if unique.insert(device.clone()) {
            devices.push(device);
        }
    }
    if lid.user.is_empty() {
        // jidToSignalProtocolAddress refuses an empty user.
        return Err(Error::Address);
    }
    let mut routes = Vec::new();
    for device in devices {
        let Some(id) = js_number(&device)
            .filter(|n| n.fract() == 0.0 && *n >= 0.0 && *n <= f64::from(u32::MAX))
            .map(|n| n as u32)
        else {
            continue;
        };
        let plain = format!("{}.{device}", pn.user);
        let target = format!("{}_{}.{id}", lid.user, if id == 99 { 129 } else { 1 });
        let hosted = (id == 99).then(|| format!("{}_128.{device}", pn.user));
        for table in [Table::Chat, Table::Status] {
            routes.push(Route {
                table,
                plain: plain.clone(),
                hosted: hosted.clone(),
                target: target.clone(),
                device: device.clone(),
            });
        }
    }
    store.transaction_with_error(|tx| {
        let mut chat_ids = Vec::new();
        for route in routes.iter().filter(|r| r.table == Table::Chat) {
            chat_ids.extend([route.plain.clone(), route.target.clone()]);
            chat_ids.extend(route.hosted.clone());
        }
        let mut rows: HashMap<(Table, String), serde_json::Value> = HashMap::new();
        for (id, value) in tx.get(KeyCategory::Session, &chat_ids)? {
            let KeyValue::Session(value) = value else {
                return Err(Error::Invalid);
            };
            rows.insert((Table::Chat, id), value);
        }
        for route in routes.iter().filter(|r| r.table == Table::Status) {
            for id in [
                Some(&route.plain),
                route.hosted.as_ref(),
                Some(&route.target),
            ]
            .into_iter()
            .flatten()
            {
                if let Some(value) = tx.status_session(id)? {
                    rows.insert((Table::Status, id.clone()), value);
                }
            }
        }
        // Upstream collects the writes in one object: a later write to the
        // same row replaces an earlier one, in first-write order.
        let mut updates: BTreeMap<(Table, String), Option<serde_json::Value>> = BTreeMap::new();
        let mut order = Vec::new();
        let mut seen = HashSet::new();
        let mut migrated = HashSet::new();
        for route in &routes {
            let row = |id: &String| rows.get(&(route.table, id.clone()));
            let hosted_row = route.hosted.as_ref().and_then(row);
            if row(&route.plain).is_none() && hosted_row.is_none() {
                continue;
            }
            seen.insert(route.device.clone());
            let target = (route.table, route.target.clone());
            if matches!(updates.get(&target), Some(Some(_))) || has_open_session(row(&route.target))
            {
                continue;
            }
            let source = match &route.hosted {
                Some(hosted) if has_open_session(hosted_row) => hosted,
                _ => &route.plain,
            };
            let Some(session) = row(source) else {
                continue;
            };
            if source == &route.plain && !has_open_session(Some(session)) {
                continue;
            }
            for (key, value) in [
                (target, Some(session.clone())),
                ((route.table, source.clone()), None),
            ] {
                if updates.insert(key.clone(), value).is_none() {
                    order.push(key);
                }
            }
            migrated.insert(route.device.clone());
        }
        let result = Result {
            migrated: migrated.len(),
            skipped: seen.len() - migrated.len(),
            total: seen.len(),
        };
        if !migrated.is_empty() {
            let mut chat = Vec::new();
            for key in &order {
                let value = updates[key].clone();
                match key.0 {
                    Table::Chat => chat.push(match value {
                        Some(value) => KeyMutation::put(key.1.clone(), KeyValue::Session(value)),
                        None => KeyMutation::delete(KeyCategory::Session, key.1.clone()),
                    }),
                    Table::Status => tx.set_status_session(&key.1, value.as_ref())?,
                }
            }
            tx.set(&chat)?;
        }
        Ok::<_, Error>(result)
    })
}

/// Upstream master #3284's `pnsWithSession`: which of these phone numbers may
/// have a session [`migrate`] can move, so learning the pairs of a large group
/// tries only those. Checks the phone's row and the named device's (and the
/// hosted one of device 99), in the chat and status tables. With
/// `confirm_devices` the other listed devices' rows are checked too and a row
/// is needed; without it a stored device list, or a session id of the number,
/// is enough.
pub(super) fn pns_with_session(
    store: &SqliteAuthStore,
    index: &Mutex<Option<DeviceIndex>>,
    pns: &[String],
    confirm_devices: bool,
) -> std::result::Result<Vec<String>, Error> {
    let candidates: Vec<(String, String, u16)> = pns
        .iter()
        .filter_map(|pn| {
            let jid = Jid::parse(pn)?;
            (!jid.user.is_empty()).then(|| (pn.clone(), jid.user.clone(), jid.device.unwrap_or(0)))
        })
        .collect();
    let mut users: Vec<String> = candidates.iter().map(|(_, user, _)| user.clone()).collect();
    users.sort();
    users.dedup();
    let lists: HashMap<String, Vec<String>> = store
        .get(KeyCategory::DeviceList, &users)?
        .into_iter()
        .filter_map(|(user, value)| match value {
            KeyValue::DeviceList(devices) => Some((user, devices)),
            _ => None,
        })
        .collect();
    let mut found = Vec::new();
    for (pn, user, device) in candidates {
        let mut ids = vec![format!("{user}.0")];
        if device != 0 {
            ids.push(format!("{user}.{device}"));
        }
        if device == 99 {
            ids.push(format!("{user}_128.99"));
        }
        if confirm_devices {
            let mut devices = lists.get(&user).cloned().unwrap_or_default();
            if !devices.iter().any(|d| d == "0")
                && let Some(older) = legacy_devices(store, index, &user)?
            {
                devices.extend(older);
            }
            for other in devices {
                if other == "0" || other == device.to_string() {
                    continue;
                }
                ids.push(format!("{user}.{other}"));
                if js_number(&other) == Some(99.0) {
                    ids.push(format!("{user}_128.99"));
                }
            }
        }
        let has_session = store.transaction(|tx| {
            if !tx.get(KeyCategory::Session, &ids)?.is_empty() {
                return Ok(true);
            }
            for id in &ids {
                if tx.status_session(id)?.is_some() {
                    return Ok(true);
                }
            }
            Ok(false)
        })?;
        if has_session
            || (!confirm_devices
                && (lists.contains_key(&user) || legacy_devices(store, index, &user)?.is_some()))
        {
            found.push(pn);
        }
    }
    Ok(found)
}
