//! Persistent PN/LID mappings with batched resolution and shared concurrent lookups.
use super::{Address, Error};
use crate::{
    auth::{KeyCategory, KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
    jid::{self, Jid},
};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mapping {
    pub lid: String,
    pub pn: String,
}
/// Resolver inputs are normalized PN JIDs without device IDs. Implementations
/// may perform USync; results must associate each returned LID with that PN.
pub trait Resolver: Send + Sync {
    fn resolve(&self, pns: &[String]) -> Result<Vec<Mapping>, Error>;
}
impl<F: Fn(&[String]) -> Result<Vec<Mapping>, Error> + Send + Sync> Resolver for F {
    fn resolve(&self, pns: &[String]) -> Result<Vec<Mapping>, Error> {
        self(pns)
    }
}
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
struct Entry {
    value: String,
    expires: Instant,
    used: Instant,
}
struct Cache {
    entries: HashMap<String, Entry>,
    config: Config,
}
impl Cache {
    fn get(&mut self, key: &str) -> Option<String> {
        let now = Instant::now();
        let entry = self.entries.get_mut(key)?;
        if entry.expires <= now {
            self.entries.remove(key);
            return None;
        }
        entry.expires = now.checked_add(self.config.ttl).unwrap_or(now);
        entry.used = now;
        Some(entry.value.clone())
    }
    fn set(&mut self, key: String, value: String) {
        if self.config.capacity == 0 || self.config.ttl.is_zero() {
            return;
        }
        let now = Instant::now();
        self.entries.retain(|_, entry| entry.expires > now);
        if !self.entries.contains_key(&key)
            && self.entries.len() >= self.config.capacity
            && let Some(old) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.used)
                .map(|(key, _)| key.clone())
        {
            self.entries.remove(&old);
        }
        self.entries.insert(
            key,
            Entry {
                value,
                expires: now.checked_add(self.config.ttl).unwrap_or(now),
                used: now,
            },
        );
    }
}
type LookupKey = (bool, Vec<String>);
type Flights = HashMap<LookupKey, Arc<Flight>>;
type Outcome = Result<Vec<Mapping>, Arc<Error>>;
#[derive(Default)]
struct Flight {
    result: Mutex<Option<Outcome>>,
    ready: Condvar,
}
struct Inner {
    store: SqliteAuthStore,
    cache: Mutex<Cache>,
    resolver: Option<Arc<dyn Resolver>>,
    flights: Mutex<Flights>,
}
/// Synchronous operations can run on a blocking executor. Clones share caches
/// and flights. `close` clears cached mappings; persisted mappings remain.
#[derive(Clone)]
pub struct Store {
    inner: Arc<Inner>,
}
struct Leader<'a> {
    inner: &'a Inner,
    key: LookupKey,
    flight: Arc<Flight>,
}
impl Drop for Leader<'_> {
    fn drop(&mut self) {
        // Wake followers even if a user-supplied resolver unwinds.
        if let Ok(mut result) = self.flight.result.lock() {
            if result.is_none() {
                *result = Some(Err(Arc::new(Error::ResolverAborted)));
            }
            self.flight.ready.notify_all();
        }
        if let Ok(mut flights) = self.inner.flights.lock() {
            flights.remove(&self.key);
        }
    }
}
impl Store {
    pub fn new(store: SqliteAuthStore) -> Self {
        Self::with_resolver(store, Config::default(), None)
    }
    pub fn with_resolver(
        store: SqliteAuthStore,
        config: Config,
        resolver: Option<Arc<dyn Resolver>>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                store,
                cache: Mutex::new(Cache {
                    entries: HashMap::new(),
                    config,
                }),
                resolver,
                flights: Mutex::new(HashMap::new()),
            }),
        }
    }
    fn cached(&self, key: &str) -> Result<Option<String>, Error> {
        Ok(self
            .inner
            .cache
            .lock()
            .map_err(|_| crate::auth::Error::Poisoned)?
            .get(key))
    }
    fn cache_pair(&self, pn: &str, lid: &str) -> Result<(), Error> {
        let mut cache = self
            .inner
            .cache
            .lock()
            .map_err(|_| crate::auth::Error::Poisoned)?;
        // Drop the old other side, so no half of a replaced pair stays
        // (upstream master db549a03).
        if let Some(old) = cache.get(&format!("pn:{pn}"))
            && old != lid
        {
            cache.entries.remove(&format!("lid:{old}"));
        }
        if let Some(old) = cache.get(&format!("lid:{lid}"))
            && old != pn
        {
            cache.entries.remove(&format!("pn:{old}"));
        }
        cache.set(format!("pn:{pn}"), lid.into());
        cache.set(format!("lid:{lid}"), pn.into());
        Ok(())
    }
    pub fn close(&self) -> Result<(), Error> {
        self.inner
            .cache
            .lock()
            .map_err(|_| crate::auth::Error::Poisoned)?
            .entries
            .clear();
        Ok(())
    }
    /// Stores PN-LID pairs as upstream 7.3.0 does: hosted LIDs count as LIDs, a
    /// pair given the other way round is swapped (9faa4ec9), the last pair wins
    /// per PN and per LID, a pair the cache already holds both ways costs no
    /// read (a3be0e77), and a remap deletes the stale entries it replaces when
    /// they still point back at the pair (7a91fcb0).
    pub fn store_mappings(&self, pairs: &[Mapping]) -> Result<(), Error> {
        self.store_mappings_with(pairs, true)
    }
    /// `store_mappings` without telling the socket's `lid-mapping.update`
    /// (upstream's `{ emit: false }`): for history sync, which hands its pairs
    /// to `messaging-history.set`, and for pairs already emitted.
    pub fn store_mappings_silently(&self, pairs: &[Mapping]) -> Result<(), Error> {
        self.store_mappings_with(pairs, false)
    }
    fn store_mappings_with(&self, pairs: &[Mapping], emit: bool) -> Result<(), Error> {
        let is_lid = |jid: &Jid| jid.is_lid_user() || jid.is_hosted_lid_user();
        let is_pn = |jid: &Jid| jid.is_pn_user() || jid.is_hosted_pn_user();
        // Last pair wins per PN and per LID, so a conflicting batch cannot
        // leave a forward entry pointing at a LID whose reverse moved on.
        let mut by_pn = IndexMap::<String, String>::new();
        let mut by_lid = IndexMap::<String, String>::new();
        // The servers of each PN's last pair, for the event (upstream #3282).
        let mut servers = HashMap::<String, (&'static str, &'static str)>::new();
        for pair in pairs {
            let parsed = Jid::parse(&pair.lid).zip(Jid::parse(&pair.pn));
            let Some((lid, pn)) =
                parsed.filter(|(lid, pn)| (is_lid(lid) && is_pn(pn)) || (is_pn(lid) && is_lid(pn)))
            else {
                tracing::warn!("Invalid LID-PN mapping: {}, {}", pair.lid, pair.pn);
                continue;
            };
            let reversed = is_pn(&lid) && is_lid(&pn);
            let (pn, lid) = if reversed { (lid, pn) } else { (pn, lid) };
            servers.insert(
                pn.user.clone(),
                (
                    if lid.is_hosted_lid_user() {
                        "hosted.lid"
                    } else {
                        "lid"
                    },
                    if pn.is_hosted_pn_user() {
                        "hosted"
                    } else {
                        "s.whatsapp.net"
                    },
                ),
            );
            let (pn_user, lid_user) = (pn.user, lid.user);
            if let Some(other) = by_lid.get(&lid_user)
                && *other != pn_user
            {
                by_pn.shift_remove(&other.clone());
            }
            if let Some(other) = by_pn.get(&pn_user)
                && *other != lid_user
            {
                by_lid.shift_remove(&other.clone());
            }
            by_pn.insert(pn_user.clone(), lid_user.clone());
            by_lid.insert(lid_user, pn_user);
        }
        let mut pending = vec![];
        for (pn, lid) in by_pn {
            if self.cached(&format!("pn:{pn}"))?.as_ref() != Some(&lid)
                || self.cached(&format!("lid:{lid}"))?.as_ref() != Some(&pn)
            {
                pending.push((pn, lid));
            }
        }
        // Pairs cached both ways need no lock, as upstream ("pairs that are
        // saved already need no lock"), so known pairs never wait.
        if pending.is_empty() {
            return Ok(());
        }
        // One save at a time per database (upstream master #3578): the rows,
        // every cache built on them and the order of the events stay in step.
        // Lock order: this lock, then the store's connection, then the
        // listener's event buffer; nothing takes them the other way round.
        let saves = self.inner.store.lock_mapping_saves()?;
        // Both directions, so a remap can delete the entry it replaces.
        let mut keys = vec![];
        for (pn, lid) in &pending {
            for key in [pn.clone(), format!("{lid}_reverse")] {
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
        }
        // Reads and write in one transaction (upstream #3444), so no other
        // writer of the file changes the rows in between.
        let (known, updates, evictions) =
            self.inner
                .store
                .transaction_with_error::<_, Error>(|tx| {
                    let stored: HashMap<String, String> = tx
                        .get(KeyCategory::LidMapping, &keys)?
                        .into_iter()
                        .filter_map(|(key, value)| match value {
                            KeyValue::LidMapping(value) => Some((key, value)),
                            _ => None,
                        })
                        .collect();
                    let mut known = vec![];
                    let mut updates = IndexMap::new();
                    // Stale key to the value it must still hold for deletion to be safe.
                    let mut deletions = IndexMap::<String, String>::new();
                    let mut evictions = vec![];
                    for (pn, lid) in pending {
                        let reverse = format!("{lid}_reverse");
                        // Cache and store can disagree after a partial failure, so both
                        // are candidates for the entry being replaced.
                        let mut stale_lids = vec![];
                        for user in [self.cached(&format!("pn:{pn}"))?, stored.get(&pn).cloned()]
                            .into_iter()
                            .flatten()
                        {
                            if !user.is_empty() && user != lid && !stale_lids.contains(&user) {
                                stale_lids.push(user);
                            }
                        }
                        let mut stale_pns = vec![];
                        for user in [
                            self.cached(&format!("lid:{lid}"))?,
                            stored.get(&reverse).cloned(),
                        ]
                        .into_iter()
                        .flatten()
                        {
                            if !user.is_empty() && user != pn && !stale_pns.contains(&user) {
                                stale_pns.push(user);
                            }
                        }
                        // Both directions must be there (upstream a9be9655): a pair
                        // with only one is completed, and reported as saved.
                        if stored.get(&pn) == Some(&lid)
                            && stored.get(&reverse) == Some(&pn)
                            && stale_lids.is_empty()
                            && stale_pns.is_empty()
                        {
                            tracing::debug!(pn, lid, "LID mapping already exists, skipping");
                            known.push((pn, lid));
                            continue;
                        }
                        for stale in stale_lids {
                            deletions.insert(format!("{stale}_reverse"), pn.clone());
                            evictions.push(format!("lid:{stale}"));
                        }
                        for stale in stale_pns {
                            deletions.insert(stale.clone(), lid.clone());
                            evictions.push(format!("pn:{stale}"));
                        }
                        updates.insert(pn, lid);
                    }
                    if updates.is_empty() {
                        return Ok((known, updates, evictions));
                    }
                    // Only delete a stale entry that still points back at this pair;
                    // it may already have been reassigned.
                    if !deletions.is_empty() {
                        let ids: Vec<String> = deletions.keys().cloned().collect();
                        let current = tx.get(KeyCategory::LidMapping, &ids)?;
                        deletions.retain(|key, expected| {
                            matches!(current.get(key), Some(KeyValue::LidMapping(value)) if value == expected)
                        });
                    }
                    let written: Vec<String> = updates
                        .values()
                        .map(|lid| format!("{lid}_reverse"))
                        .collect();
                    let mut mutations: Vec<_> = deletions
                        .keys()
                        // Never delete a key this same batch writes.
                        .filter(|key| !updates.contains_key(*key) && !written.contains(key))
                        .map(|key| KeyMutation::delete(KeyCategory::LidMapping, key.clone()))
                        .collect();
                    for (pn, lid) in &updates {
                        mutations.push(KeyMutation::put(pn, KeyValue::LidMapping(lid.clone())));
                        mutations.push(KeyMutation::put(
                            format!("{lid}_reverse"),
                            KeyValue::LidMapping(pn.clone()),
                        ));
                    }
                    tx.set(&mutations)?;
                    Ok((known, updates, evictions))
                })?;
        for (pn, lid) in known {
            self.cache_pair(&pn, &lid)?;
        }
        if updates.is_empty() {
            return Ok(());
        }
        {
            let mut cache = self
                .inner
                .cache
                .lock()
                .map_err(|_| crate::auth::Error::Poisoned)?;
            for key in &evictions {
                cache.entries.remove(key);
            }
        }
        let mut saved = vec![];
        for (pn, lid) in updates {
            self.cache_pair(&pn, &lid)?;
            if emit {
                let (lid_server, pn_server) = servers
                    .get(&pn)
                    .copied()
                    .unwrap_or(("lid", "s.whatsapp.net"));
                saved.push(Mapping {
                    lid: format!("{lid}@{lid_server}"),
                    pn: format!("{pn}@{pn_server}"),
                });
            }
        }
        // Still under the lock, so events come in the order the rows changed.
        if !saved.is_empty() {
            self.inner.store.mappings_saved(&saved);
        }
        drop(saves);
        Ok(())
    }
    /// The LID user already stored for each PN user, from the cache or the
    /// store only: never through the resolver (upstream's `useUSync: false`).
    pub fn stored_lid_users(&self, pn_users: &[String]) -> Result<HashMap<String, String>, Error> {
        let mut found = HashMap::new();
        let mut missing = vec![];
        for pn in pn_users {
            if let Some(lid) = self.cached(&format!("pn:{pn}"))? {
                found.insert(pn.clone(), lid);
            } else if !missing.contains(pn) {
                missing.push(pn.clone());
            }
        }
        for (pn, value) in self.inner.store.get(KeyCategory::LidMapping, &missing)? {
            if let KeyValue::LidMapping(lid) = value {
                found.insert(pn, lid);
            }
        }
        Ok(found)
    }
    pub fn get_lid_for_pn(&self, pn: &str) -> Result<Option<String>, Error> {
        Ok(self
            .get_lids_for_pns(&[pn.into()])?
            .into_iter()
            .next()
            .map(|p| p.lid))
    }
    pub fn get_pn_for_lid(&self, lid: &str) -> Result<Option<String>, Error> {
        Ok(self
            .get_pns_for_lids(&[lid.into()])?
            .into_iter()
            .next()
            .map(|p| p.pn))
    }
    pub fn get_lids_for_pns(&self, pns: &[String]) -> Result<Vec<Mapping>, Error> {
        let found = self.lookup(pns, true)?;
        count_lookups("pn_to_lid", pns, found.len());
        Ok(found)
    }
    pub fn get_pns_for_lids(&self, lids: &[String]) -> Result<Vec<Mapping>, Error> {
        let found = self.lookup(lids, false)?;
        count_lookups("lid_to_pn", lids, found.len());
        Ok(found)
    }
    fn lookup(&self, jids: &[String], forward: bool) -> Result<Vec<Mapping>, Error> {
        if jids.is_empty() {
            return Ok(vec![]);
        }
        let mut normalized = jids.to_vec();
        normalized.sort();
        normalized.dedup();
        let key = (forward, normalized);
        let (flight, leader) = {
            let mut flights = self
                .inner
                .flights
                .lock()
                .map_err(|_| crate::auth::Error::Poisoned)?;
            if let Some(flight) = flights.get(&key) {
                (flight.clone(), false)
            } else {
                let flight = Arc::new(Flight::default());
                flights.insert(key.clone(), flight.clone());
                (flight, true)
            }
        };
        if leader {
            let guard = Leader {
                inner: &self.inner,
                key,
                flight: flight.clone(),
            };
            let result = if forward {
                self.forward(jids)
            } else {
                self.reverse(jids)
            }
            .map_err(Arc::new);
            *flight
                .result
                .lock()
                .map_err(|_| crate::auth::Error::Poisoned)? = Some(result.clone());
            drop(guard);
            return result.map_err(Error::Shared);
        }
        let mut result = flight
            .result
            .lock()
            .map_err(|_| crate::auth::Error::Poisoned)?;
        while result.is_none() {
            result = flight
                .ready
                .wait(result)
                .map_err(|_| crate::auth::Error::Poisoned)?;
        }
        result
            .as_ref()
            .expect("completed flight")
            .clone()
            .map_err(Error::Shared)
    }
    fn forward(&self, pns: &[String]) -> Result<Vec<Mapping>, Error> {
        let mut results = IndexMap::new();
        let mut pending = vec![];
        let add = |results: &mut IndexMap<String, Mapping>, pn: &str, decoded: &Jid, lid: &str| {
            if !lid.is_empty() {
                let jid = jid::encode(
                    lid,
                    if decoded.is_hosted_pn_user() {
                        "hosted.lid"
                    } else {
                        "lid"
                    },
                    decoded.device,
                    None,
                );
                results.insert(
                    pn.into(),
                    Mapping {
                        lid: jid,
                        pn: pn.into(),
                    },
                );
            }
        };
        for pn in pns {
            let Some(decoded) = Jid::parse(pn).filter(|j| j.is_pn_user() || j.is_hosted_pn_user())
            else {
                continue;
            };
            if let Some(lid) = self.cached(&format!("pn:{}", decoded.user))? {
                add(&mut results, pn, &decoded, &lid);
            } else {
                pending.push((pn, decoded));
            }
        }
        let mut users: Vec<_> = pending.iter().map(|(_, j)| j.user.clone()).collect();
        users.sort();
        users.dedup();
        // A save between this read and the cache fill would be undone in the
        // cache, so both happen under the save lock (upstream master #3578).
        let saves = (!users.is_empty())
            .then(|| self.inner.store.lock_mapping_saves())
            .transpose()?;
        let stored = self.inner.store.get(KeyCategory::LidMapping, &users)?;
        #[cfg(test)]
        tests::after_lookup_read();
        for (pn, value) in &stored {
            if let KeyValue::LidMapping(lid) = value {
                self.cache_pair(pn, lid)?;
            }
        }
        // Released before the resolver, whose pairs are saved under it.
        drop(saves);
        let mut fetch: IndexMap<String, Vec<u16>> = IndexMap::new();
        for (pn, decoded) in pending {
            // With a disabled cache, consume the DB result directly.
            let value = self.cached(&format!("pn:{}", decoded.user))?.or_else(|| {
                match stored.get(&decoded.user) {
                    Some(KeyValue::LidMapping(lid)) => Some(lid.clone()),
                    _ => None,
                }
            });
            if let Some(lid) = value {
                add(&mut results, pn, &decoded, &lid);
            } else {
                let normalized = if decoded.is_hosted_pn_user() {
                    jid::encode(&decoded.user, "s.whatsapp.net", None, None)
                } else {
                    decoded.normalized()
                };
                fetch
                    .entry(normalized)
                    .or_default()
                    .push(decoded.device.unwrap_or(0));
            }
        }
        if !fetch.is_empty()
            && let Some(resolver) = &self.inner.resolver
        {
            let resolved = resolver.resolve(&fetch.keys().cloned().collect::<Vec<_>>())?;
            if resolved.is_empty() {
                tracing::warn!("USync fetch yielded no results for pending PNs");
            }
            self.store_mappings(&resolved)?;
            for pair in resolved {
                let (Some(pn), Some(lid), Some(devices)) = (
                    Jid::parse(&pair.pn),
                    Jid::parse(&pair.lid),
                    fetch.get(&pair.pn),
                ) else {
                    continue;
                };
                if pn.user.is_empty() || lid.user.is_empty() {
                    continue;
                }
                for device in devices {
                    let hosted = *device == 99;
                    let pn = jid::encode(
                        &pn.user,
                        if hosted { "hosted" } else { "s.whatsapp.net" },
                        Some(*device),
                        None,
                    );
                    let lid = jid::encode(
                        &lid.user,
                        if hosted { "hosted.lid" } else { "lid" },
                        Some(*device),
                        None,
                    );
                    results.insert(pn.clone(), Mapping { pn, lid });
                }
            }
        }
        Ok(results.into_values().collect())
    }
    fn reverse(&self, lids: &[String]) -> Result<Vec<Mapping>, Error> {
        let mut results = IndexMap::new();
        let mut pending = vec![];
        let add = |results: &mut IndexMap<String, Mapping>, lid: &str, decoded: &Jid, pn: &str| {
            if !pn.is_empty() {
                results.insert(
                    lid.into(),
                    Mapping {
                        lid: lid.into(),
                        pn: format!(
                            "{pn}:{}@{}",
                            decoded.device.unwrap_or(0),
                            if decoded.is_hosted_lid_user() {
                                "hosted"
                            } else {
                                "s.whatsapp.net"
                            }
                        ),
                    },
                );
            }
        };
        // Hosted LIDs resolve to hosted PNs since upstream 7.3.0 (9faa4ec9).
        for lid in lids {
            let Some(decoded) =
                Jid::parse(lid).filter(|j| j.is_lid_user() || j.is_hosted_lid_user())
            else {
                continue;
            };
            if let Some(pn) = self.cached(&format!("lid:{}", decoded.user))? {
                add(&mut results, lid, &decoded, &pn);
            } else {
                pending.push((lid, decoded));
            }
        }
        let mut ids: Vec<_> = pending
            .iter()
            .map(|(_, j)| format!("{}_reverse", j.user))
            .collect();
        ids.sort();
        ids.dedup();
        let _saves = (!ids.is_empty())
            .then(|| self.inner.store.lock_mapping_saves())
            .transpose()?;
        let stored = self.inner.store.get(KeyCategory::LidMapping, &ids)?;
        #[cfg(test)]
        tests::after_lookup_read();
        for (lid, decoded) in pending {
            let pn = self.cached(&format!("lid:{}", decoded.user))?.or_else(|| {
                match stored.get(&format!("{}_reverse", decoded.user)) {
                    Some(KeyValue::LidMapping(pn)) => Some(pn.clone()),
                    _ => None,
                }
            });
            if let Some(pn) = pn {
                self.cache_pair(&pn, &decoded.user)?;
                add(&mut results, lid, &decoded, &pn);
            }
        }
        Ok(results.into_values().collect())
    }
    pub fn resolve_address(&self, address: &Address) -> Result<Address, Error> {
        let (user, domain) = match address.user.rsplit_once('_') {
            Some((user, domain)) => (user, domain.parse::<u8>().map_err(|_| Error::Address)?),
            None => (address.user.as_str(), 0),
        };
        if matches!(domain, 1 | 129) {
            return Ok(address.clone());
        }
        let pn = jid::encode(
            user,
            if domain == 128 {
                "hosted"
            } else {
                "s.whatsapp.net"
            },
            Some(address.device),
            None,
        );
        match self.get_lid_for_pn(&pn)? {
            Some(lid) => Address::from_jid(&lid),
            None => Ok(address.clone()),
        }
    }
}
/// Count a lookup's distinct JIDs as hits (mapped) and misses.
fn count_lookups(direction: &'static str, jids: &[String], found: usize) {
    let asked = jids.iter().collect::<std::collections::BTreeSet<_>>().len() as u64;
    let hits = (found as u64).min(asked);
    let labels = |result| [("direction", direction), ("result", result)];
    crate::metrics::add("baileys_lid_lookups_total", &labels("hit"), hits);
    crate::metrics::add("baileys_lid_lookups_total", &labels("miss"), asked - hits);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::KeyStore;
    use std::{
        sync::{Mutex as StdMutex, mpsc},
        thread,
        time::Duration,
    };
    type Hook = Box<dyn Fn()>;
    thread_local! {
        // Per thread, so other tests' lookups never run or wait on it.
        static AFTER_LOOKUP_READ: std::cell::RefCell<Option<Hook>> = const { std::cell::RefCell::new(None) };
    }
    pub(super) fn after_lookup_read() {
        AFTER_LOOKUP_READ.with(|hook| {
            if let Some(hook) = hook.borrow().as_ref() {
                hook();
            }
        });
    }
    fn pair(pn: &str, lid: &str) -> Mapping {
        Mapping {
            pn: pn.into(),
            lid: lid.into(),
        }
    }
    fn row(database: &SqliteAuthStore, key: &str) -> Option<String> {
        match database
            .get(KeyCategory::LidMapping, &[key.into()])
            .unwrap()
            .remove(key)
        {
            Some(KeyValue::LidMapping(value)) => Some(value),
            _ => None,
        }
    }
    fn put(database: &SqliteAuthStore, key: &str, value: &str) {
        database
            .set(&[KeyMutation::put(key, KeyValue::LidMapping(value.into()))])
            .unwrap();
    }
    fn recorder(database: &SqliteAuthStore) -> Arc<StdMutex<Vec<Mapping>>> {
        let events = Arc::new(StdMutex::new(vec![]));
        let record = events.clone();
        database.set_mapping_listener(Arc::new(move |pairs: &[Mapping]| {
            record.lock().unwrap().extend_from_slice(pairs);
        }));
        events
    }

    // Upstream master a9be9655: a pair stored in one direction only is completed.
    #[test]
    fn completes_a_pair_of_which_only_one_direction_was_saved() {
        for (key, value) in [("1111", "2222"), ("2222_reverse", "1111")] {
            let database = SqliteAuthStore::in_memory().unwrap();
            put(&database, key, value);
            let events = recorder(&database);
            let store = Store::new(database.clone());
            store
                .store_mappings(&[pair("1111@s.whatsapp.net", "2222@lid")])
                .unwrap();
            assert_eq!(row(&database, "1111").as_deref(), Some("2222"), "{key}");
            assert_eq!(
                row(&database, "2222_reverse").as_deref(),
                Some("1111"),
                "{key}"
            );
            assert_eq!(
                *events.lock().unwrap(),
                vec![pair("1111@s.whatsapp.net", "2222@lid")],
                "{key}"
            );
            // Fully stored now: no second write or event.
            let fresh = Store::new(database.clone());
            fresh
                .store_mappings(&[pair("1111@s.whatsapp.net", "2222@lid")])
                .unwrap();
            assert_eq!(events.lock().unwrap().len(), 1, "{key}");
        }
    }

    // Upstream master #3578: overlapping saves of one contact report the
    // pair that ends up stored last. The first save's listener is slow and
    // the second save starts while it runs.
    #[test]
    fn overlapping_saves_report_the_stored_pair_last() {
        let database = SqliteAuthStore::in_memory().unwrap();
        let events = Arc::new(StdMutex::new(vec![]));
        let record = events.clone();
        let (entered, in_listener) = mpsc::channel();
        let entered = StdMutex::new(Some(entered));
        database.set_mapping_listener(Arc::new(move |pairs: &[Mapping]| {
            // Taken before the sleep, so the second save's listener doesn't
            // wait on this mutex.
            let first = entered.lock().unwrap().take();
            if let Some(entered) = first {
                entered.send(()).unwrap();
                thread::sleep(Duration::from_millis(300));
            }
            record.lock().unwrap().extend_from_slice(pairs);
        }));
        let first = Store::new(database.clone());
        let second = Store::new(database.clone());
        let slow = thread::spawn(move || {
            first
                .store_mappings(&[pair("1111@s.whatsapp.net", "2222@lid")])
                .unwrap();
        });
        in_listener.recv().unwrap();
        second
            .store_mappings(&[pair("1111@s.whatsapp.net", "3333@lid")])
            .unwrap();
        slow.join().unwrap();
        assert_eq!(row(&database, "1111").as_deref(), Some("3333"));
        assert_eq!(row(&database, "3333_reverse").as_deref(), Some("1111"));
        assert_eq!(row(&database, "2222_reverse"), None);
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                pair("1111@s.whatsapp.net", "2222@lid"),
                pair("1111@s.whatsapp.net", "3333@lid")
            ]
        );
    }

    // Upstream master #3578: a lookup that read the rows before a save
    // doesn't put the replaced pair back in the cache afterwards.
    #[test]
    fn a_lookup_overlapping_a_save_keeps_the_saved_pair() {
        for forward in [true, false] {
            let database = SqliteAuthStore::in_memory().unwrap();
            put(&database, "1111", "2222");
            put(&database, "2222_reverse", "1111");
            let store = Store::new(database.clone());
            let (read, after_read) = mpsc::channel();
            let lookup = {
                let store = store.clone();
                thread::spawn(move || {
                    let read = std::cell::Cell::new(Some(read));
                    AFTER_LOOKUP_READ.with(|hook| {
                        *hook.borrow_mut() = Some(Box::new(move || {
                            if let Some(read) = read.take() {
                                read.send(()).unwrap();
                                thread::sleep(Duration::from_millis(300));
                            }
                        }));
                    });
                    if forward {
                        store.get_lid_for_pn("1111@s.whatsapp.net").unwrap()
                    } else {
                        store.get_pn_for_lid("2222@lid").unwrap()
                    }
                })
            };
            after_read.recv().unwrap();
            store
                .store_mappings(&[pair("1111@s.whatsapp.net", "3333@lid")])
                .unwrap();
            assert!(lookup.join().unwrap().is_some(), "{forward}");
            assert_eq!(row(&database, "1111").as_deref(), Some("3333"));
            assert_eq!(
                store
                    .get_lid_for_pn("1111@s.whatsapp.net")
                    .unwrap()
                    .as_deref(),
                Some("3333@lid"),
                "{forward}"
            );
            assert_eq!(store.get_pn_for_lid("2222@lid").unwrap(), None, "{forward}");
        }
    }

    // Upstream master db549a03: caching a pair drops the other side of the
    // pair it replaces, here after another store moved the number on.
    #[test]
    fn caching_a_pair_drops_the_replaced_other_side() {
        let database = SqliteAuthStore::in_memory().unwrap();
        put(&database, "1111", "2222");
        put(&database, "2222_reverse", "1111");
        let reader = Store::new(database.clone());
        assert_eq!(
            reader.get_pn_for_lid("2222@lid").unwrap().as_deref(),
            Some("1111:0@s.whatsapp.net")
        );
        Store::new(database.clone())
            .store_mappings(&[pair("1111@s.whatsapp.net", "3333@lid")])
            .unwrap();
        assert_eq!(
            reader.get_pn_for_lid("3333@lid").unwrap().as_deref(),
            Some("1111:0@s.whatsapp.net")
        );
        assert_eq!(reader.get_pn_for_lid("2222@lid").unwrap(), None);
        // The other way: the LID moves to another number.
        Store::new(database.clone())
            .store_mappings(&[pair("4444@s.whatsapp.net", "3333@lid")])
            .unwrap();
        assert_eq!(
            reader
                .get_lid_for_pn("4444@s.whatsapp.net")
                .unwrap()
                .as_deref(),
            Some("3333@lid")
        );
        assert_eq!(reader.get_lid_for_pn("1111@s.whatsapp.net").unwrap(), None);
    }
}
