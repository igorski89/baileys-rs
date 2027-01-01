//! Device-discovery cache and query planning for message relay.
use crate::{
    jid::{self, Jid},
    signal::Error,
};
use futures_util::future::BoxFuture;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Debug, Clone)]
pub struct Config {
    pub ttl: Duration,
    pub capacity: usize,
    /// Keep device lists in an external store instead of the built-in cache.
    /// The store applies its own expiry and capacity.
    pub store: Option<ExternalStore>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(300),
            capacity: 16384,
            store: None,
        }
    }
}
/// The key of an account's device list (upstream 7.3.0's `deviceCacheKey`,
/// c6f6e84f): its JID without a device. Hosted devices share their account's
/// list, and a phone number and a LID with the same digits are kept apart.
/// The hash that stands for a contact in some notifications (upstream
/// master #3483's `contactHash`, WAWebApiContact.getContactHash).
pub fn contact_hash(user: &str) -> String {
    use base64::Engine as _;
    let digest = crate::crypto::md5(format!("{user}WA_ADD_NOTIF").as_bytes());
    base64::engine::general_purpose::STANDARD.encode(&digest[..3])
}
pub fn cache_key(user: &str, server: &str) -> String {
    let server = match server {
        "hosted.lid" => "lid",
        "hosted" | "c.us" => "s.whatsapp.net",
        server => server,
    };
    jid::encode(user, server, None, None)
}
/// Whether every device in a cached list belongs to the account `key` names, so
/// a list stored under another key format is fetched again.
fn matches_roster(key: &str, devices: &[Device]) -> bool {
    devices.iter().all(|device| {
        device
            .server
            .as_deref()
            .is_some_and(|server| cache_key(&device.user, server) == key)
    })
}
/// Storage for device lists, keyed by account JID ([`cache_key`]; until
/// upstream 7.3.0, by the user part of the JID).
/// The batched calls are upstream's optional mget and mset; by default they
/// go through the single-key calls one user at a time.
pub trait Store: Send + Sync {
    fn get<'a>(&'a self, user: &'a str) -> BoxFuture<'a, Option<Vec<Device>>>;
    fn set<'a>(&'a self, user: &'a str, devices: Vec<Device>) -> BoxFuture<'a, ()>;
    fn del<'a>(&'a self, user: &'a str) -> BoxFuture<'a, ()>;
    fn flush_all(&self) -> BoxFuture<'_, ()>;
    fn get_many<'a>(&'a self, users: &'a [String]) -> BoxFuture<'a, HashMap<String, Vec<Device>>> {
        Box::pin(async move {
            let mut found = HashMap::new();
            for user in users {
                if let Some(devices) = self.get(user).await {
                    found.insert(user.clone(), devices);
                }
            }
            found
        })
    }
    fn set_many<'a>(&'a self, entries: &'a [(String, Vec<Device>)]) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            for (user, devices) in entries {
                self.set(user, devices.clone()).await;
            }
        })
    }
}
#[derive(Clone)]
pub struct ExternalStore(Arc<dyn Store>);
impl ExternalStore {
    pub fn new(store: impl Store + 'static) -> Self {
        Self(Arc::new(store))
    }
}
impl std::fmt::Debug for ExternalStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExternalStore").finish_non_exhaustive()
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Device {
    pub user: String,
    /// Absent for a JID without a device part, as upstream's undefined device.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device: Option<u16>,
    pub jid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain_type: Option<u8>,
}
impl From<Jid> for Device {
    fn from(jid: Jid) -> Self {
        Self {
            jid: jid::encode(&jid.user, &jid.server, jid.device, None),
            user: jid.user,
            device: jid.device,
            server: Some(jid.server),
            domain_type: Some(jid.domain_type),
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    Add,
    Remove,
    Update,
    Unknown,
}
/// A parsed `devices` notification grouped by account ([`cache_key`]) in arrival order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListChange {
    pub change: Change,
    pub users: IndexMap<String, Vec<(String, Jid)>>,
}
/// Parse a device-list notification; None when it carries no decodable devices.
pub fn parse_notification(node: &crate::binary::BinaryNode) -> Option<ListChange> {
    let child = node.all_children().first()?;
    let mut users = IndexMap::<String, Vec<(String, Jid)>>::new();
    for device in child.children("device") {
        let Some(raw) = device.attrs.get("jid").filter(|s| !s.is_empty()) else {
            continue;
        };
        let Some(jid) = Jid::parse(raw) else { continue };
        users
            .entry(cache_key(&jid.user, &jid.server))
            .or_default()
            .push((raw.clone(), jid));
    }
    (!users.is_empty()).then(|| ListChange {
        change: match child.tag.as_str() {
            "add" => Change::Add,
            "remove" => Change::Remove,
            "update" => Change::Update,
            _ => Change::Unknown,
        },
        users,
    })
}
/// What [`Cache::update`] cached: the devices in the order they came, and the
/// list per account ([`cache_key`]).
#[derive(Debug)]
pub struct Update {
    pub devices: Vec<Device>,
    pub rosters: IndexMap<String, Vec<Device>>,
}
#[derive(Debug)]
pub struct Plan {
    pub devices: Vec<Device>,
    pub to_fetch: Vec<String>,
}
struct Entry {
    devices: Vec<Device>,
    expires: Instant,
    used: Instant,
}
struct State {
    entries: HashMap<String, Entry>,
    config: Config,
}
impl State {
    fn purge(&mut self, now: Instant) {
        self.entries.retain(|_, entry| entry.expires > now);
    }
    fn get(&mut self, user: &str, now: Instant) -> Option<Vec<Device>> {
        let entry = self.entries.get_mut(user).filter(|e| e.expires > now)?;
        entry.used = now;
        Some(entry.devices.clone())
    }
    fn set(&mut self, user: &str, devices: Vec<Device>, now: Instant) {
        if self.config.capacity == 0 || self.config.ttl.is_zero() {
            return;
        }
        if !self.entries.contains_key(user)
            && self.entries.len() >= self.config.capacity
            && let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, e)| e.used)
                .map(|(k, _)| k.clone())
        {
            self.entries.remove(&oldest);
        }
        let expires = now.checked_add(self.config.ttl).unwrap_or(now);
        self.entries.insert(
            user.into(),
            Entry {
                devices,
                expires,
                used: now,
            },
        );
    }
    fn del(&mut self, user: &str) {
        self.entries.remove(user);
    }
}
/// Upstream v7.4.0 (7118f99cd5, `makeDeviceLookups`): the device queries not
/// answered yet, as an answer can be older than a change we hear of. A list
/// that changes while a query for it runs is not cached from its answer.
#[derive(Clone, Default)]
pub struct Lookups(Arc<Mutex<Vec<Arc<Lookup>>>>);
struct Lookup {
    keys: Vec<String>,
    changed: Mutex<HashSet<String>>,
}
/// A running device query; it ends when dropped.
pub struct LookupGuard {
    lookups: Lookups,
    lookup: Arc<Lookup>,
}
impl Lookups {
    /// Starts a query for the lists `keys` ([`cache_key`]).
    pub fn start(&self, keys: Vec<String>) -> LookupGuard {
        let lookup = Arc::new(Lookup {
            keys,
            changed: Mutex::new(HashSet::new()),
        });
        if let Ok(mut pending) = self.0.lock() {
            pending.push(lookup.clone());
        }
        LookupGuard {
            lookups: self.clone(),
            lookup,
        }
    }
    /// Marks lists as changed for every running query, also when none is
    /// cached. Called under the devices lock.
    pub fn mark_changed<'a>(&self, keys: impl IntoIterator<Item = &'a str>) {
        let Ok(pending) = self.0.lock() else { return };
        if pending.is_empty() {
            return;
        }
        for key in keys {
            for lookup in pending.iter() {
                if let Ok(mut changed) = lookup.changed.lock() {
                    changed.insert(key.to_owned());
                }
            }
        }
    }
    /// The keys of the lists that are being looked up.
    pub fn keys(&self) -> Vec<String> {
        self.0
            .lock()
            .map(|pending| pending.iter().flat_map(|l| l.keys.clone()).collect())
            .unwrap_or_default()
    }
}
impl LookupGuard {
    /// The lists that changed since this query was sent.
    pub fn changed(&self) -> HashSet<String> {
        self.lookup
            .changed
            .lock()
            .map(|c| c.clone())
            .unwrap_or_default()
    }
}
impl Drop for LookupGuard {
    fn drop(&mut self) {
        if let Ok(mut pending) = self.lookups.0.lock() {
            pending.retain(|l| !Arc::ptr_eq(l, &self.lookup));
        }
    }
}
#[derive(Clone)]
pub struct Cache {
    state: Arc<Mutex<State>>,
    store: Option<ExternalStore>,
    lookups: Lookups,
}
impl Cache {
    pub fn new(config: Config) -> Self {
        Self {
            store: config.store.clone(),
            lookups: Lookups::default(),
            state: Arc::new(Mutex::new(State {
                entries: HashMap::new(),
                config,
            })),
        }
    }
    fn state(&self) -> Result<std::sync::MutexGuard<'_, State>, Error> {
        let mut state = self.state.lock().map_err(|_| Error::Invalid)?;
        state.purge(Instant::now());
        Ok(state)
    }
    async fn get(&self, user: &str) -> Result<Option<Vec<Device>>, Error> {
        match &self.store {
            Some(store) => Ok(store.0.get(user).await),
            None => Ok(self.state()?.get(user, Instant::now())),
        }
    }
    async fn set(&self, user: &str, devices: Vec<Device>) -> Result<(), Error> {
        match &self.store {
            Some(store) => store.0.set(user, devices).await,
            None => self.state()?.set(user, devices, Instant::now()),
        }
        Ok(())
    }
    async fn del(&self, user: &str) -> Result<(), Error> {
        match &self.store {
            Some(store) => store.0.del(user).await,
            None => self.state()?.del(user),
        }
        Ok(())
    }
    /// Explicit devices bypass discovery and filtering; remaining requests keep input order.
    pub async fn plan(&self, inputs: &[String], use_cache: bool) -> Result<Plan, Error> {
        let mut plan = Plan {
            devices: vec![],
            to_fetch: vec![],
        };
        let mut users = vec![];
        for input in inputs {
            let jid = Jid::parse(input)
                .filter(|j| !j.user.is_empty())
                .ok_or(Error::Address)?;
            if let Some(device) = jid.device {
                plan.devices.push(Device {
                    user: jid.user,
                    device: Some(device),
                    jid: input.clone(),
                    server: None,
                    domain_type: None,
                });
            } else {
                users.push((jid.normalized(), cache_key(&jid.user, &jid.server)));
            }
        }
        // An external store is asked for all users at once, as upstream's mget.
        let mut found = match &self.store {
            Some(store) if use_cache => {
                let names: Vec<_> = users.iter().map(|(_, user)| user.clone()).collect();
                Some(store.0.get_many(&names).await)
            }
            _ => None,
        };
        for (jid, key) in users {
            let devices = match &mut found {
                Some(found) => found.get(&key).cloned(),
                None if use_cache => self.get(&key).await?,
                None => None,
            }
            .filter(|devices| matches_roster(&key, devices));
            match devices {
                Some(devices) => plan.devices.extend(devices),
                None => plan.to_fetch.push(jid),
            }
        }
        Ok(plan)
    }
    /// Cache only accounts with extracted devices. Empty server results are not negative-cached.
    /// The first fetch's zero/own-device filtering is retained on subsequent cache hits.
    pub async fn update(&self, devices: Vec<Jid>) -> Result<Update, Error> {
        self.update_except(devices, &HashSet::new()).await
    }
    /// The running device queries.
    pub fn lookups(&self) -> &Lookups {
        &self.lookups
    }
    /// [`Self::update`], but the lists in `changed` are not cached and their
    /// cached copies are dropped, so the next message asks again (upstream
    /// v7.4.0, 7118f99cd5). The result still has every device.
    pub async fn update_except(
        &self,
        devices: Vec<Jid>,
        changed: &HashSet<String>,
    ) -> Result<Update, Error> {
        let mut groups = IndexMap::<String, Vec<Device>>::new();
        let mut ordered = vec![];
        for device in devices {
            let device = Device::from(device);
            groups
                .entry(cache_key(
                    &device.user,
                    device.server.as_deref().unwrap_or_default(),
                ))
                .or_default()
                .push(device.clone());
            ordered.push(device);
        }
        let current: Vec<_> = groups
            .iter()
            .filter(|(user, _)| !changed.contains(*user))
            .map(|(user, devices)| (user.clone(), devices.clone()))
            .collect();
        match &self.store {
            // Upstream: no save of an empty list of changes.
            Some(store) if !current.is_empty() => store.0.set_many(&current).await,
            Some(_) => {}
            None => {
                for (user, devices) in &current {
                    self.set(user, devices.clone()).await?;
                }
            }
        }
        if current.len() < groups.len() {
            for user in changed.iter().filter(|user| groups.contains_key(*user)) {
                self.del(user).await?;
            }
        }
        Ok(Update {
            devices: ordered,
            rosters: groups,
        })
    }
    /// Unexpired cached devices for one account ([`cache_key`]).
    pub async fn cached(&self, key: &str) -> Result<Option<Vec<Device>>, Error> {
        self.get(key).await
    }
    /// Apply one user's device-list notification delta. Users without a cached
    /// baseline are left for a later full USync refresh. Callers serialize the
    /// writers, as upstream's devices mutex does, and mark the list changed
    /// for running queries ([`Lookups::mark_changed`]).
    pub async fn apply_change(
        &self,
        user: &str,
        change: Change,
        devices: &[Jid],
    ) -> Result<(), Error> {
        if change == Change::Update {
            return self.del(user).await;
        }
        // No baseline (or one under another key format): a later USync fetch
        // gets the whole list.
        let Some(existing) = self
            .get(user)
            .await?
            .filter(|d| !d.is_empty() && matches_roster(user, d))
        else {
            return Ok(());
        };
        // A device-less JID only matches a cached entry that has no device either.
        let mut updated: Vec<_> = existing
            .into_iter()
            .filter(|d| !devices.iter().any(|j| j.device == d.device))
            .collect();
        match change {
            Change::Add => {
                tracing::info!(count = devices.len(), "devices added");
                updated.extend(devices.iter().cloned().map(Device::from))
            }
            Change::Remove => tracing::info!(count = devices.len(), "devices removed"),
            _ => return Ok(()),
        }
        if updated.is_empty() {
            self.del(user).await
        } else {
            self.set(user, updated).await
        }
    }
    /// Upstream master #3483: drops the cached lists of the accounts whose
    /// [`contact_hash`] is `hash`. Only this cache can be searched; an
    /// external store (no key listing here) is left as it is.
    ///
    /// Upstream v7.4.0 (7118f99cd5): the lists being looked up with that
    /// hash are dropped as well, so their answers aren't cached, also with
    /// an external store.
    pub async fn invalidate_hash(&self, hash: &str) -> Result<(), Error> {
        let has_hash = |key: &str| contact_hash(key.split('@').next().unwrap_or_default()) == hash;
        let pending: Vec<_> = self
            .lookups
            .keys()
            .into_iter()
            .filter(|k| has_hash(k))
            .collect();
        self.invalidate_users(&pending).await?;
        if self.store.is_none() {
            let dropped: Vec<_> = {
                let mut state = self.state()?;
                let dropped = state
                    .entries
                    .keys()
                    .filter(|k| has_hash(k))
                    .cloned()
                    .collect();
                state.entries.retain(|key, _| !has_hash(key));
                dropped
            };
            self.lookups
                .mark_changed(dropped.iter().map(String::as_str));
        }
        Ok(())
    }
    /// Drops cached lists. Running queries don't cache them from their
    /// answers (upstream v7.4.0's `dropDeviceLists`).
    pub async fn invalidate_users(&self, users: &[String]) -> Result<(), Error> {
        self.lookups.mark_changed(users.iter().map(String::as_str));
        for user in users {
            self.del(user).await?;
        }
        Ok(())
    }
    pub async fn clear(&self) -> Result<(), Error> {
        match &self.store {
            Some(store) => store.0.flush_all().await,
            None => self.state()?.entries.clear(),
        }
        Ok(())
    }
}
