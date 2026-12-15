//! Upstream 7.2.2's `syncAppStateCollection`: one collection at a time, one
//! IQ per page, the state saved after every page.
use super::{
    BlobDownloader, CollectionRequest, CollectionResponse, Error, KeyProvider, MutationMap,
    Verification, apply_page, new_lthash_state,
};
use crate::auth::{KeyCategory, KeyMutation, KeyStore, KeyValue, LtHashState};
use futures_util::future::BoxFuture;
use indexmap::{IndexMap, IndexSet};
use std::{collections::HashMap, sync::Arc};

pub const ALL_COLLECTIONS: [&str; 5] = [
    "critical_block",
    "critical_unblock_low",
    "regular_high",
    "regular_low",
    "regular",
];
/// Failed pages in a row before a collection is given up (upstream's
/// `isAppStateSyncIrrecoverable`; its `TypeError` case is a JavaScript crash).
pub const MAX_SYNC_ATTEMPTS: usize = 2;

type Query = dyn Fn(
        Vec<CollectionRequest>,
    ) -> BoxFuture<'static, Result<IndexMap<String, CollectionResponse>, Error>>
    + Send
    + Sync;
/// Sends one `w:sync:app:state` IQ and returns the collections of its reply.
/// The synchronizer asks for one collection per IQ.
#[derive(Clone)]
pub struct CollectionTransport(Arc<Query>);
impl CollectionTransport {
    pub fn new<F, Fut>(query: F) -> Self
    where
        F: Fn(Vec<CollectionRequest>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<IndexMap<String, CollectionResponse>, Error>>
            + Send
            + 'static,
    {
        Self(Arc::new(move |requests| Box::pin(query(requests))))
    }
}

#[derive(Debug, Clone, Default)]
pub struct SyncOptions {
    pub verify_snapshot: bool,
    pub verify_patch: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The last page arrived; `CollectionSync::state` is the saved state.
    Synced,
    /// Gave up on a missing key; retried when a key arrives.
    Blocked,
    /// Gave up after `MAX_SYNC_ATTEMPTS` failed pages.
    Failed,
    /// The connection ended; nothing more was saved.
    Interrupted,
}
/// One collection's sync. The mutations of every page that was saved are
/// kept, also when a later page failed, as upstream emits them either way.
pub struct CollectionSync {
    pub state: Option<LtHashState>,
    pub mutations: MutationMap,
    pub outcome: Outcome,
    pub attempts: usize,
}
#[derive(Default)]
pub struct SyncResult {
    pub mutations: MutationMap,
    /// The final state of each collection that finished.
    pub states: IndexMap<String, LtHashState>,
    pub blocked: Vec<String>,
    pub gave_up: Vec<String>,
    /// Failed pages of each collection that did not finish.
    pub attempts: IndexMap<String, usize>,
    /// Each collection that was run, in order.
    pub outcomes: IndexMap<String, Outcome>,
}
impl SyncResult {
    pub fn add(&mut self, name: &str, sync: CollectionSync) {
        self.outcomes.insert(name.into(), sync.outcome);
        self.mutations.extend(sync.mutations);
        match sync.outcome {
            Outcome::Synced => {
                if let Some(state) = sync.state {
                    self.states.insert(name.into(), state);
                }
            }
            Outcome::Blocked => self.blocked.push(name.into()),
            Outcome::Failed => self.gave_up.push(name.into()),
            Outcome::Interrupted => {}
        }
        if sync.attempts > 0 {
            self.attempts.insert(name.into(), sync.attempts);
        }
    }
}

pub struct Synchronizer {
    store: Arc<dyn KeyStore>,
    keys: KeyProvider,
    downloader: BlobDownloader,
    transport: CollectionTransport,
    blocked: std::sync::Mutex<IndexSet<String>>,
    locks: std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}
impl Synchronizer {
    pub fn new(
        store: Arc<dyn KeyStore>,
        keys: KeyProvider,
        downloader: BlobDownloader,
        transport: CollectionTransport,
    ) -> Self {
        Self {
            store,
            keys,
            downloader,
            transport,
            blocked: Default::default(),
            locks: Default::default(),
        }
    }
    /// The collection's lock (upstream's keyed `appStatePatchMutex`): a sync
    /// and a patch upload of one collection run one after the other, other
    /// collections in parallel.
    pub async fn lock(&self, name: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = self
            .locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(name.to_owned())
            .or_default()
            .clone();
        lock.lock_owned().await
    }
    fn blocked(&self) -> std::sync::MutexGuard<'_, IndexSet<String>> {
        self.blocked
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
    pub async fn blocked_collections(&self) -> Vec<String> {
        self.blocked().iter().cloned().collect()
    }
    /// Mark collections as blocked on a missing key, as a failed sync does.
    pub async fn block_collections(&self, names: &[String]) {
        self.blocked().extend(names.iter().cloned());
    }
    /// Empty the blocked set, returning what was in it.
    pub async fn take_blocked_collections(&self) -> Vec<String> {
        self.blocked().drain(..).collect()
    }
    pub async fn read_state(&self, name: &str) -> Result<LtHashState, Error> {
        let store = self.store.clone();
        let id = name.to_owned();
        let value = tokio::task::spawn_blocking(move || {
            store
                .get(KeyCategory::AppStateSyncVersion, std::slice::from_ref(&id))
                .map(|mut values| values.remove(&id))
        })
        .await
        .map_err(|_| Error::Task)??;
        Ok(match value {
            Some(KeyValue::AppStateSyncVersion(state)) => state,
            _ => new_lthash_state(),
        })
    }
    pub async fn save_state(&self, name: &str, state: &LtHashState) -> Result<(), Error> {
        let store = self.store.clone();
        let write = [KeyMutation::put(
            name,
            KeyValue::AppStateSyncVersion(state.clone()),
        )];
        tokio::task::spawn_blocking(move || store.set(&write))
            .await
            .map_err(|_| Error::Task)??;
        Ok(())
    }
    /// Sync every named collection in turn, each under its lock, while
    /// `active` holds (upstream's `resyncAppState` without the events).
    pub async fn resync(
        &self,
        collections: &[String],
        options: &SyncOptions,
        active: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<SyncResult, Error> {
        let mut result = SyncResult::default();
        let names: IndexSet<&String> = collections.iter().collect();
        for name in names {
            if !active() {
                break;
            }
            let _lock = self.lock(name).await;
            result.add(name, self.sync_collection(name, options, active).await?);
        }
        Ok(result)
    }
    /// Bring one collection up to date. The caller holds [`Self::lock`].
    /// `active` says whether the connection that started the sync is still
    /// open; once it is not, nothing more is saved or counted. Only reading the
    /// saved state can fail; a failed page counts as an attempt.
    pub async fn sync_collection(
        &self,
        name: &str,
        options: &SyncOptions,
        active: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<CollectionSync, Error> {
        let saved = self.read_state(name).await?;
        let minimum = saved.version;
        let verify = Verification {
            snapshot: options.verify_snapshot,
            patch: options.verify_patch,
        };
        let mut state = saved;
        // Upstream's `state === saved` for `regular`: no page saved yet.
        let mut unchanged = true;
        let mut mutations = MutationMap::new();
        let mut attempts = 0;
        let done = |state, mutations, outcome, attempts| CollectionSync {
            state,
            mutations,
            outcome,
            attempts,
        };
        while active() {
            let page = async {
                let request = CollectionRequest {
                    name: name.to_owned(),
                    version: state.version,
                    force_snapshot: attempts > 0,
                };
                tracing::info!(
                    "syncing {name} from v{}{}",
                    state.version,
                    if attempts > 0 { " (with snapshot)" } else { "" }
                );
                let page = (self.transport.0)(vec![request])
                    .await?
                    .shift_remove(name)
                    .ok_or_else(|| Error::Transport {
                        message: "missing app-state collection in query response".into(),
                        status_code: Some(502),
                    })?;
                let more = page.has_more_patches;
                let content = page.snapshot.is_some() || !page.patches.is_empty();
                let next = apply_page(
                    name,
                    page,
                    &state,
                    &self.keys,
                    &self.downloader,
                    verify,
                    minimum,
                )
                .await?;
                if !active() {
                    return Ok(None);
                }
                if more && next.state.version <= state.version {
                    return Err(Error::Transport {
                        message: "app-state pagination did not advance".into(),
                        status_code: Some(502),
                    });
                }
                // `regular` is saved after an empty page too, unless nothing
                // changed since a non-blank saved state was read.
                let save = if name == "regular" {
                    content || !unchanged || state.version == 0
                } else {
                    content
                };
                if save {
                    self.save_state(name, &next.state).await?;
                    state = next.state;
                    unchanged = false;
                }
                Ok(Some((more, next.mutations)))
            }
            .await;
            match page {
                Ok(None) => break,
                Ok(Some((more, page))) => {
                    mutations.extend(page);
                    attempts = 0;
                    if !more {
                        self.blocked().shift_remove(name);
                        tracing::info!("synced {name} to v{}", state.version);
                        count(name, "ok");
                        return Ok(done(Some(state), mutations, Outcome::Synced, 0));
                    }
                }
                Err(error) => {
                    if !active() {
                        break;
                    }
                    attempts += 1;
                    tracing::warn!(
                        name,
                        attempts,
                        version = state.version,
                        ?error,
                        "app-state page failed"
                    );
                    if attempts < MAX_SYNC_ATTEMPTS {
                        count(name, "retry");
                        continue;
                    }
                    let outcome = if error.is_missing_key() {
                        self.blocked().insert(name.to_owned());
                        count(name, "blocked");
                        Outcome::Blocked
                    } else {
                        count(name, "failed");
                        Outcome::Failed
                    };
                    return Ok(done(None, mutations, outcome, attempts));
                }
            }
        }
        Ok(done(None, mutations, Outcome::Interrupted, attempts))
    }
}
fn count(name: &str, result: &'static str) {
    crate::metrics::count(
        "baileys_app_state_syncs_total",
        &[
            ("collection", crate::metrics::collection(name)),
            ("result", result),
        ],
    );
}
