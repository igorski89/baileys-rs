//! Upstream 7.2.2's `syncAppStateCollection`: one collection at a time, one
//! IQ per page, the state saved after every page.
use super::{
    AssignmentSource, AssignmentUpdate, BlobDownloader, CollectionRequest, CollectionResponse,
    Error, KeyProvider, MutationMap, NoAssignmentSource, Verification, apply_assignments,
    apply_page, missing_after_snapshot, new_lthash_state,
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
    /// `regular` only: the business agent and chat assignment changes to
    /// report, after `mutations` (upstream's `agent.update` and
    /// `chat-assignment.update`). Empty after a failed rebuild.
    pub assignment_updates: Vec<AssignmentUpdate>,
    /// The collection had never been synced (saved version 0, upstream's
    /// `!initialVersion`): its chat deletions and clears are past ones,
    /// which a first sync skips (upstream master #3273, #3291).
    pub first: bool,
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
    /// Business agent and chat assignment changes, in order.
    pub assignment_updates: Vec<AssignmentUpdate>,
}
impl SyncResult {
    pub fn add(&mut self, name: &str, sync: CollectionSync) {
        self.outcomes.insert(name.into(), sync.outcome);
        self.mutations.extend(sync.mutations);
        self.assignment_updates.extend(sync.assignment_updates);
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

/// The version, hash and directory of the last `regular` saved.
type LastDirectory = (u64, Vec<u8>, Option<crate::auth::ChatAssignments>);
pub struct Synchronizer {
    store: Arc<dyn KeyStore>,
    keys: KeyProvider,
    downloader: BlobDownloader,
    transport: CollectionTransport,
    blocked: std::sync::Mutex<IndexSet<String>>,
    locks: std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    assignments: Arc<dyn AssignmentSource>,
    /// Upstream's `lastDirectory`: the last `regular` saved, for a store that
    /// keeps only the original three fields. Reused while the stored version
    /// and hash still match.
    last_directory: std::sync::Mutex<Option<LastDirectory>>,
    /// Told the key id a collection is blocked on (upstream master #3289,
    /// WAWebSyncdHandleMissingKeys), so it can be asked for.
    missing_key_listener: Option<MissingKeyListener>,
}
/// See [`Synchronizer::with_missing_key_listener`].
pub type MissingKeyListener = Arc<dyn Fn(String) + Send + Sync>;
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
            assignments: Arc::new(NoAssignmentSource),
            last_directory: Default::default(),
            missing_key_listener: None,
        }
    }
    /// Call `listener` with the key id each time a collection is blocked on
    /// a missing key (upstream master #3289 asks the phone for it). It runs
    /// under the collection's lock, so it must not wait on the sync.
    pub fn with_missing_key_listener(mut self, listener: MissingKeyListener) -> Self {
        self.missing_key_listener = Some(listener);
        self
    }
    /// The LID mappings and own contact chat assignments are read with.
    pub fn with_assignment_source(mut self, source: Arc<dyn AssignmentSource>) -> Self {
        self.assignments = source;
        self
    }
    pub fn assignment_source(&self) -> &dyn AssignmentSource {
        self.assignments.as_ref()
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
        let mut state = match value {
            Some(KeyValue::AppStateSyncVersion(state)) => state,
            _ => return Ok(new_lthash_state()),
        };
        if name == "regular" && state.chat_assignments.is_none() {
            let last = self
                .last_directory
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some((version, hash, directory)) = last.as_ref()
                && *version == state.version
                && *hash == state.hash
            {
                state.chat_assignments = directory.clone();
            }
        }
        Ok(state)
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
        if name == "regular" {
            *self
                .last_directory
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some((
                state.version,
                state.hash.clone(),
                state.chat_assignments.clone(),
            ));
        }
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
        self.sync_collection_ensuring(name, options, active, false)
            .await
    }
    /// Upstream's `readAssignments`: under the `regular` lock, the saved
    /// chat-assignment directory, or, for a store that synced `regular`
    /// before assignments were kept, one rebuilt from a snapshot. The
    /// directory is `None` when it could not be built (upstream's 409); the
    /// rebuild, if one ran, is returned for its actions and updates.
    pub async fn read_assignments(
        &self,
        options: &SyncOptions,
        active: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<(Option<crate::auth::ChatAssignments>, Option<CollectionSync>), Error> {
        let _lock = self.lock("regular").await;
        let saved = self.read_state("regular").await?;
        if let Some(directory) = saved.chat_assignments.filter(|d| d.complete) {
            return Ok((Some(directory), None));
        }
        let rebuilt = self
            .sync_collection_ensuring("regular", options, active, true)
            .await?;
        let directory = rebuilt
            .state
            .as_ref()
            .and_then(|state| state.chat_assignments.clone())
            .filter(|directory| directory.complete);
        Ok((directory, Some(rebuilt)))
    }
    /// [`Self::sync_collection`], and with `ensure_assignments` a `regular`
    /// whose chat-assignment directory is not complete is rebuilt from a
    /// snapshot first (upstream's `ensureAssignments`): from a blank state,
    /// with both MAC checks, saved only once its last page arrived and only if
    /// that is not behind the saved version. A rebuild that fails leaves the
    /// saved state and reports nothing.
    pub async fn sync_collection_ensuring(
        &self,
        name: &str,
        options: &SyncOptions,
        active: &(dyn Fn() -> bool + Send + Sync),
        ensure_assignments: bool,
    ) -> Result<CollectionSync, Error> {
        let saved = self.read_state(name).await?;
        let minimum = saved.version;
        let first = saved.version == 0;
        let complete_in = |state: &LtHashState| {
            state
                .chat_assignments
                .as_ref()
                .is_some_and(|directory| directory.complete)
        };
        let rebuild = ensure_assignments && !complete_in(&saved);
        let verify = if rebuild {
            Verification {
                snapshot: true,
                patch: true,
            }
        } else {
            Verification {
                snapshot: options.verify_snapshot,
                patch: options.verify_patch,
            }
        };
        let mut state = if rebuild {
            new_lthash_state()
        } else {
            saved.clone()
        };
        let source = self.assignments.clone();
        // The own contact, read when an assignment first needs it (upstream
        // reads its credentials there), so a sync without any waits for nothing.
        let mut me: Option<Option<crate::auth::Contact>> = None;
        // The directory lists everything once it was built from a snapshot
        // or a blank collection.
        let mut complete = state.version == 0 || complete_in(&state);
        let mut pending: Vec<AssignmentUpdate> = vec![];
        let mut replaced = false;
        let mut committed = false;
        // Upstream's `state === saved` for `regular`: no page saved yet.
        let mut unchanged = true;
        let mut mutations = MutationMap::new();
        let mut attempts = 0;
        let finish = |state: Option<LtHashState>,
                      last: Option<&LtHashState>,
                      mutations: MutationMap,
                      outcome: Outcome,
                      attempts: usize,
                      committed: bool,
                      pending: Vec<AssignmentUpdate>,
                      replaced: bool,
                      me: Option<Option<crate::auth::Contact>>| {
            let source = source.clone();
            let saved = &saved;
            let last = last.and_then(|s| s.chat_assignments.clone());
            async move {
                if rebuild && !committed {
                    return CollectionSync {
                        state,
                        mutations: MutationMap::new(),
                        outcome,
                        attempts,
                        assignment_updates: vec![],
                        first,
                    };
                }
                // Compare with the final directory, as pages after the
                // snapshot can restore what it lacks.
                let mut assignment_updates = if replaced {
                    let me = match me {
                        Some(me) => me,
                        None => source.me().await.ok().flatten(),
                    };
                    missing_after_snapshot(
                        saved.chat_assignments.as_ref(),
                        last.as_ref(),
                        &pending,
                        source.as_ref(),
                        me.as_ref(),
                    )
                    .await
                } else {
                    vec![]
                };
                assignment_updates.extend(pending);
                CollectionSync {
                    state,
                    mutations,
                    outcome,
                    attempts,
                    assignment_updates,
                    first,
                }
            }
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
                let snapshot = page.snapshot.is_some();
                let content = snapshot || !page.patches.is_empty();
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
                if name != "regular" {
                    if content {
                        self.save_state(name, &next.state).await?;
                        state = next.state;
                    }
                    return Ok(Some((more, next.mutations, vec![], false)));
                }
                // A rebuild must not replace a working session with a partial
                // or missing snapshot.
                if rebuild && !more && next.state.version < minimum {
                    return Err(Error::IncompleteSync);
                }
                // `regular` is saved after an empty page too, unless nothing
                // changed since a non-blank saved state was read.
                if !(rebuild || content || !unchanged || state.version == 0) {
                    return Ok(Some((more, next.mutations, vec![], false)));
                }
                if snapshot {
                    complete = true;
                }
                let me = match &me {
                    Some(me) => me.clone(),
                    None if next.assignments.is_empty() => None,
                    None => me.insert(source.me().await?).clone(),
                };
                let applied = apply_assignments(
                    if snapshot {
                        None
                    } else {
                        state.chat_assignments.as_ref()
                    },
                    &next.assignments,
                    source.as_ref(),
                    me.as_ref(),
                    next.historical_assignments,
                )
                .await?;
                if !active() {
                    return Ok(None);
                }
                let mut next_state = next.state;
                next_state.chat_assignments = Some(crate::auth::ChatAssignments {
                    complete: complete && !more,
                    agents: applied.agents,
                    chats: applied.chats,
                });
                // A normal sync saves every page. A rebuild keeps the old
                // session until its last page.
                if !rebuild || !more {
                    self.save_state(name, &next_state).await?;
                }
                state = next_state;
                unchanged = false;
                Ok(Some((more, next.mutations, applied.updates, snapshot)))
            }
            .await;
            match page {
                Ok(None) => break,
                Ok(Some((more, page, updates, snapshot))) => {
                    if snapshot {
                        // The snapshot covers every change since the sync started.
                        pending.clear();
                        replaced = true;
                    }
                    pending.extend(updates);
                    mutations.extend(page);
                    attempts = 0;
                    if !more {
                        self.blocked().shift_remove(name);
                        committed = true;
                        tracing::info!("synced {name} to v{}", state.version);
                        count(name, "ok");
                        return Ok(finish(
                            Some(state.clone()),
                            Some(&state),
                            mutations,
                            Outcome::Synced,
                            0,
                            committed,
                            pending,
                            replaced,
                            me,
                        )
                        .await);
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
                        if let (Error::MissingKey(id), Some(listener)) =
                            (&error, &self.missing_key_listener)
                        {
                            listener(id.clone());
                        }
                        Outcome::Blocked
                    } else {
                        count(name, "failed");
                        Outcome::Failed
                    };
                    return Ok(finish(
                        None,
                        Some(&state),
                        mutations,
                        outcome,
                        attempts,
                        committed,
                        pending,
                        replaced,
                        me,
                    )
                    .await);
                }
            }
        }
        Ok(finish(
            None,
            Some(&state),
            mutations,
            Outcome::Interrupted,
            attempts,
            committed,
            pending,
            replaced,
            me,
        )
        .await)
    }
}
/// What [`Synchronizer::read_nct_salt`] found.
#[derive(PartialEq, Eq)]
pub enum SaltLookup {
    /// The connection ended on the way; nothing is known.
    Interrupted,
    /// The snapshot and its pages were read; the salt they hold, empty when
    /// there is none (upstream's `Buffer.from(salt ?? [])`).
    Found(zeroize::Zeroizing<Vec<u8>>),
}
impl std::fmt::Debug for SaltLookup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Interrupted => f.write_str("Interrupted"),
            Self::Found(salt) => write!(f, "Found(empty: {})", salt.is_empty()),
        }
    }
}
impl Synchronizer {
    /// Upstream master #2438's `ensureNctSalt` read (`chats.ts:1929`): the
    /// `nct_salt_sync` value of a fresh `regular_high` snapshot and the
    /// patches after it, from a blank state. Nothing is saved or reported
    /// from it: no state, no actions, no retry and no blocked collection.
    /// The caller holds the collection's [`Self::lock`]. A missing key is
    /// [`Error::MissingKey`]; a snapshot that ends below the saved version is
    /// a 409.
    pub async fn read_nct_salt(
        &self,
        options: &SyncOptions,
        active: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<SaltLookup, Error> {
        const NAME: &str = "regular_high";
        let saved = self.read_state(NAME).await?.version;
        let verify = Verification {
            snapshot: options.verify_snapshot,
            patch: options.verify_patch,
        };
        let mut state = new_lthash_state();
        let mut salt: Option<Vec<u8>> = None;
        let mut more = true;
        while more {
            if !active() {
                return Ok(SaltLookup::Interrupted);
            }
            // Version 0 asks for the snapshot (`return_snapshot`), later pages not.
            let request = CollectionRequest {
                name: NAME.to_owned(),
                version: state.version,
                force_snapshot: false,
            };
            let page = (self.transport.0)(vec![request])
                .await?
                .shift_remove(NAME)
                .ok_or_else(|| Error::Transport {
                    message: "missing app-state collection in query response".into(),
                    status_code: Some(502),
                })?;
            more = page.has_more_patches;
            let minimum = state.version;
            let next = apply_page(
                NAME,
                page,
                &state,
                &self.keys,
                &self.downloader,
                verify,
                minimum,
            )
            .await?;
            if more && next.state.version <= state.version {
                return Err(Error::Transport {
                    message: "app-state pagination did not advance".into(),
                    status_code: Some(502),
                });
            }
            state = next.state;
            if let Some(change) = next.mutations.values().find(|m| {
                m.index.get(0).and_then(serde_json::Value::as_str) == Some("nct_salt_sync")
            }) {
                salt = if change.operation
                    == crate::proto::syncd_mutation::SyncdOperation::Remove as i32
                {
                    None
                } else {
                    change
                        .sync_action
                        .value
                        .as_ref()
                        .and_then(|a| a.nct_salt_sync_action.as_ref())
                        .and_then(|a| a.salt.clone())
                };
            }
        }
        if state.version < saved {
            return Err(Error::Transport {
                message: format!("Incomplete {NAME} snapshot"),
                status_code: Some(409),
            });
        }
        if !active() {
            return Ok(SaltLookup::Interrupted);
        }
        Ok(SaltLookup::Found(zeroize::Zeroizing::new(
            salt.unwrap_or_default(),
        )))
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
