//! In-memory message retry state corresponding to upstream MessageRetryManager.
pub mod request;
use crate::proto;
use indexmap::IndexMap;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const RECENT_TTL: u64 = 300_000;
const RETRY_TTL: u64 = 900_000;
const RECREATE_TIMEOUT: u64 = 3_600_000;
/// Upstream 7.1.0 caps the retry counters and the session-recreation history (M12).
const MAX_TRACKED: usize = 10_000;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("retry state lock poisoned")]
    Poisoned,
    #[error("phone request scheduling requires a Tokio runtime")]
    NoRuntime,
}
#[derive(Debug, Clone, PartialEq)]
pub struct RecentMessage {
    pub message: proto::Message,
    pub timestamp: u64,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Statistics {
    pub total_retries: u64,
    pub successful_retries: u64,
    pub failed_retries: u64,
    pub media_retries: u64,
    pub session_recreations: u64,
    pub phone_requests: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Recreation {
    pub reason: String,
    pub recreate: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Reason {
    UnknownError = 0,
    SignalErrorNoSession = 1,
    SignalErrorInvalidKey = 2,
    SignalErrorInvalidKeyId = 3,
    SignalErrorInvalidMessage = 4,
    SignalErrorInvalidSignature = 5,
    SignalErrorFutureMessage = 6,
    SignalErrorBadMac = 7,
    SignalErrorInvalidSession = 8,
    SignalErrorInvalidMsgKey = 9,
    BadBroadcastEphemeralSetting = 10,
    UnknownCompanionNoPrekey = 11,
    AdvFailure = 12,
    StatusRevokeDelay = 13,
}
impl Reason {
    pub fn is_mac_error(self) -> bool {
        matches!(
            self,
            Self::SignalErrorInvalidMessage | Self::SignalErrorBadMac
        )
    }
    fn mac_name(self) -> &'static str {
        match self {
            Self::SignalErrorInvalidMessage => "SignalErrorInvalidMessage",
            Self::SignalErrorBadMac => "SignalErrorBadMac",
            _ => "",
        }
    }
}
/// Decimal JS parseInt semantics, including trailing text and unknown numeric codes.
pub fn parse_error_code(attribute: Option<&str>) -> Option<Reason> {
    let s = attribute?.trim_start_matches(|c: char| matches!(c, '\u{0009}'..='\u{000d}' | '\u{0020}' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}'));
    let (negative, s) = if let Some(s) = s.strip_prefix('-') {
        (true, s)
    } else {
        (false, s.strip_prefix('+').unwrap_or(s))
    };
    let mut digits = s.bytes().take_while(u8::is_ascii_digit).peekable();
    digits.peek()?;
    let value = digits.fold(0u8, |v, d| v.saturating_mul(10).saturating_add(d - b'0'));
    if negative && value != 0 {
        return Some(Reason::UnknownError);
    }
    Some(match value {
        1 => Reason::SignalErrorNoSession,
        2 => Reason::SignalErrorInvalidKey,
        3 => Reason::SignalErrorInvalidKeyId,
        4 => Reason::SignalErrorInvalidMessage,
        5 => Reason::SignalErrorInvalidSignature,
        6 => Reason::SignalErrorFutureMessage,
        7 => Reason::SignalErrorBadMac,
        8 => Reason::SignalErrorInvalidSession,
        9 => Reason::SignalErrorInvalidMsgKey,
        10 => Reason::BadBroadcastEphemeralSetting,
        11 => Reason::UnknownCompanionNoPrekey,
        12 => Reason::AdvFailure,
        13 => Reason::StatusRevokeDelay,
        _ => Reason::UnknownError,
    })
}
struct Entry<V> {
    value: V,
    start: u64,
}
struct Cache<V> {
    entries: IndexMap<String, Entry<V>>,
    ttl: u64,
    max: Option<usize>,
    sliding: bool,
}
impl<V: Clone> Cache<V> {
    fn new(ttl: u64, max: Option<usize>, sliding: bool) -> Self {
        Self {
            entries: IndexMap::new(),
            ttl,
            max,
            sliding,
        }
    }
    fn purge(&mut self, now: u64) -> Vec<String> {
        let expired: Vec<_> = self
            .entries
            .iter()
            .filter(|(_, e)| e.start != 0 && now.saturating_sub(e.start) > self.ttl)
            .map(|(k, _)| k.clone())
            .collect();
        for key in &expired {
            self.entries.shift_remove(key);
        }
        expired
    }
    fn set(&mut self, key: String, value: V, now: u64) -> Vec<String> {
        let mut removed = vec![];
        if self.entries.shift_remove(&key).is_some() {
            removed.push(key.clone());
        }
        self.entries.insert(key, Entry { value, start: now });
        if self.max.is_some_and(|max| self.entries.len() > max) {
            removed.push(self.entries.shift_remove_index(0).unwrap().0);
        }
        removed
    }
    fn get(&mut self, key: &str, now: u64) -> Option<V> {
        let mut entry = self.entries.shift_remove(key)?;
        if self.sliding {
            entry.start = now;
        }
        let value = entry.value.clone();
        self.entries.insert(key.to_owned(), entry);
        Some(value)
    }
}
struct Pending {
    generation: u64,
    task: tokio::task::AbortHandle,
}
impl Drop for Pending {
    fn drop(&mut self) {
        self.task.abort();
    }
}
struct State {
    recent: Cache<RecentMessage>,
    index: HashMap<String, String>,
    history: Cache<u64>,
    counts: Cache<u64>,
    base: Cache<Vec<u8>>,
    /// Chat and message IDs of group status sends (upstream 7.3.1's
    /// `groupStatusIds`, b98d672e), kept apart from `recent` so a resend
    /// after the cached message is gone is still marked.
    group_status: Cache<()>,
    /// Chat and message IDs of group history bundles sent to their
    /// receivers only (`Socket::send_group_history`), so their resends go
    /// as media, as the first send did.
    group_direct: Cache<()>,
    pending: HashMap<String, Pending>,
    generation: u64,
    statistics: Statistics,
}
impl State {
    fn dispose(&mut self, keys: Vec<String>) {
        for key in keys {
            if let Some((_, id)) = key.rsplit_once('\0') {
                self.index.remove(id);
            }
        }
    }
    fn purge(&mut self, now: u64) {
        let keys = self.recent.purge(now);
        self.dispose(keys);
        self.history.purge(now);
        self.counts.purge(now);
        self.base.purge(now);
        self.group_status.purge(now);
        self.group_direct.purge(now);
    }
    /// upstream's deleteRecentMessage; the cache's dispose drops the id's index
    /// entry even when it pointed to another chat's copy.
    fn delete_recent(&mut self, to: &str, id: &str) {
        let key = format!("{to}\0{id}");
        if self.recent.entries.shift_remove(&key).is_some() {
            self.dispose(vec![key.clone()]);
        }
        if self.index.get(id) == Some(&key) {
            self.index.remove(id);
        }
    }
    fn remove_recent(&mut self, id: &str) {
        if let Some(key) = self.index.remove(id) {
            self.recent.entries.shift_remove(&key);
            self.dispose(vec![key]);
        }
    }
}
struct Inner {
    state: Mutex<State>,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    max_retries: u64,
    /// Upstream master #3125: group messages and group-status markers kept
    /// in a [`GroupReconnectScope`] that outlives this manager's socket.
    group: Option<Arc<Mutex<GroupScopeState>>>,
    /// Set by [`Manager::clear`]: this socket reads the shared scope no
    /// more, but leaves it to the next one.
    cleared: std::sync::atomic::AtomicBool,
}
struct GroupScopeState {
    /// The pairing that uses the scope (its identity key).
    identity: Option<Vec<u8>>,
    messages: Cache<RecentMessage>,
    status: Cache<()>,
    direct: Cache<()>,
    /// Messages revoked meanwhile: no time limit, as a send of the previous
    /// socket can stay pending longer than any fixed one.
    revoked: indexmap::IndexSet<String>,
}
impl GroupScopeState {
    fn new() -> Self {
        Self {
            identity: None,
            messages: Cache::new(RECENT_TTL, Some(512), false),
            status: Cache::new(RETRY_TTL, Some(1024), false),
            direct: Cache::new(RETRY_TTL, Some(1024), false),
            revoked: Default::default(),
        }
    }
    fn purge(&mut self, now: u64) {
        self.messages.purge(now);
        self.status.purge(now);
        self.direct.purge(now);
    }
}
/// Upstream master #3125's `recentMessageCache.groupReconnectScope`: kept by
/// the caller and given to each socket of one linked account
/// (`Config::group_reconnect_scope`), it keeps the recent group messages and
/// group-status markers that answer retry receipts across reconnects. Direct
/// messages and retry counters stay per socket. A socket of another pairing
/// (another identity key) empties it first. Use one per account, and drop it
/// on a logout or re-pairing.
#[derive(Clone)]
pub struct GroupReconnectScope(Arc<Mutex<GroupScopeState>>);
impl Default for GroupReconnectScope {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(GroupScopeState::new())))
    }
}
impl GroupReconnectScope {
    pub fn new() -> Self {
        Self::default()
    }
}
impl std::fmt::Debug for GroupReconnectScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupReconnectScope")
            .finish_non_exhaustive()
    }
}
fn system_clock() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
fn is_group(to: &str) -> bool {
    to.ends_with("@g.us")
}
/// Cloneable shared state. Expired entries are purged on every operation; no background
/// cache timer is required. Phone callbacks are cancellable Tokio tasks.
#[derive(Clone)]
pub struct Manager(Arc<Inner>);
impl std::fmt::Debug for Manager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetryManager")
            .field("max_retries", &self.0.max_retries)
            .finish_non_exhaustive()
    }
}
impl Manager {
    pub fn new(max_retries: u64) -> Self {
        Self::with_clock(max_retries, system_clock)
    }
    /// Inject a millisecond clock, including for deterministic TTL/recreation tests.
    pub fn with_clock(max_retries: u64, clock: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
        Self::with_clock_and_scope(max_retries, clock, None)
    }
    /// A manager whose group messages live in `scope` (upstream master
    /// #3125). `identity` is the pairing's identity key: a scope another
    /// pairing used is emptied first.
    pub fn with_group_scope(
        max_retries: u64,
        scope: &GroupReconnectScope,
        identity: &[u8],
    ) -> Self {
        Self::with_clock_and_scope(max_retries, system_clock, Some((scope, identity)))
    }
    pub fn with_clock_and_scope(
        max_retries: u64,
        clock: impl Fn() -> u64 + Send + Sync + 'static,
        scope: Option<(&GroupReconnectScope, &[u8])>,
    ) -> Self {
        let group = scope.map(|(scope, identity)| {
            if let Ok(mut state) = scope.0.lock()
                && state.identity.as_deref() != Some(identity)
            {
                if state.identity.is_some() {
                    tracing::warn!(
                        "the group reconnect scope was used by another pairing, starting with an empty cache"
                    );
                }
                *state = GroupScopeState::new();
                state.identity = Some(identity.to_vec());
            }
            scope.0.clone()
        });
        Self(Arc::new(Inner {
            group,
            cleared: Default::default(),
            clock: Arc::new(clock),
            max_retries,
            state: Mutex::new(State {
                recent: Cache::new(RECENT_TTL, Some(512), false),
                index: HashMap::new(),
                // Bounded as upstream 7.1.0 (M12), so a stream of unique ids
                // can't grow them without limit.
                history: Cache::new(RECREATE_TIMEOUT * 2, Some(MAX_TRACKED), false),
                counts: Cache::new(RETRY_TTL, Some(MAX_TRACKED), true),
                base: Cache::new(RETRY_TTL, Some(1024), false),
                group_status: Cache::new(RETRY_TTL, Some(1024), false),
                group_direct: Cache::new(RETRY_TTL, Some(1024), false),
                pending: HashMap::new(),
                generation: 0,
                statistics: Default::default(),
            }),
        }))
    }
    fn work<T>(&self, f: impl FnOnce(&mut State, u64) -> T) -> Result<T, Error> {
        let now = (self.0.clock)();
        let mut state = self.0.state.lock().map_err(|_| Error::Poisoned)?;
        state.purge(now);
        Ok(f(&mut state, now))
    }
    /// The shared group scope, for a group chat, while this socket uses it.
    fn group<T>(
        &self,
        to: &str,
        f: impl FnOnce(&mut GroupScopeState, u64) -> T,
    ) -> Option<Result<T, Error>> {
        let scope = self.0.group.as_ref().filter(|_| is_group(to))?;
        let now = (self.0.clock)();
        Some(scope.lock().map_err(|_| Error::Poisoned).map(|mut state| {
            state.purge(now);
            f(&mut state, now)
        }))
    }
    fn cleared(&self) -> bool {
        self.0.cleared.load(std::sync::atomic::Ordering::Relaxed)
    }
    pub fn add_recent_message(
        &self,
        to: &str,
        id: &str,
        message: proto::Message,
    ) -> Result<(), Error> {
        if let Some(result) = self.group(to, |g, now| {
            let key = format!("{to}\0{id}");
            // A revoke on a later socket can finish before a delayed send
            // of the earlier one is recorded.
            if !g.revoked.contains(&key) {
                g.messages.set(
                    key,
                    RecentMessage {
                        message: message.clone(),
                        timestamp: now,
                    },
                    now,
                );
            }
        }) {
            return result;
        }
        self.work(|s, now| {
            let key = format!("{to}\0{id}");
            let removed = s.recent.set(
                key.clone(),
                RecentMessage {
                    message,
                    timestamp: now,
                },
                now,
            );
            s.dispose(removed);
            s.index.insert(id.to_owned(), key);
        })
    }
    /// Record that a message went to `to` as a group status (upstream
    /// 7.3.1's `addRecentMessage` with `groupStatus`), for 15 minutes, at
    /// most 1024 of them.
    pub fn mark_group_status(&self, to: &str, id: &str) -> Result<(), Error> {
        if let Some(result) = self.group(to, |g, now| {
            let key = format!("{to}\0{id}");
            if !g.revoked.contains(&key) {
                g.status.set(key, (), now);
            }
        }) {
            return result;
        }
        self.work(|s, now| {
            s.group_status.set(format!("{to}\0{id}"), (), now);
        })
    }
    /// Whether the message went to `to` as a group status (upstream 7.3.1's
    /// `isGroupStatusMessage`, keyed by chat and ID since b98d672e), even
    /// after its cached copy is gone.
    pub fn is_group_status_message(&self, to: &str, id: &str) -> Result<bool, Error> {
        let cleared = self.cleared();
        if let Some(result) = self.group(to, |g, _| {
            !cleared && g.status.entries.contains_key(&format!("{to}\0{id}"))
        }) {
            return result;
        }
        self.work(|s, _| s.group_status.entries.contains_key(&format!("{to}\0{id}")))
    }
    /// Record that a message went to `to` as a group direct send (a group
    /// history bundle), for 15 minutes, at most 1024 of them.
    pub fn mark_group_direct(&self, to: &str, id: &str) -> Result<(), Error> {
        if let Some(result) = self.group(to, |g, now| {
            let key = format!("{to}\0{id}");
            if !g.revoked.contains(&key) {
                g.direct.set(key, (), now);
            }
        }) {
            return result;
        }
        self.work(|s, now| {
            s.group_direct.set(format!("{to}\0{id}"), (), now);
        })
    }
    /// Whether the message went to `to` as a group direct send.
    pub fn is_group_direct_message(&self, to: &str, id: &str) -> Result<bool, Error> {
        let cleared = self.cleared();
        if let Some(result) = self.group(to, |g, _| {
            !cleared && g.direct.entries.contains_key(&format!("{to}\0{id}"))
        }) {
            return result;
        }
        self.work(|s, _| s.group_direct.entries.contains_key(&format!("{to}\0{id}")))
    }
    // Mirror mutation of the upstream cache's shared payload reference, keeping
    // the original timestamp, TTL, insertion order and ID index unchanged.
    pub(crate) fn update_recent_message(
        &self,
        to: &str,
        id: &str,
        message: proto::Message,
    ) -> Result<(), Error> {
        if let Some(result) = self.group(to, |g, _| {
            if let Some(entry) = g.messages.entries.get_mut(&format!("{to}\0{id}")) {
                entry.value.message = message.clone();
            }
        }) {
            return result;
        }
        self.work(|s, _| {
            if let Some(entry) = s.recent.entries.get_mut(&format!("{to}\0{id}")) {
                entry.value.message = message;
            }
        })
    }
    pub fn get_recent_message(&self, to: &str, id: &str) -> Result<Option<RecentMessage>, Error> {
        let cleared = self.cleared();
        if let Some(result) = self.group(to, |g, now| {
            if cleared {
                None
            } else {
                g.messages.get(&format!("{to}\0{id}"), now)
            }
        }) {
            return result;
        }
        self.work(|s, now| s.recent.get(&format!("{to}\0{id}"), now))
    }
    pub fn should_recreate_session(
        &self,
        jid: &str,
        has_session: bool,
        error: Option<Reason>,
    ) -> Result<Recreation, Error> {
        self.work(|s, now| {
            let reason = if !has_session {
                Some("we don't have a Signal session with them".to_owned())
            } else if let Some(error) = error.filter(|e| e.is_mac_error()) {
                tracing::warn!(
                    jid,
                    error_code = error.mac_name(),
                    "MAC error detected, forcing immediate session recreation"
                );
                Some(format!(
                    "MAC error (code {}: {}), immediate session recreation",
                    error as u8,
                    error.mac_name()
                ))
            } else if s
                .history
                .get(jid, now)
                .is_none_or(|prev| prev == 0 || now.saturating_sub(prev) > RECREATE_TIMEOUT)
            {
                Some("retry count > 1 and over an hour since last recreation".to_owned())
            } else {
                None
            };
            if let Some(reason) = reason {
                s.history.set(jid.into(), now, now);
                s.statistics.session_recreations += 1;
                Recreation {
                    reason,
                    recreate: true,
                }
            } else {
                Recreation {
                    reason: String::new(),
                    recreate: false,
                }
            }
        })
    }
    pub fn increment_retry_count(&self, id: &str) -> Result<u64, Error> {
        self.work(|s, now| {
            let count = s.counts.get(id, now).unwrap_or(0).saturating_add(1);
            s.counts.set(id.into(), count, now);
            s.statistics.total_retries += 1;
            count
        })
    }
    /// Checks the limit and increments in one step (upstream 7.1.0's
    /// `tryIncrement`): `(true, count)` when the attempt may go ahead and was
    /// counted, `(false, count)` when the message is at or past the limit.
    pub fn try_increment(&self, id: &str) -> Result<(bool, u64), Error> {
        let max = self.0.max_retries;
        self.work(|s, now| {
            let current = s.counts.get(id, now).unwrap_or(0);
            if current >= max {
                return (false, current);
            }
            let next = current.saturating_add(1);
            s.counts.set(id.into(), next, now);
            s.statistics.total_retries += 1;
            (true, next)
        })
    }
    pub fn get_retry_count(&self, id: &str) -> Result<u64, Error> {
        self.work(|s, now| s.counts.get(id, now).unwrap_or(0))
    }
    pub fn has_exceeded_max_retries(&self, id: &str) -> Result<bool, Error> {
        Ok(self.get_retry_count(id)? >= self.0.max_retries)
    }
    /// Raises the count to one kept elsewhere, e.g. from before a reconnect;
    /// never lowers it (upstream 7.2.2's `restoreRetryCount`).
    pub fn restore_retry_count(&self, id: &str, count: u64) -> Result<(), Error> {
        self.work(|s, now| {
            if count > s.counts.get(id, now).unwrap_or(0) {
                s.counts.set(id.into(), count, now);
            }
        })
    }
    /// Forgets one chat's copy of a message (upstream's `deleteRecentMessage`).
    pub fn delete_recent_message(&self, to: &str, id: &str) -> Result<(), Error> {
        if let Some(result) = self.group(to, |g, _| {
            let key = format!("{to}\0{id}");
            g.messages.entries.shift_remove(&key);
            g.status.entries.shift_remove(&key);
            g.direct.entries.shift_remove(&key);
            g.revoked.shift_remove(&key);
            g.revoked.insert(key);
            if g.revoked.len() > MAX_TRACKED {
                g.revoked.shift_remove_index(0);
            }
        }) {
            return result;
        }
        self.work(|s, _| s.delete_recent(to, id))
    }
    /// Upstream 7.2.3 (#3124): with the chat named, a group keeps the message, since
    /// its other devices may ask for the same resend; a 1:1 chat drops only its entry.
    pub fn mark_retry_success(&self, id: &str, destination: Option<&str>) -> Result<(), Error> {
        self.work(|s, _| {
            s.statistics.successful_retries += 1;
            s.counts.entries.shift_remove(id);
            s.pending.remove(id);
            match destination {
                None => s.remove_recent(id),
                Some(to) if to.ends_with("@g.us") => {}
                Some(to) => s.delete_recent(to, id),
            }
        })
    }
    /// [`Self::mark_retry_success`] keeping the sent message, so another
    /// device can still ask for it (upstream master #3651's `keep`).
    pub fn mark_retry_success_keeping(&self, id: &str) -> Result<(), Error> {
        self.work(|s, _| {
            s.statistics.successful_retries += 1;
            s.counts.entries.shift_remove(id);
            s.pending.remove(id);
        })
    }
    /// The counter stays until it expires, so another delivery of the same
    /// message does not start over (upstream 7.2.2, #3107). A pending phone
    /// request stays too: the phone can still have a message its sender no
    /// longer resends (upstream master #3301).
    pub fn mark_retry_failed(&self, id: &str) -> Result<(), Error> {
        self.work(|s, _| {
            s.statistics.failed_retries += 1;
            s.remove_recent(id);
        })
    }
    pub fn save_base_key(&self, address: &str, id: &str, key: &[u8]) -> Result<(), Error> {
        self.work(|s, now| {
            s.base.set(format!("{address}:{id}"), key.to_vec(), now);
        })
    }
    pub fn has_same_base_key(&self, address: &str, id: &str, key: &[u8]) -> Result<bool, Error> {
        self.work(|s, now| {
            s.base
                .get(&format!("{address}:{id}"), now)
                .is_some_and(|stored| stored == key)
        })
    }
    pub fn delete_base_key(&self, address: &str, id: &str) -> Result<(), Error> {
        self.work(|s, _| {
            s.base.entries.shift_remove(&format!("{address}:{id}"));
        })
    }
    pub fn statistics(&self) -> Result<Statistics, Error> {
        self.work(|s, _| s.statistics.clone())
    }
    /// Also stops this manager reading a shared group scope, which stays
    /// for the next socket.
    pub fn clear(&self) -> Result<(), Error> {
        self.0
            .cleared
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.work(|s, _| {
            s.recent.entries.clear();
            s.index.clear();
            s.history.entries.clear();
            s.counts.entries.clear();
            s.base.entries.clear();
            s.group_status.entries.clear();
            s.group_direct.entries.clear();
            s.pending.clear();
            s.statistics = Default::default();
        })
    }
    pub fn cancel_pending_phone_request(&self, id: &str) -> Result<(), Error> {
        self.work(|s, _| {
            s.pending.remove(id);
        })
    }
    /// Default delay is three seconds. Node clamps zero and delays beyond i32::MAX
    /// milliseconds to one millisecond; this API preserves that behavior.
    pub fn schedule_phone_request(
        &self,
        id: &str,
        callback: impl FnOnce() + Send + 'static,
        delay: Option<Duration>,
    ) -> Result<(), Error> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::NoRuntime)?;
        let mut state = self.0.state.lock().map_err(|_| Error::Poisoned)?;
        state.pending.remove(id);
        state.generation = state.generation.wrapping_add(1);
        let generation = state.generation;
        let id = id.to_owned();
        let task_id = id.clone();
        let inner = Arc::downgrade(&self.0);
        let ms = delay.unwrap_or(Duration::from_secs(3)).as_millis();
        let ms = if ms == 0 || ms > i32::MAX as u128 {
            1
        } else {
            ms as u64
        };
        let task = runtime.spawn(async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            let Some(inner) = inner.upgrade() else {
                return;
            };
            let fire = if let Ok(mut state) = inner.state.lock() {
                if state
                    .pending
                    .get(&task_id)
                    .is_some_and(|p| p.generation == generation)
                {
                    // Dropping this task's abort handle cannot interrupt synchronous callback work.
                    state.pending.remove(&task_id);
                    state.statistics.phone_requests += 1;
                    true
                } else {
                    false
                }
            } else {
                false
            };
            if fire {
                callback();
            }
        });
        state.pending.insert(
            id,
            Pending {
                generation,
                task: task.abort_handle(),
            },
        );
        Ok(())
    }
}
