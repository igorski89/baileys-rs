//! Source-compatible event consolidation over extensible JSON payloads.
//! Callers supply JSON payloads and drive a monotonic clock.
use indexmap::{IndexMap, IndexSet};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
pub type EventMap = IndexMap<String, Value>;
const EVENTS: [&str; 12] = [
    "messaging-history.set",
    "chats.upsert",
    "chats.update",
    "chats.delete",
    "contacts.upsert",
    "contacts.update",
    "messages.upsert",
    "messages.update",
    "messages.delete",
    "messages.reaction",
    "message-receipt.update",
    "groups.update",
];
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid event-buffer {0}")]
    Input(&'static str),
    #[error("event-buffer condition failed: {0}")]
    Condition(String),
}
type Predicate = dyn Fn(&Data) -> Result<Option<bool>, Error> + Send + Sync;
#[derive(Clone)]
pub struct Condition(Arc<Predicate>);
impl std::fmt::Debug for Condition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Condition(..)")
    }
}
impl Condition {
    pub fn new<F: Fn(&Data) -> Option<bool> + Send + Sync + 'static>(f: F) -> Self {
        Self::try_new(move |data| Ok(f(data)))
    }
    pub fn try_new<F: Fn(&Data) -> Result<Option<bool>, Error> + Send + Sync + 'static>(
        f: F,
    ) -> Self {
        Self(Arc::new(f))
    }
    pub fn chat(condition: crate::app_state::ChatCondition) -> Self {
        Self::new(move |data| {
            let chat = data
                .history_chats
                .get(&condition.id)
                .or_else(|| data.chat_upserts.get(&condition.id))?;
            Some(condition.message_range.as_ref().is_none_or(|range| {
                range
                    .last_message_timestamp
                    .or(range.last_system_message_timestamp)
                    .unwrap_or(0) as f64
                    >= chat
                        .get("lastMessageRecvTimestamp")
                        .filter(|v| truth(v))
                        .map(number)
                        .unwrap_or(0.0)
            }))
        })
    }
    pub fn evaluate(&self, data: &Data) -> Result<Option<bool>, Error> {
        (self.0)(data)
    }
}
#[derive(Debug, Clone)]
pub struct ChatUpdate {
    pub data: Value,
    pub condition: Option<Condition>,
}
#[derive(Debug, Clone)]
pub struct Batch {
    pub events: EventMap,
    pub chat_conditions: Vec<Option<Condition>>,
}
#[derive(Debug, Clone, Default)]
pub struct Data {
    pub history_chats: IndexMap<String, Value>,
    pub history_contacts: IndexMap<String, Value>,
    pub history_messages: IndexMap<String, Value>,
    pub history_metadata: EventMap,
    pub history_present: bool,
    /// Upstream master #3640 (`historyWithoutIsLatest`): the held history's
    /// sync chunks all came without `isLatest`, as the answers to a request
    /// for history do, so it goes out without `isLatest` rather than `false`.
    pub history_without_is_latest: bool,
    pub chat_upserts: IndexMap<String, Value>,
    pub chat_updates: IndexMap<String, ChatUpdate>,
    pub chat_deletes: IndexSet<String>,
    pub contact_upserts: IndexMap<String, Value>,
    pub contact_updates: IndexMap<String, Value>,
    pub message_upserts: IndexMap<String, Value>,
    pub message_updates: IndexMap<String, Value>,
    /// Upstream master 3398k (eb9f471f, `separateUpdates`): edits held while
    /// buffering, each as it came, in order. An edit names its own author and
    /// time, and merging it would replace the original content, so it goes
    /// out as its own `messages.update` entry, before the merged updates.
    pub separate_updates: Vec<Value>,
    pub message_deletes: IndexMap<String, Value>,
    pub message_reactions: IndexMap<String, Value>,
    pub message_receipts: IndexMap<String, Value>,
    pub group_updates: IndexMap<String, Value>,
}
#[derive(Debug, Clone, Copy)]
enum TimerKind {
    Auto,
    Pending,
    Single,
}
#[derive(Debug, Clone, Copy)]
struct Timer {
    id: u64,
    at: Duration,
    kind: TimerKind,
}
/// Updates, reactions and receipts merged into a buffered message, so a recovered
/// copy of it can keep them (upstream 7.2.3, #3156).
#[derive(Debug, Default)]
struct Absorbed {
    update: serde_json::Map<String, Value>,
    reactions: Vec<Value>,
    receipts: Vec<Value>,
    /// Upstream master #3520: a read took the message off the unread count,
    /// which must happen only once.
    off_count: bool,
    /// Upstream master #3562: the held message was kept from a copy that
    /// failed to decrypt, so whether it was counted or read is not known.
    kept: bool,
}
#[derive(Debug, Default)]
pub struct Buffer {
    failed_emissions: Vec<Batch>,
    data: Data,
    history_cache: IndexSet<String>,
    /// Initial-sync app state updates (pin, mute, archive, read) for chats history
    /// hasn't delivered yet: per chat in arrival order, kept across flushes, and
    /// applied on top of the chat once it arrives (upstream 7.2.3, #3152).
    pending_chat_updates: IndexMap<String, Vec<ChatUpdate>>,
    absorbed: IndexMap<String, Absorbed>,
    /// Recovered messages that replaced a buffered one, by key, until the flush.
    recovered: IndexMap<String, Value>,
    /// Upstream master #3520: the chats read while buffering, each with the
    /// keys of the messages counted after the read, until the flush.
    read_chats: IndexMap<String, IndexSet<String>>,
    /// `agent.update`, `chat-assignment.update` and `chats.clear` while
    /// buffering: single updates, each sent on its own after the flushed
    /// events, in order (upstream's `singleEvents`). Star changes after a held
    /// clear wait here too (upstream master #3291).
    assignments: Vec<Batch>,
    active: bool,
    count: usize,
    timers: Vec<Timer>,
    next_timer: u64,
    auto: Option<u64>,
    pending: Option<u64>,
}
impl Buffer {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn data(&self) -> &Data {
        &self.data
    }
    /// Outputs already emitted by upstream before a subsequent append error.
    /// Drain these when emit returns an error; successful calls return outputs directly.
    pub fn take_failed_emissions(&mut self) -> Vec<Batch> {
        std::mem::take(&mut self.failed_emissions)
    }
    pub fn is_buffering(&self) -> bool {
        self.active
    }
    pub fn buffer_count(&self) -> usize {
        self.count
    }
    fn timer(&mut self, at: Duration, kind: TimerKind) -> u64 {
        let id = self.next_timer;
        self.next_timer += 1;
        self.timers.push(Timer { id, at, kind });
        id
    }
    pub fn buffer(&mut self, now: Duration) {
        if !self.active {
            self.active = true;
            self.count = 0;
            self.auto = Some(self.timer(now + Duration::from_secs(30), TimerKind::Auto));
        }
        self.count += 1;
    }
    /// Corresponds to createBufferedFunction's success and finally handlers.
    /// The caller must finish on both success and error.
    pub fn finish_function(&mut self, now: Duration, success: bool) {
        if success && self.count == 1 {
            self.timer(now + Duration::from_millis(100), TimerKind::Single);
        }
        self.count = self.count.saturating_sub(1);
        if self.count == 0 && self.pending.is_none() {
            self.pending = Some(self.timer(now + Duration::from_millis(100), TimerKind::Pending));
        }
    }
    pub fn next_deadline(&self) -> Option<Duration> {
        self.timers.iter().map(|t| t.at).min()
    }
    /// Registration time of the next timer, for ordering socket lifecycle timers.
    pub fn next_timer_registration(&self) -> Option<Duration> {
        self.timers.iter().min_by_key(|t| (t.at, t.id)).map(|t| {
            t.at.saturating_sub(match t.kind {
                TimerKind::Auto => Duration::from_secs(30),
                TimerKind::Pending | TimerKind::Single => Duration::from_millis(100),
            })
        })
    }
    pub fn tick(&mut self, now: Duration) -> Vec<Batch> {
        let mut batches = vec![];
        while let Some((position, timer)) = self
            .timers
            .iter()
            .enumerate()
            .filter(|(_, t)| t.at <= now)
            .min_by_key(|(_, t)| (t.at, t.id))
            .map(|(i, t)| (i, *t))
        {
            self.timers.remove(position);
            let flush = match timer.kind {
                TimerKind::Auto => {
                    if self.active {
                        tracing::warn!("Buffer timeout reached, auto-flushing");
                    }
                    true
                }
                TimerKind::Pending => true,
                TimerKind::Single => self.active && self.count == 1,
            };
            if flush {
                let (_, out) = self.flush();
                batches.extend(out);
            }
        }
        batches
    }
    pub fn flush(&mut self) -> (bool, Vec<Batch>) {
        if !self.active {
            return (false, vec![]);
        }
        self.active = false;
        self.count = 0;
        let auto = self.auto.take();
        let pending = self.pending.take();
        self.timers
            .retain(|t| Some(t.id) != auto && Some(t.id) != pending);
        (true, self.send_held())
    }
    /// Upstream master's `sendHeld`: what is held goes out and the buffer is
    /// emptied; buffering goes on as it was.
    fn send_held(&mut self) -> Vec<Batch> {
        if self.history_cache.len() > 10000 {
            self.history_cache.clear();
        }
        // Upstream master #3520: a count above 0 adds to the one the app has,
        // so a read goes out on its own before the messages that came after it.
        let reads = self
            .read_chats
            .keys()
            .filter(|id| {
                self.data
                    .chat_updates
                    .get(*id)
                    .and_then(|u| u.data["unreadCount"].as_f64())
                    .is_some_and(|n| n > 0.0)
            })
            .map(|id| json!({"id": id, "unreadCount": 0}))
            .collect::<Vec<_>>();
        // Conditional chat updates wait in their own queue, which a flush keeps.
        let batch = consolidate(&self.data);
        self.data = Data::default();
        self.absorbed.clear();
        self.recovered.clear();
        self.read_chats.clear();
        let mut batches = vec![];
        if !reads.is_empty() {
            batches.push(single("chats.update", Value::Array(reads)));
        }
        if !batch.is_empty() {
            batches.push(Batch {
                events: batch,
                chat_conditions: vec![],
            });
        }
        batches.append(&mut self.assignments);
        batches
    }
    pub fn destroy(&mut self) {
        self.timers
            .retain(|t| !matches!(t.kind, TimerKind::Auto | TimerKind::Pending));
        self.auto = None;
        self.pending = None;
        self.history_cache.clear();
        self.pending_chat_updates.clear();
        self.failed_emissions.clear();
        self.data = Data::default();
        self.absorbed.clear();
        self.recovered.clear();
        self.read_chats.clear();
        self.assignments.clear();
        self.active = false;
        self.count = 0;
    }
    pub fn emit(&mut self, event: &str, payload: Value) -> Result<Vec<Batch>, Error> {
        if event == "messages.upsert" && truth(&payload["requestId"]) {
            return self.recovered_upsert(payload);
        }
        let mut output = vec![];
        if event == "messages.upsert"
            && let Some(first) = self.data.message_upserts.first().map(|(_, v)| v)
        {
            let kind = first.get("type");
            if kind != payload.get("type") {
                let messages = values(&self.data.message_upserts)
                    .into_iter()
                    .map(|v| v["message"].clone())
                    .collect::<Vec<_>>();
                output.push(single(
                    "messages.upsert",
                    json!({"messages":messages,"type":kind}),
                ));
                self.data.message_upserts.clear();
            }
        }
        // Upstream master #3291: a clear can keep starred messages, so a star
        // changed after it must not be delivered before it.
        let star_after_clear = event == "messages.update"
            && self
                .assignments
                .iter()
                .any(|held| held.events.iter().any(|(name, _)| name == "chats.clear"))
            && payload
                .as_array()
                .is_some_and(|updates| updates.iter().any(|u| u["update"]["starred"].is_boolean()));
        if self.active
            && (star_after_clear
                || matches!(
                    event,
                    "agent.update" | "chat-assignment.update" | "chats.clear"
                ))
        {
            self.assignments.push(single(event, payload));
            return Ok(output);
        }
        // Upstream master #3464 (`sendOtherHistory`): history of different
        // requests can't be joined, so what is held goes out first, as with a
        // flush. Imported history has no syncType and can join any other.
        if self.active
            && event == "messaging-history.set"
            && payload["syncType"].is_number()
            && self
                .data
                .history_metadata
                .get("syncType")
                .is_some_and(Value::is_number)
        {
            let session = |v: Option<&Value>| v.filter(|v| truth(v)).cloned();
            if session(self.data.history_metadata.get("peerDataRequestSessionId"))
                != session(payload.get("peerDataRequestSessionId"))
            {
                output.extend(self.send_held());
            }
        }
        if self.active && EVENTS.contains(&event) {
            if let Err(error) = self.append(event, payload) {
                self.failed_emissions.extend(output);
                return Err(error);
            }
        } else {
            output.push(single(event, payload));
        }
        Ok(output)
    }
    /// Messages the phone sent back for a request (placeholder resend) carry its
    /// `requestId`. They go out at once as their own event, so they keep it and
    /// never mix with buffered messages (upstream 7.2.3, #3156).
    fn recovered_upsert(&mut self, mut payload: Value) -> Result<Vec<Batch>, Error> {
        let messages = payload
            .get_mut("messages")
            .and_then(Value::as_array_mut)
            .ok_or(Error::Input("array"))?;
        for message in messages {
            let key = message_key(&message["key"])?;
            // What reached the buffered placeholder after it, not its content.
            let mut off_count = false;
            if let Some(absorbed) = self.absorbed.shift_remove(&key) {
                off_count = absorbed.off_count;
                apply_message_update(message, &Value::Object(absorbed.update))?;
                for reaction in &absorbed.reactions {
                    update_list(message, reaction, true)?;
                }
                for receipt in &absorbed.receipts {
                    update_list(message, receipt, false)?;
                }
            }
            // An update still waiting for the message (e.g. a revoke) is newer.
            if let Some(update) = self.data.message_updates.shift_remove(&key) {
                apply_message_update(message, &update["update"])?;
            }
            // The buffered placeholder is superseded. Its unread increment stays,
            // now for the recovered message, so a read of it must still undo
            // that, once (upstream master #3520).
            if self.data.message_upserts.shift_remove(&key).is_some() && !off_count {
                self.recovered.insert(key.clone(), message.clone());
            }
            self.data.history_messages.shift_remove(&key);
        }
        Ok(vec![single("messages.upsert", payload)])
    }
    fn absorbed(&mut self, key: &str) -> &mut Absorbed {
        self.absorbed.entry(key.to_owned()).or_default()
    }
    /// Upstream master #3275: an update merged into what reached a held message.
    fn merge_absorbed(&mut self, key: &str, update: &Value) -> Result<(), Error> {
        let absorbed = self.absorbed(key);
        let mut target = Value::Object(std::mem::take(&mut absorbed.update));
        let result = merge_pending_message_update(&mut target, update);
        if let Value::Object(map) = target {
            self.absorbed(key).update = map;
        }
        result
    }
    pub fn emit_chat_updates(&mut self, updates: Vec<ChatUpdate>) -> Result<Vec<Batch>, Error> {
        if !self.active {
            return Ok(vec![Batch {
                events: IndexMap::from([(
                    "chats.update".into(),
                    Value::Array(updates.iter().map(|u| u.data.clone()).collect()),
                )]),
                chat_conditions: updates.into_iter().map(|u| u.condition).collect(),
            }]);
        }
        for update in updates {
            self.chat_update(update)?;
        }
        Ok(vec![])
    }
    /// Project native socket chat updates while keeping conditions callable.
    pub fn emit_native_chat_updates(
        &mut self,
        updates: Vec<crate::messages::own::ChatUpdate>,
    ) -> Result<Vec<Batch>, Error> {
        use crate::proto_json::JsonField;
        self.emit_chat_updates(
            updates
                .into_iter()
                .map(|update| ChatUpdate {
                    data: update.to_value(),
                    condition: update.conditional.map(Condition::chat),
                })
                .collect(),
        )
    }
    fn chat_update(&mut self, mut update: ChatUpdate) -> Result<(), Error> {
        object(&update.data)?;
        let id = property(update.data.get("id"));
        let matches = update
            .condition
            .as_ref()
            .map_or(Ok(Some(true)), |c| c.evaluate(&self.data))?;
        match matches {
            Some(true) => {
                update.condition = None;
                object_mut(&mut update.data)?.remove("conditional");
                self.supersede_pending(&id, &update.data)?;
                // The chat has been updated, so a buffered delete of it is void
                // (upstream master #3527: only an applied update does that).
                self.data.chat_deletes.shift_remove(&id);
                self.note_read(&id, &update.data);
                if let Some(chat) = self
                    .data
                    .history_chats
                    .get_mut(&id)
                    .or_else(|| self.data.chat_upserts.get_mut(&id))
                {
                    let mut base = chat.clone();
                    if update.data.get("unreadCount").and_then(Value::as_f64) == Some(0.0) {
                        base["unreadCount"] = json!(0);
                    }
                    *chat = concat(base, update.data)?;
                } else {
                    let prior = self.data.chat_updates.get(&id).cloned();
                    update.condition = prior.as_ref().and_then(|u| u.condition.clone());
                    let mut prior = prior.map(|u| u.data).unwrap_or(json!({}));
                    if update.data.get("unreadCount").and_then(Value::as_f64) == Some(0.0) {
                        prior["unreadCount"] = json!(0);
                    }
                    update.data = concat(prior, update.data)?;
                    self.data.chat_updates.insert(id.clone(), update);
                }
            }
            // The condition is yet to be met: queued, so later updates for the
            // same chat don't replace it (upstream 7.2.3, #3152).
            None => self
                .pending_chat_updates
                .entry(id.clone())
                .or_default()
                .push(update),
            Some(false) => {}
        }
        Ok(())
    }
    /// Upstream master #3520's `applyChatUpdate` bookkeeping: a read (0) starts
    /// the chat's count again; messages counted after it are remembered, so a
    /// later read receipt only takes those off.
    fn note_read(&mut self, id: &str, update: &Value) {
        match update.get("unreadCount").and_then(Value::as_f64) {
            Some(0.0) => {
                self.read_chats.insert(id.to_owned(), IndexSet::new());
            }
            Some(n) if n > 0.0 => {
                if let Some(since) = self.read_chats.get_mut(id) {
                    for message in update["messages"].as_array().into_iter().flatten() {
                        if let Ok(key) = message_key(&message["message"]["key"]) {
                            since.insert(key);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    /// App state is the source of truth for a chat's settings, so its updates go on
    /// top of what history says about the chat: the queued initial-sync ones first,
    /// in arrival order, then the live ones (upstream 7.2.3, #3152).
    fn absorb(&mut self, id: &str, history: bool) -> Result<(), Error> {
        fn map(data: &mut Data, history: bool) -> &mut IndexMap<String, Value> {
            if history {
                &mut data.history_chats
            } else {
                &mut data.chat_upserts
            }
        }
        if let Some(pending) = self.pending_chat_updates.shift_remove(id) {
            let mut remaining = vec![];
            for mut update in pending {
                let matches = update
                    .condition
                    .as_ref()
                    .map_or(Ok(Some(true)), |c| c.evaluate(&self.data))?;
                match matches {
                    Some(true) => {
                        object_mut(&mut update.data)?.remove("conditional");
                        if let Some(chat) = map(&mut self.data, history).get_mut(id) {
                            *chat = concat(chat.clone(), update.data)?;
                            // Upstream master #3527: an applied update voids a delete.
                            self.data.chat_deletes.shift_remove(id);
                        }
                    }
                    Some(false) => {}
                    None => remaining.push(update),
                }
            }
            if !remaining.is_empty() {
                self.pending_chat_updates.insert(id.to_owned(), remaining);
            }
        }
        if let Some(update) = self.data.chat_updates.shift_remove(id)
            && let Some(chat) = map(&mut self.data, history).get_mut(id)
        {
            let mut update = update.data;
            // Upstream master #3520: the chat was read while buffering, so only
            // the messages after the read count.
            if self.read_chats.contains_key(id) {
                chat["unreadCount"] = json!(0);
            }
            // History may already have a newer last message than the buffered one.
            let older = truth(&update["conversationTimestamp"])
                && truth(&chat["conversationTimestamp"])
                && number(&update["conversationTimestamp"])
                    < number(&chat["conversationTimestamp"]);
            if older {
                let rest = object_mut(&mut update)?;
                rest.remove("messages");
                rest.remove("conversationTimestamp");
            }
            *chat = concat(chat.clone(), update)?;
        }
        Ok(())
    }
    /// A newer update for a chat is carried into its queued initial-sync updates,
    /// so the replay ends on the newest value rather than an older or history one.
    /// Only settings: the unread count adds up and the last message is handled when
    /// the chat arrives.
    fn supersede_pending(&mut self, id: &str, update: &Value) -> Result<(), Error> {
        let Some(pending) = self
            .pending_chat_updates
            .get_mut(id)
            .filter(|p| !p.is_empty())
        else {
            return Ok(());
        };
        for (field, value) in object(update)? {
            if matches!(
                field.as_str(),
                "id" | "unreadCount" | "messages" | "conversationTimestamp" | "conditional"
            ) {
                continue;
            }
            let last = pending.len() - 1;
            for (index, queued) in pending.iter_mut().enumerate() {
                let queued = object_mut(&mut queued.data)?;
                if index == last || queued.contains_key(field) {
                    queued.insert(field.clone(), value.clone());
                }
            }
        }
        Ok(())
    }
    fn append(&mut self, event: &str, payload: Value) -> Result<(), Error> {
        match event {
            "messaging-history.set" => {
                // Upstream master #3286: a recent-conversations snapshot is
                // asked for to get the current state, so chats and messages
                // from an earlier sync go out again.
                let recent_snapshot = payload.get("syncType").and_then(Value::as_f64) == Some(9.0);
                for chat in array(&payload["chats"])? {
                    object(chat)?;
                    let id = chat
                        .get("id")
                        .filter(|v| truth(v))
                        .map(|v| property(Some(v)))
                        .unwrap_or_default();
                    if let Some(existing) = self.data.history_chats.get_mut(&id) {
                        assign_field(
                            existing,
                            "endOfHistoryTransferType",
                            chat.get("endOfHistoryTransferType"),
                        )?;
                    } else if recent_snapshot || !self.history_cache.contains(&id) {
                        self.data.history_chats.insert(id.clone(), chat.clone());
                        self.history_cache.insert(id.clone());
                        self.absorb(&id, true)?;
                    }
                }
                for contact in array(&payload["contacts"])? {
                    let id = property(contact.get("id"));
                    if let Some(existing) = self.data.history_contacts.get_mut(&id) {
                        merge(existing, contact)?;
                    } else {
                        let cache = format!("c:{id}");
                        // Upstream master #3273: a username, LID or phone
                        // number is news too. (Its `trimUndefined` of a
                        // contact seen before has nothing to do here: an
                        // unset field is absent, not undefined.)
                        if !self.history_cache.contains(&cache)
                            || [
                                "notify",
                                "name",
                                "verifiedName",
                                "username",
                                "lid",
                                "phoneNumber",
                            ]
                            .iter()
                            .any(|k| truth(&contact[*k]))
                        {
                            self.data
                                .history_contacts
                                .insert(id.clone(), contact.clone());
                            self.history_cache.insert(cache);
                        }
                    }
                    // Upstream 7.3.0 (c15e85c8): a history contact is newer than an
                    // update buffered before it; the update goes underneath it.
                    if self.data.history_contacts.contains_key(&id)
                        && let Some(mut prior) = self.data.contact_updates.shift_remove(&id)
                    {
                        let history = &mut self.data.history_contacts[&id];
                        merge(&mut prior, history)?;
                        merge(history, &prior)?;
                    }
                }
                for message in array(&payload["messages"])? {
                    let id = message_key(&message["key"])?;
                    // one waiting in messages.upsert goes out there; a second
                    // copy would miss its later updates
                    let seen = if recent_snapshot {
                        self.data.message_upserts.contains_key(&id)
                    } else {
                        self.history_cache.contains(&id)
                    };
                    if !self.data.history_messages.contains_key(&id) && !seen {
                        self.data
                            .history_messages
                            .insert(id.clone(), message.clone());
                        self.history_cache.insert(id);
                    }
                }
                self.data.history_present = true;
                // Upstream master #3282: the chunks' LID-PN pairs, each once; a
                // repeated pair moves to the end, as a contact's last pair is
                // the current one.
                if let Some(pairs) = payload
                    .get("lidPnMappings")
                    .and_then(Value::as_array)
                    .filter(|pairs| !pairs.is_empty())
                {
                    let mut merged = IndexMap::<String, Value>::new();
                    let old = self.data.history_metadata.get("lidPnMappings");
                    for pair in old
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .chain(pairs)
                    {
                        let key =
                            format!("{}:{}", property(pair.get("lid")), property(pair.get("pn")));
                        merged.shift_remove(&key);
                        merged.insert(key, pair.clone());
                    }
                    self.data.history_metadata.insert(
                        "lidPnMappings".into(),
                        Value::Array(merged.into_values().collect()),
                    );
                }
                if let Some(past) = payload
                    .get("pastParticipants")
                    .and_then(Value::as_array)
                    .filter(|a| !a.is_empty())
                {
                    let old = self
                        .data
                        .history_metadata
                        .get("pastParticipants")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    let mut groups = IndexMap::<String, Value>::new();
                    for entry in old.iter().chain(past) {
                        object(entry)?;
                        let id = entry
                            .get("groupJid")
                            .filter(|v| !v.is_null())
                            .map(|v| property(Some(v)))
                            .unwrap_or_else(|| entry.to_string());
                        if let Some(existing) = groups.get_mut(&id) {
                            let participants = existing
                                .get_mut("pastParticipants")
                                .and_then(Value::as_array_mut)
                                .ok_or(Error::Input("past participants"))?;
                            let mut seen: IndexSet<_> =
                                participants.iter().map(participant_sig).collect();
                            if let Some(new) = entry["pastParticipants"].as_array() {
                                for p in new {
                                    if seen.insert(participant_sig(p)) {
                                        participants.push(p.clone());
                                    }
                                }
                            }
                        } else {
                            let mut entry = entry.clone();
                            entry["pastParticipants"] = entry
                                .get("pastParticipants")
                                .filter(|v| truth(v))
                                .cloned()
                                .unwrap_or(json!([]));
                            groups.insert(id, entry);
                        }
                    }
                    self.data.history_metadata.insert(
                        "pastParticipants".into(),
                        Value::Array(groups.into_values().collect()),
                    );
                }
                // Upstream 7.2.0 (#3033): a set without a syncType (an
                // imported group history bundle) leaves the sync state alone.
                let sync_chunk = payload.get("syncType").is_some_and(|v| !v.is_null());
                // Upstream master #3640: held history whose first sync chunk
                // came without `isLatest` goes out without it, until a chunk
                // brings one.
                if sync_chunk {
                    if payload.get("isLatest").is_some() {
                        self.data.history_without_is_latest = false;
                    } else if self
                        .data
                        .history_metadata
                        .get("syncType")
                        .is_none_or(Value::is_null)
                    {
                        self.data.history_without_is_latest = true;
                    }
                }
                for field in [
                    "syncType",
                    "progress",
                    "chunkOrder",
                    "peerDataRequestSessionId",
                ] {
                    if !sync_chunk {
                        break;
                    }
                    if let Some(value) = payload.get(field) {
                        self.data
                            .history_metadata
                            .insert(field.into(), value.clone());
                    } else {
                        self.data.history_metadata.shift_remove(field);
                    }
                }
                let latest = payload
                    .get("isLatest")
                    .filter(|v| truth(v))
                    .cloned()
                    .or_else(|| self.data.history_metadata.get("isLatest").cloned())
                    .unwrap_or(Value::Bool(false));
                self.data.history_metadata.insert("isLatest".into(), latest);
            }
            "chats.upsert" => {
                for chat in array(&payload)? {
                    object(chat)?;
                    let id = chat
                        .get("id")
                        .filter(|v| truth(v))
                        .map(|v| property(Some(v)))
                        .unwrap_or_default();
                    let history = !id.is_empty()
                        && !self.data.chat_upserts.contains_key(&id)
                        && self.data.history_chats.contains_key(&id);
                    let map = if history {
                        &mut self.data.history_chats
                    } else {
                        &mut self.data.chat_upserts
                    };
                    if let Some(prior) = map.get_mut(&id) {
                        *prior = concat(prior.clone(), chat.clone())?;
                    } else {
                        map.insert(id.clone(), chat.clone());
                    }
                    self.absorb(&id, history)?;
                    self.data.chat_deletes.shift_remove(&id);
                }
            }
            "chats.update" => {
                for update in array(&payload)? {
                    self.chat_update(ChatUpdate {
                        data: update.clone(),
                        condition: None,
                    })?;
                }
            }
            "chats.delete" => {
                for id in array(&payload)? {
                    let id = property(Some(id));
                    self.data.chat_deletes.insert(id.clone());
                    self.data.chat_updates.shift_remove(&id);
                    self.pending_chat_updates.shift_remove(&id);
                    self.read_chats.shift_remove(&id);
                    self.data.chat_upserts.shift_remove(&id);
                    self.data.history_chats.shift_remove(&id);
                }
            }
            "contacts.upsert" => {
                for contact in array(&payload)? {
                    object(contact)?;
                    let id = property(contact.get("id"));
                    if let Some(prior) = self
                        .data
                        .contact_upserts
                        .get_mut(&id)
                        .or_else(|| self.data.history_contacts.get_mut(&id))
                    {
                        merge(prior, contact)?;
                    } else {
                        self.data
                            .contact_upserts
                            .insert(id.clone(), contact.clone());
                    }
                    // Upstream 7.3.0 (c15e85c8): an earlier update is merged into the
                    // upsert, under the upsert's own fields, instead of being dropped.
                    if let Some(prior) = self.data.contact_updates.shift_remove(&id) {
                        let upsert = match self.data.contact_upserts.get_mut(&id) {
                            Some(upsert) => upsert,
                            None => self
                                .data
                                .history_contacts
                                .get_mut(&id)
                                .ok_or(Error::Input("contact upsert"))?,
                        };
                        merge(upsert, &prior)?;
                        merge(upsert, contact)?;
                    }
                }
            }
            "contacts.update" => {
                for update in array(&payload)? {
                    let id = property(update.get("id"));
                    if let Some(prior) = self
                        .data
                        .history_contacts
                        .get_mut(&id)
                        .or_else(|| self.data.contact_upserts.get_mut(&id))
                    {
                        merge(prior, update)?;
                    } else {
                        merge(
                            self.data.contact_updates.entry(id).or_insert(json!({})),
                            update,
                        )?;
                    }
                }
            }
            "messages.upsert" => {
                let kind = payload.get("type").cloned().unwrap_or(Value::Null);
                for original in array(&payload["messages"])? {
                    let mut message = original.clone();
                    let id = message_key(&message["key"])?;
                    let existing = self
                        .data
                        .message_upserts
                        .get(&id)
                        .map(|v| &v["message"])
                        .or_else(|| self.data.history_messages.get(&id));
                    // Upstream 7.2.4 (#3163): a revealed scheduled message carries its
                    // scheduled time, not the placeholder's, and keeps what happened to
                    // the placeholder meanwhile, such as a read status.
                    let scheduled_reveal = existing.is_some_and(scheduled_placeholder)
                        && !scheduled_placeholder(&message);
                    // Upstream master #3562: a copy that only says it couldn't
                    // be decrypted doesn't replace the readable one.
                    let kept = existing
                        .filter(|existing| !scheduled_reveal && failed_copy_of(existing, &message))
                        .cloned();
                    if let Some(existing) = &kept {
                        message = existing.clone();
                    }
                    if existing.is_some() {
                        self.absorbed(&id).kept = kept.is_some();
                    }
                    let existing = self
                        .data
                        .message_upserts
                        .get(&id)
                        .map(|v| &v["message"])
                        .or_else(|| self.data.history_messages.get(&id));
                    if let Some(existing) = existing.filter(|_| !scheduled_reveal) {
                        assign_field(
                            &mut message,
                            "messageTimestamp",
                            existing.get("messageTimestamp"),
                        )?;
                    }
                    if scheduled_reveal && let Some(absorbed) = self.absorbed.get(&id) {
                        let mut changes = absorbed.update.clone();
                        for field in ["message", "key", "messageTimestamp"] {
                            changes.remove(field);
                        }
                        apply_message_update(&mut message, &Value::Object(changes))?;
                    }
                    if let Some(update) = self.data.message_updates.shift_remove(&id) {
                        apply_message_update(&mut message, &update["update"])?;
                        self.merge_absorbed(&id, &update["update"])?;
                    }
                    if self.data.history_messages.contains_key(&id) {
                        self.data.history_messages.insert(id, message);
                    } else {
                        let kind = if kind == "notify"
                            || self
                                .data
                                .message_upserts
                                .get(&id)
                                .is_some_and(|v| v["type"] == "notify")
                        {
                            json!("notify")
                        } else {
                            kind.clone()
                        };
                        self.data
                            .message_upserts
                            .insert(id, json!({"message":message,"type":kind}));
                    }
                }
            }
            "messages.update" => {
                for update in array(&payload)? {
                    let key = &update["key"];
                    let id = message_key(key)?;
                    // Upstream master 3398k: an edit is kept apart, unless its
                    // message was deleted in this window already.
                    if truth(&update["update"]["message"]["editedMessage"]) {
                        if !self.data.message_deletes.contains_key(&id) {
                            self.data.separate_updates.push(update.clone());
                        }
                        continue;
                    }
                    let existing = self.data.history_messages.get_mut(&id).or_else(|| {
                        self.data
                            .message_upserts
                            .get_mut(&id)
                            .and_then(|v| v.get_mut("message"))
                    });
                    if let Some(existing) = existing {
                        apply_message_update(existing, &update["update"])?;
                        let message = existing.clone();
                        self.merge_absorbed(&id, &update["update"])?;
                        let changes = self.absorbed(&id);
                        if update["update"]["status"].as_f64() == Some(4.0)
                            && !truth(&key["fromMe"])
                            && !changes.kept
                            && !changes.off_count
                        {
                            let off = self.decrement(&message)?;
                            self.absorbed(&id).off_count = off;
                        }
                    } else {
                        // A recovered message's unread increment can be undone once.
                        if let Some(recovered) = self.recovered.get(&id).cloned()
                            && update["update"]["status"].as_f64() == Some(4.0)
                            && !truth(&key["fromMe"])
                            && self.decrement(&recovered)?
                        {
                            self.recovered.shift_remove(&id);
                        }
                        let prior = self
                            .data
                            .message_updates
                            .entry(id)
                            .or_insert_with(|| json!({"key":key,"update":{}}));
                        merge_pending_message_update(&mut prior["update"], &update["update"])?;
                    }
                }
            }
            "messages.delete" => {
                if let Some(keys) = payload.get("keys") {
                    for key in array(keys)? {
                        let id = message_key(key)?;
                        // Upstream master 3398k: a delete drops held edits of the key.
                        self.data
                            .separate_updates
                            .retain(|u| message_key(&u["key"]).is_ok_and(|k| k != id));
                        self.data
                            .message_deletes
                            .entry(id.clone())
                            .or_insert(key.clone());
                        self.data.message_upserts.shift_remove(&id);
                        self.data.message_updates.shift_remove(&id);
                        self.absorbed.shift_remove(&id);
                    }
                }
            }
            "messages.reaction" | "message-receipt.update" => {
                for entry in array(&payload)? {
                    let id = message_key(&entry["key"])?;
                    let reaction = event == "messages.reaction";
                    let field = if reaction { "reactions" } else { "userReceipt" };
                    let update = &entry[if reaction { "reaction" } else { "receipt" }];
                    let message = if self.data.message_upserts.contains_key(&id) {
                        let absorbed = self.absorbed(&id);
                        if reaction {
                            absorbed.reactions.push(update.clone());
                        } else {
                            absorbed.receipts.push(update.clone());
                        }
                        self.data
                            .message_upserts
                            .get_mut(&id)
                            .and_then(|message| message.get_mut("message"))
                            .ok_or(Error::Input("upsert message"))?
                    } else {
                        let map = if reaction {
                            &mut self.data.message_reactions
                        } else {
                            &mut self.data.message_receipts
                        };
                        map.entry(id)
                            .or_insert_with(|| json!({"key":entry["key"],field:[]}))
                    };
                    update_list(message, update, reaction)?;
                }
            }
            "groups.update" => {
                for group in array(&payload)? {
                    object(group)?;
                    let id = property(group.get("id"));
                    // Upstream 7.3.0 (22c28784, 10372404): later updates win, and the
                    // actor always comes from the latest one.
                    match self.data.group_updates.get_mut(&id) {
                        Some(existing) => {
                            let parts = (existing.get(GROUP_PARTS).is_some()
                                || group.get(GROUP_PARTS).is_some())
                            .then(|| [group_parts(existing), group_parts(group)].concat());
                            let target = object_mut(existing)?;
                            for field in ["author", "authorPn", "authorUsername"] {
                                target.remove(field);
                            }
                            merge(existing, group)?;
                            if let Some(parts) = parts {
                                existing[GROUP_PARTS] = Value::Array(parts);
                            }
                        }
                        None => {
                            self.data.group_updates.insert(id, group.clone());
                        }
                    }
                }
            }
            _ => return Err(Error::Input("unsupported buffered event")),
        }
        Ok(())
    }
    fn decrement(&mut self, message: &Value) -> Result<bool, Error> {
        let id = property(message["key"].get("remoteJid"));
        // Upstream master #3520: the read of the chat already took this message
        // off the count.
        let since_read = self.read_chats.get(&id);
        let key = message_key(&message["key"])?;
        if since_read.is_some_and(|since| !since.contains(&key)) {
            return Ok(false);
        }
        let read = since_read.is_some();
        let chat = self
            .data
            .chat_updates
            .get_mut(&id)
            .map(|v| &mut v.data)
            .or_else(|| self.data.chat_upserts.get_mut(&id));
        if let Some(chat) = chat
            && real(message)
            && !truth(&message["key"]["fromMe"])
            && !truth(&message["messageStubType"])
            && let Some(count) = chat["unreadCount"].as_f64().filter(|v| *v > 0.0)
        {
            if count == 1.0 && !read {
                object_mut(chat)?.remove("unreadCount");
            } else {
                chat["unreadCount"] = json!(count - 1.0);
            }
            return Ok(true);
        }
        Ok(false)
    }
}
/// Upstream's `hasContent` on a message's JSON: a truthy field beyond the
/// ones that only carry keys or context.
fn json_has_content(message: &Value) -> bool {
    const WITHOUT_CONTENT: [&str; 6] = [
        "senderKeyDistributionMessage",
        "fastRatchetKeySenderKeyDistributionMessage",
        "groupRootKeyShare",
        "rootSecretDistributeMessage",
        "messageContextInfo",
        "statusLinkPreviewMetadata",
    ];
    message.as_object().is_some_and(|fields| {
        fields
            .iter()
            .any(|(k, v)| truth(v) && !WITHOUT_CONTENT.contains(&k.as_str()))
    })
}
/// Upstream master #3562's `isFailedCopyOf`: `copy` only says the message
/// couldn't be decrypted, while the held one was read or revoked.
fn failed_copy_of(held: &Value, copy: &Value) -> bool {
    let key = &copy["key"];
    let chat = key["remoteJid"].as_str().unwrap_or("");
    let has_senders = chat.ends_with("@g.us") || chat.ends_with("@broadcast");
    let error = copy["messageStubParameters"][0].as_str().unwrap_or("");
    copy["messageStubType"].as_f64() == Some(2.0)
        && !error.is_empty()
        && error != crate::messages::incoming::NO_MESSAGE
        && !truth(&key["isViewOnce"])
        && !json_has_content(&copy["message"])
        && (json_has_content(&held["message"]) || held["messageStubType"].as_f64() == Some(1.0))
        && (!has_senders || held["key"]["participant"] == key["participant"])
}
fn single(event: &str, data: Value) -> Batch {
    Batch {
        events: IndexMap::from([(event.into(), data)]),
        chat_conditions: vec![],
    }
}
fn object(v: &Value) -> Result<&serde_json::Map<String, Value>, Error> {
    v.as_object().ok_or(Error::Input("object payload"))
}
fn object_mut(v: &mut Value) -> Result<&mut serde_json::Map<String, Value>, Error> {
    v.as_object_mut().ok_or(Error::Input("object payload"))
}
fn array(v: &Value) -> Result<&Vec<Value>, Error> {
    v.as_array().ok_or(Error::Input("array payload"))
}
/// A message still holding a scheduled message's encrypted placeholder.
fn scheduled_placeholder(message: &Value) -> bool {
    message
        .get("message")
        .and_then(|m| m.get("conditionalRevealMessage"))
        .is_some_and(|c| !c.is_null())
}
/// The key under which the socket keeps a buffered group effect's native event
/// in its `groups.update` payload. Merged updates keep all of them, in order,
/// as a list; a part without one is kept as `{"plain": update}`.
pub const GROUP_PARTS: &str = "__baileysGroupEffect";
/// The parts of one buffered `groups.update` entry.
fn group_parts(value: &Value) -> Vec<Value> {
    match value.get(GROUP_PARTS) {
        Some(Value::Array(parts)) => parts.clone(),
        Some(effect) => vec![json!({ "effect": effect })],
        None => vec![json!({ "plain": value })],
    }
}
/// Upstream master #3275's `applyMessageUpdate`: the fields of an update go on
/// the message, but its votes and event responses are merged per voter.
fn apply_message_update(target: &mut Value, update: &Value) -> Result<(), Error> {
    let mut rest = object(update)?.clone();
    let votes = rest.remove("pollUpdates");
    let responses = rest.remove("eventResponses");
    object_mut(target)?.extend(rest);
    for vote in votes
        .as_ref()
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        update_with_poll_update(target, vote)?;
    }
    for response in responses
        .as_ref()
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        update_with_event_response(target, response)?;
    }
    Ok(())
}
/// Upstream master #3275's `mergePendingMessageUpdate`: an update merged into
/// another still waiting for its message. Unlike on the message, an empty vote
/// stays, as it is how the listener learns the vote was taken back.
fn merge_pending_message_update(target: &mut Value, update: &Value) -> Result<(), Error> {
    let mut rest = update.clone();
    let votes = object_mut(&mut rest)?.remove("pollUpdates");
    apply_message_update(target, &rest)?;
    for vote in votes
        .as_ref()
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let voter = author(&vote["pollUpdateMessageKey"])?;
        let mut others = vec![];
        let mut previous = None;
        for other in target["pollUpdates"].as_array().into_iter().flatten() {
            if author(&other["pollUpdateMessageKey"])? == voter {
                previous.get_or_insert(other.clone());
            } else {
                others.push(other.clone());
            }
        }
        let time = |v: Option<&Value>| v.map_or(0.0, |v| long_number(v).unwrap_or(0.0));
        if truth(&vote["senderTimestampMs"])
            && time(previous.as_ref().map(|p| &p["senderTimestampMs"]))
                > time(Some(&vote["senderTimestampMs"]))
        {
            continue;
        }
        others.push(vote.clone());
        target["pollUpdates"] = Value::Array(others);
    }
    Ok(())
}
/// A time that may be a JSON number, a numeric string or protobufjs's Long
/// (`{low, high, unsigned}`); `None` when absent or null.
fn long_number(v: &Value) -> Option<f64> {
    match v {
        Value::Null => None,
        Value::Object(long) if long.contains_key("low") => {
            let low = long["low"].as_i64().unwrap_or(0) as u32 as f64;
            let high = long["high"].as_i64().unwrap_or(0);
            let high = if truth(&long["unsigned"]) {
                high as u32 as f64
            } else {
                high as i32 as f64
            };
            Some(high * 4_294_967_296.0 + low)
        }
        other => Some(number(other)),
    }
}
/// Upstream's `updateMessageWithPollUpdate` on JSON, with master #3275's order.
fn update_with_poll_update(message: &mut Value, update: &Value) -> Result<(), Error> {
    let voter = author(&update["pollUpdateMessageKey"])?;
    let mut others = vec![];
    let mut existing = None;
    for stored in message["pollUpdates"].as_array().into_iter().flatten() {
        if author(&stored["pollUpdateMessageKey"])? == voter {
            existing.get_or_insert(stored.clone());
        } else {
            others.push(stored.clone());
        }
    }
    let old = existing
        .as_ref()
        .and_then(|e| e.get("senderTimestampMs"))
        .and_then(long_number);
    let new = update.get("senderTimestampMs").and_then(long_number);
    if let (Some(old), Some(new)) = (old, new)
        && old > new
    {
        return Ok(());
    }
    if update["vote"]["selectedOptions"]
        .as_array()
        .is_some_and(|options| !options.is_empty())
    {
        others.push(update.clone());
    }
    message["pollUpdates"] = Value::Array(others);
    Ok(())
}
/// The time of an event response entry, as master #3275 reads it.
fn event_response_ms(entry: &Value) -> Option<f64> {
    ["senderTimestampMs"]
        .iter()
        .map(|f| entry.get(*f))
        .chain([
            entry.get("response").and_then(|r| r.get("timestampMs")),
            entry
                .get("eventResponseMessage")
                .and_then(|r| r.get("timestampMs")),
            entry.get("timestampMs"),
        ])
        .flatten()
        .find(|v| !v.is_null())
        .and_then(long_number)
}
/// Upstream's `updateMessageWithEventResponse` on JSON, with master #3275's order.
fn update_with_event_response(message: &mut Value, update: &Value) -> Result<(), Error> {
    let voter = author(&update["eventResponseMessageKey"])?;
    let mut others = vec![];
    let mut existing = None;
    for stored in message["eventResponses"].as_array().into_iter().flatten() {
        if author(&stored["eventResponseMessageKey"])? == voter {
            existing.get_or_insert(stored.clone());
        } else {
            others.push(stored.clone());
        }
    }
    if let (Some(old), Some(new)) = (
        existing.as_ref().and_then(event_response_ms),
        event_response_ms(update),
    ) && old > new
    {
        return Ok(());
    }
    others.push(update.clone());
    message["eventResponses"] = Value::Array(others);
    Ok(())
}
fn merge(a: &mut Value, b: &Value) -> Result<(), Error> {
    let source = object(b)?.clone();
    object_mut(a)?.extend(source);
    Ok(())
}
fn assign_field(a: &mut Value, key: &str, value: Option<&Value>) -> Result<(), Error> {
    let target = object_mut(a)?;
    if let Some(v) = value {
        target.insert(key.into(), v.clone());
    } else {
        target.remove(key);
    }
    Ok(())
}
fn concat(mut a: Value, mut b: Value) -> Result<Value, Error> {
    if b.get("unreadCount") == Some(&Value::Null)
        && a["unreadCount"].as_f64().is_some_and(|v| v < 0.0)
    {
        object_mut(&mut a)?.remove("unreadCount");
        object_mut(&mut b)?.remove("unreadCount");
    }
    if let (Some(x), Some(y)) = (a["unreadCount"].as_f64(), b["unreadCount"].as_f64())
        && y >= 0.0
    {
        b["unreadCount"] = json!(y.max(0.0) + x.max(0.0));
    }
    merge(&mut a, &b)?;
    Ok(a)
}
fn truth(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(v) => *v,
        Value::Number(v) => v.as_f64().is_some_and(|v| v != 0.0),
        Value::String(v) => !v.is_empty(),
        _ => true,
    }
}
fn number(v: &Value) -> f64 {
    match v {
        Value::Null => 0.0,
        Value::Bool(v) => {
            if *v {
                1.0
            } else {
                0.0
            }
        }
        Value::Number(v) => v.as_f64().unwrap_or(f64::NAN),
        Value::String(v) => crate::privacy::number(v),
        _ => crate::privacy::number(&property(Some(v))),
    }
}
fn property(v: Option<&Value>) -> String {
    match v {
        None => "undefined".into(),
        Some(Value::Null) => "null".into(),
        Some(Value::String(v)) => v.clone(),
        Some(Value::Array(v)) => v
            .iter()
            .map(|v| {
                if v.is_null() {
                    String::new()
                } else {
                    property(Some(v))
                }
            })
            .collect::<Vec<_>>()
            .join(","),
        Some(Value::Object(_)) => "[object Object]".into(),
        Some(v) => v.to_string(),
    }
}
fn message_key(key: &Value) -> Result<String, Error> {
    object(key)?;
    Ok(format!(
        "{},{},{}",
        property(key.get("remoteJid")),
        property(key.get("id")),
        if truth(&key["fromMe"]) { "1" } else { "0" }
    ))
}
fn participant_sig(p: &Value) -> String {
    ["userJid", "leaveTs", "leaveReason"]
        .iter()
        .map(|k| {
            p.get(*k)
                .filter(|v| truth(v))
                .map(|v| property(Some(v)))
                .unwrap_or_default()
        })
        .collect::<Vec<_>>()
        .join(":")
}
fn values(map: &IndexMap<String, Value>) -> Vec<Value> {
    let mut indexed = map.iter().enumerate().collect::<Vec<_>>();
    indexed.sort_by_key(|(i, (key, _))| {
        key.parse::<u32>()
            .ok()
            .filter(|v| *v != u32::MAX && v.to_string() == **key)
            .map(|v| (0, u64::from(v)))
            .unwrap_or((1, *i as u64))
    });
    indexed.into_iter().map(|(_, (_, v))| v.clone()).collect()
}
fn real(message: &Value) -> bool {
    let absent = Value::Null;
    let mut content = &message["message"];
    for _ in 0..5 {
        let next = [
            "ephemeralMessage",
            "viewOnceMessage",
            "documentWithCaptionMessage",
            "viewOnceMessageV2",
            "viewOnceMessageV2Extension",
            "editedMessage",
            "associatedChildMessage",
            "groupStatusMessage",
            "groupStatusMessageV2",
        ]
        .iter()
        .find_map(|k| content.get(*k).filter(|v| truth(v)));
        if let Some(v) = next {
            content = v.get("message").unwrap_or(&absent)
        } else {
            break;
        }
    }
    content.as_object().is_some_and(|o| {
        o.keys().any(|k| {
            k == "conversation" || k.contains("Message") && k != "senderKeyDistributionMessage"
        }) && !truth(&content["protocolMessage"])
            && !truth(&content["reactionMessage"])
            && !truth(&content["pollUpdateMessage"])
    })
}
fn author(key: &Value) -> Result<String, Error> {
    let value = if truth(&key["fromMe"]) {
        return Ok("me".into());
    } else {
        key.get("participantAlt")
            .filter(|v| truth(v))
            .or_else(|| key.get("remoteJidAlt").filter(|v| truth(v)))
            .or_else(|| key.get("participant").filter(|v| truth(v)))
            .or_else(|| key.get("remoteJid"))
    };
    Ok(value
        .filter(|v| truth(v))
        .map(|v| property(Some(v)))
        .unwrap_or_default())
}
fn update_list(message: &mut Value, update: &Value, reaction: bool) -> Result<(), Error> {
    object(update)?;
    let field = if reaction { "reactions" } else { "userReceipt" };
    if !message.get(field).is_some_and(truth) {
        message[field] = json!([]);
    }
    if reaction {
        let id = author(&update["key"])?;
        let prior = array(&message[field])?
            .iter()
            .filter_map(|r| match author(&r["key"]) {
                Ok(author) if author != id => Some(Ok(r.clone())),
                Ok(_) => None,
                Err(e) => Some(Err(e)),
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let mut reaction = update.clone();
        if !truth(&reaction["text"]) {
            reaction["text"] = json!("");
        }
        let mut prior = prior;
        prior.push(reaction);
        message[field] = Value::Array(prior);
    } else {
        let list = message[field]
            .as_array_mut()
            .ok_or(Error::Input("receipt array"))?;
        if let Some(prior) = list
            .iter_mut()
            .find(|r| r.get("userJid") == update.get("userJid"))
        {
            merge(prior, update)?;
        } else {
            list.push(update.clone());
        }
    }
    Ok(())
}
fn consolidate(data: &Data) -> EventMap {
    let mut events = EventMap::new();
    if data.history_present {
        let mut history = json!({"chats":values(&data.history_chats),"messages":values(&data.history_messages),"contacts":values(&data.history_contacts)});
        object_mut(&mut history).unwrap().extend(
            data.history_metadata
                .iter()
                .filter(|(k, _)| !(data.history_without_is_latest && k.as_str() == "isLatest"))
                .map(|(k, v)| (k.clone(), v.clone())),
        );
        events.insert("messaging-history.set".into(), history);
    }
    if !data.chat_upserts.is_empty() {
        events.insert(
            "chats.upsert".into(),
            Value::Array(values(&data.chat_upserts)),
        );
    }
    if !data.chat_updates.is_empty() {
        let map = data
            .chat_updates
            .iter()
            .map(|(k, u)| (k.clone(), u.data.clone()))
            .collect();
        events.insert("chats.update".into(), Value::Array(values(&map)));
    }
    if !data.chat_deletes.is_empty() {
        events.insert("chats.delete".into(), json!(data.chat_deletes));
    }
    if !data.message_upserts.is_empty() {
        let list = values(&data.message_upserts);
        events.insert("messages.upsert".into(),json!({"messages":list.iter().map(|v|&v["message"]).collect::<Vec<_>>(),"type":list[0]["type"]}));
    }
    if !data.separate_updates.is_empty() || !data.message_updates.is_empty() {
        // Upstream master 3398k: held edits first, then the merged updates.
        let mut list = data.separate_updates.clone();
        list.extend(values(&data.message_updates));
        events.insert("messages.update".into(), Value::Array(list));
    }
    if !data.message_deletes.is_empty() {
        events.insert(
            "messages.delete".into(),
            json!({"keys":values(&data.message_deletes)}),
        );
    }
    for (name, map, field, item) in [
        (
            "messages.reaction",
            &data.message_reactions,
            "reactions",
            "reaction",
        ),
        (
            "message-receipt.update",
            &data.message_receipts,
            "userReceipt",
            "receipt",
        ),
    ] {
        let list = values(map)
            .iter()
            .flat_map(|v| {
                v[field]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|r| json!({"key":v["key"],item:r}))
            })
            .collect::<Vec<_>>();
        if !list.is_empty() {
            events.insert(name.into(), Value::Array(list));
        }
    }
    for (name, map) in [
        ("contacts.upsert", &data.contact_upserts),
        ("contacts.update", &data.contact_updates),
        ("groups.update", &data.group_updates),
    ] {
        if !map.is_empty() {
            events.insert(name.into(), Value::Array(values(map)));
        }
    }
    events
}
