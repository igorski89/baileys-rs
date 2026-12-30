//! Upstream master #3524 (`first-sync-settings.ts`): the chat settings of an
//! account's first sync wait here until their chat was emitted, as WhatsApp
//! Web does with orphan mutations (WAWebSyncdOrphan). Chats come in several
//! history parts, before and after the settings; in the event buffer a
//! setting was lost when its chat had already gone out, or came in a part
//! that nothing held back.
//!
//! Settings come in the order they were made, live ones too, because a
//! collection is synced and changed one at a time. Only messages can be
//! newer than a setting that comes after them.
//!
//! Upstream joins plain JavaScript objects, so this works on the JSON form of
//! a chat update: key presence is what counts, as in `'unreadCount' in x`.
use crate::app_state::ChatCondition;
use crate::messages::own::ChatUpdate;
use crate::proto_json::JsonField;
use serde_json::{Map, Value};
use std::collections::HashMap;

/// Chats beyond this many are not remembered; their settings are left to the
/// event buffer.
pub const MAX_CHATS: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Expected,
    There,
    Deleted,
}

#[derive(Debug, Clone, Copy)]
struct Known {
    state: State,
    last_received: f64,
    last_live: f64,
}

/// A waiting update: its JSON keys, and upstream's `conditional` beside them
/// (which `to_value` leaves out).
#[derive(Debug, Clone, Default)]
struct Setting {
    data: Map<String, Value>,
    condition: Option<ChatCondition>,
}

impl Setting {
    fn of(update: &ChatUpdate) -> Self {
        let Value::Object(data) = update.to_value() else {
            unreachable!("a chat update is an object")
        };
        Self {
            data,
            condition: update.conditional.clone(),
        }
    }
}

/// A chat known while settings still come: what a chat-history part,
/// a created group or a live message said about it.
#[derive(Debug, Clone, PartialEq)]
pub struct SeenChat {
    pub id: String,
    pub last_message_recv_timestamp: f64,
    pub ephemeral_setting_timestamp: f64,
}

#[derive(Debug)]
pub struct FirstSync {
    waiting: HashMap<String, Vec<Setting>>,
    /// Only needed while settings still come.
    chats: Option<HashMap<String, Known>>,
    max_chats: usize,
}

impl Default for FirstSync {
    fn default() -> Self {
        Self::new(MAX_CHATS)
    }
}

fn truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_f64().is_some_and(|n| n != 0.0 && !n.is_nan()),
        Some(Value::String(s)) => !s.is_empty(),
        Some(_) => true,
    }
}

/// Upstream's `toNumber` of a number or nothing.
fn to_number(value: Option<&Value>) -> f64 {
    value.and_then(Value::as_f64).unwrap_or(0.0)
}

/// Whether a setting is at least as new as the last messages of its chat.
fn is_due(setting: &Setting, last_received: f64, last_live: f64) -> bool {
    // every new message takes a chat out of the archive, but only a received
    // one makes it unread
    let last = if truthy(setting.data.get("archived")) {
        last_received.max(last_live)
    } else {
        last_received
    };
    setting.condition.as_ref().is_none_or(|condition| {
        condition.message_range.as_ref().is_none_or(|range| {
            range
                .last_message_timestamp
                .or(range.last_system_message_timestamp)
                .unwrap_or(0) as f64
                >= last
        })
    })
}

/// When a timer was set. Without a time of its own, the time of its message
/// is kept in `conversationTimestamp`.
fn timer_time(data: &Map<String, Value>) -> f64 {
    let time = data.get("ephemeralSettingTimestamp");
    to_number(if truthy(time) {
        time
    } else {
        data.get("conversationTimestamp")
    })
}

fn omit_old_timer(mut data: Map<String, Value>, newer_time: f64) -> Map<String, Value> {
    let time = timer_time(&data);
    if time != 0.0 && time < newer_time {
        for field in [
            "ephemeralExpiration",
            "ephemeralSettingTimestamp",
            "disappearingMode",
            "conversationTimestamp",
        ] {
            data.remove(field);
        }
    }
    data
}

/// Joins two updates, with the same rules for timers as the event buffer.
fn merge(old: Setting, added: Setting) -> Setting {
    let update = omit_old_timer(added.data, timer_time(&old.data));
    let timer = update.get("ephemeralExpiration");
    let time = update.get("ephemeralSettingTimestamp");
    // a changed timer without a time is another setting, so it doesn't get
    // the time and mode of the old one
    let other = timer.is_some()
        && !truthy(time)
        && to_number(timer) != to_number(old.data.get("ephemeralExpiration"));
    let mut data = old.data;
    if other {
        data.remove("ephemeralSettingTimestamp");
        data.remove("disappearingMode");
    }
    data.extend(update);
    Setting {
        data,
        condition: added.condition.or(old.condition),
    }
}

fn update_of(data: Map<String, Value>) -> Option<ChatUpdate> {
    match ChatUpdate::from_value(&Value::Object(data)) {
        Ok(update) => Some(update),
        Err(error) => {
            tracing::warn!(?error, "a waiting first-sync setting could not be read");
            None
        }
    }
}

impl FirstSync {
    pub fn new(max_chats: usize) -> Self {
        Self {
            waiting: HashMap::new(),
            chats: Some(HashMap::new()),
            max_chats,
        }
    }

    fn known(&self, id: &str) -> Option<Known> {
        self.chats.as_ref().and_then(|chats| chats.get(id)).copied()
    }

    fn remember(&mut self, id: &str, state: State, last_received: f64, last_live: f64) {
        let max_chats = self.max_chats;
        let Some(chats) = self.chats.as_mut() else {
            return;
        };
        let known = chats.get(id).copied();
        if known.is_none() && chats.len() >= max_chats {
            return;
        }
        chats.insert(
            id.to_owned(),
            Known {
                state: match known {
                    Some(known) if state == State::Expected => known.state,
                    _ => state,
                },
                last_received: known.map_or(0.0, |k| k.last_received).max(last_received),
                last_live: known.map_or(0.0, |k| k.last_live).max(last_live),
            },
        );
    }

    /// The chat updates of app-state changes, in place of the socket's
    /// emitter. Returns the `chats.update` events to send, in order.
    pub fn chat_updates(&mut self, updates: Vec<ChatUpdate>) -> Vec<Vec<ChatUpdate>> {
        let mut events = vec![];
        for update in updates {
            if update.conditional.is_some() {
                events.extend(self.add_setting(update));
            } else {
                self.add_live(&update);
                events.push(vec![update]);
            }
        }
        events
    }

    fn add_setting(&mut self, update: ChatUpdate) -> Option<Vec<ChatUpdate>> {
        let known = self.known(&update.id);
        let full = self
            .chats
            .as_ref()
            .is_some_and(|chats| chats.len() >= self.max_chats);
        if known.is_some_and(|k| k.state == State::Deleted) || (known.is_none() && full) {
            // only the buffer knows whether it holds or sends such a chat
            return Some(vec![update]);
        }
        let setting = Setting::of(&update);
        if let Some(known) = known
            && !is_due(&setting, known.last_received, known.last_live)
        {
            return None;
        }
        if known.is_some_and(|k| k.state == State::There) {
            return Some(vec![ChatUpdate {
                conditional: None,
                ..update
            }]);
        }
        self.remember(&update.id, State::Expected, 0.0, 0.0);
        self.waiting.entry(update.id).or_default().push(setting);
        None
    }

    /// Chats that were emitted. What waited for them is returned, to go out
    /// as one `chats.update`.
    pub fn add_chats(&mut self, chats: &[SeenChat]) -> Vec<ChatUpdate> {
        let mut updates = vec![];
        for chat in chats {
            // the buffer doesn't send a chat again that was deleted
            if self
                .known(&chat.id)
                .is_some_and(|k| k.state == State::Deleted)
            {
                continue;
            }
            let last_received = chat.last_message_recv_timestamp;
            self.remember(&chat.id, State::There, last_received, 0.0);
            let settings = self
                .waiting
                .remove(&chat.id)
                .unwrap_or_default()
                .into_iter()
                .filter(|setting| is_due(setting, last_received, 0.0));
            let Some(merged) = settings.reduce(merge) else {
                continue;
            };
            // the chat can have a newer timer than a live message before it
            let mut data = omit_old_timer(merged.data, chat.ephemeral_setting_timestamp);
            data.remove("conversationTimestamp");
            updates.extend(update_of(data));
        }
        updates
    }

    /// A live message or setting of a chat, after it was emitted.
    pub fn add_live(&mut self, update: &ChatUpdate) {
        let Value::Object(data) = update.to_value() else {
            return;
        };
        let id = &update.id;
        let last_live = to_number(data.get("conversationTimestamp"));
        let last_received = if truthy(data.get("unreadCount")) {
            last_live
        } else {
            0.0
        };
        if last_live != 0.0 {
            self.remember(id, State::Expected, last_received, last_live);
        }
        let Some(waiting) = self.waiting.remove(id) else {
            return;
        };
        let read = last_live == 0.0 && data.contains_key("unreadCount");
        let mut settings: Vec<Setting> = waiting
            .into_iter()
            .filter(|old| {
                is_due(old, last_received, last_live)
                    && !(read && old.data.contains_key("unreadCount"))
            })
            .collect();
        // the chat brings older values, so the live ones go out after it too,
        // as one entry
        let mut values = data.clone();
        for field in ["id", "unreadCount", "messages", "conversationTimestamp"] {
            values.remove(field);
        }
        if !values.is_empty() {
            if values.contains_key("ephemeralExpiration")
                && let Some(time) = data.get("conversationTimestamp")
            {
                values.insert("conversationTimestamp".into(), time.clone());
            }
            let live = if settings.last().is_some_and(|s| s.condition.is_some()) {
                None
            } else {
                settings.pop()
            };
            values.insert("id".into(), Value::String(id.clone()));
            settings.push(merge(
                live.unwrap_or_default(),
                Setting {
                    data: values,
                    condition: None,
                },
            ));
        }
        if !settings.is_empty() {
            self.waiting.insert(id.clone(), settings);
        }
    }

    /// Chats deleted by app state.
    pub fn delete<'a>(&mut self, ids: impl IntoIterator<Item = &'a str>) {
        for id in ids {
            self.remember(id, State::Deleted, 0.0, 0.0);
            self.waiting.remove(id);
        }
    }

    /// All settings have come. The ones that wait stay until their chat is
    /// there.
    pub fn finish(&mut self) {
        self.chats = None;
    }

    /// How many chats settings wait for (tests).
    pub fn waiting(&self) -> usize {
        self.waiting.len()
    }
}
