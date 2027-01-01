use super::{ChatMutation, Error};
use crate::{
    auth::{AccountSettings, Contact},
    messages::own::ChatUpdate,
    proto,
};
use proto::sync_action_value as action;

#[derive(Debug, Clone, PartialEq)]
pub struct ChatCondition {
    pub id: String,
    pub message_range: Option<action::SyncActionMessageRange>,
}
impl ChatCondition {
    /// None is the source's undefined result: the chat has not arrived yet.
    /// History chats take precedence over chat upserts, including absent timestamps.
    pub fn evaluate(
        &self,
        history_chat: Option<Option<i64>>,
        chat_upsert: Option<Option<i64>>,
    ) -> Option<bool> {
        let timestamp = history_chat.or(chat_upsert)?;
        Some(self.message_range.as_ref().is_none_or(|range| {
            // An explicitly encoded zero is a truthy protobuf Long in JS.
            let last = range
                .last_message_timestamp
                .or(range.last_system_message_timestamp)
                .unwrap_or(0) as f64;
            last >= timestamp.unwrap_or(0) as f64
        }))
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct StarUpdate {
    pub key: proto::MessageKey,
    pub starred: bool,
}
#[derive(Debug, Clone, PartialEq)]
pub struct LabelEdit {
    pub id: Option<String>,
    pub name: Option<String>,
    pub color: Option<i32>,
    pub deleted: Option<bool>,
    pub predefined_id: Option<String>,
    /// The kind of list (`LabelEditAction.ListType`: a custom label, favorites,
    /// unread, ...), as the raw enum value (upstream 7.3.0, 2c996f41).
    pub list_type: Option<i32>,
    /// Whether the list is turned on.
    pub is_active: Option<bool>,
    /// Whether WhatsApp manages the label, so it can't be edited.
    pub is_immutable: Option<bool>,
    /// The label's position in the list order.
    pub order_index: Option<i32>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct LabelAssociation {
    pub add: bool,
    pub is_chat: bool,
    pub chat_id: Option<String>,
    pub label_id: Option<String>,
    pub message_id: Option<String>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct ChatLock {
    pub id: Option<String>,
    pub locked: bool,
}
/// A chat cleared on another device (upstream master #3291's `chats.clear`):
/// its messages up to the end of `message_range` are gone, except starred
/// ones if `keep_starred`.
#[derive(Debug, Clone, PartialEq)]
pub struct ChatClear {
    pub id: String,
    pub keep_starred: bool,
    pub message_range: action::SyncActionMessageRange,
}
/// The settings of the locked chats folder (upstream master #3291's
/// `chats.lock-settings`). The secret code itself is never passed on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChatLockSettings {
    pub hide_locked_chats: bool,
    pub has_secret_code: bool,
}
/// A chat joined or left a sublist of a predefined business label (upstream
/// master #3399's `labels.sublist`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LabelSublistUpdate {
    Set {
        predefined_id: i64,
        chat_id: String,
        sub_list_id: i32,
    },
    Remove {
        predefined_id: i64,
        chat_id: String,
    },
}
/// A private business note changed (upstream master #3399's
/// `chat-notes.update`). A deletion only names the note.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChatNoteUpdate {
    Deleted {
        id: String,
    },
    Edited {
        id: String,
        /// The chat as the other device wrote it.
        chat_jid: String,
        /// Plain text (`unstructured`), else `structured`.
        unstructured: bool,
        content: String,
        /// Milliseconds.
        created_at: Option<i64>,
        /// The action's timestamp, in milliseconds.
        modified_at: Option<i64>,
    },
}
/// A quick reply saved or deleted (upstream master #3399's
/// `quick-replies.update`). `id` is the timestamp to edit or remove it with.
#[derive(Debug, Clone, PartialEq)]
pub struct QuickReplyUpdate {
    pub id: String,
    pub deleted: bool,
    pub action: action::QuickReplyAction,
}
#[derive(Debug, Clone, PartialEq)]
pub enum SettingUpdate {
    Locale(String),
    TimeFormat(action::TimeFormatAction),
    RelayAllCalls(action::PrivacySettingRelayAllCalls),
    StatusPrivacy(action::StatusPrivacyAction),
    DisableLinkPreviews(action::PrivacySettingDisableLinkPreviewsAction),
    NotificationActivity(i32),
    ChannelsPersonalisedRecommendation(
        action::PrivacySettingChannelsPersonalisedRecommendationAction,
    ),
}
#[derive(Debug, Clone, PartialEq)]
pub enum ActionEvent {
    /// Boxed: a chat update is several times the size of the other events.
    Chat(Box<ChatUpdate>),
    DeleteMessages(Vec<proto::MessageKey>),
    Contacts(Vec<Contact>),
    /// A contact's or LID contact's mutation was removed: upstream's
    /// `contacts.update` with the name cleared (7.3.0, 6d854213; lid_contact
    /// from 8cce3772). Upstream also clears notify for a `contact`; a partial
    /// `Contact` can't tell an unset field from a cleared one, so both are `None`
    /// here and the JSON is the same.
    ContactRemoved(String),
    PushName(String),
    UnarchiveChats(bool),
    Stars(Vec<StarUpdate>),
    DeleteChats(Vec<Option<String>>),
    LabelEdit(LabelEdit),
    LabelAssociation(LabelAssociation),
    Setting(SettingUpdate),
    LidMapping {
        lid: Option<String>,
        pn: String,
    },
    Lock(ChatLock),
    /// Upstream master #3291: `chats.clear`.
    ClearChat(ChatClear),
    /// Upstream master #3291: `chats.lock-settings`.
    LockSettings(ChatLockSettings),
    /// Upstream master #3291: `favorites.update`, the whole list of favorite
    /// chats in order.
    Favorites(Vec<String>),
    /// Upstream master #3399: `labels.sublist`.
    LabelSublist(LabelSublistUpdate),
    /// Upstream master #3399: `chat-notes.update`.
    ChatNote(ChatNoteUpdate),
    /// Upstream master #3399: `labels.reorder`, the label IDs in display order.
    LabelsReordered(Vec<i32>),
    /// Upstream master #3399: `quick-replies.update`.
    QuickReply(QuickReplyUpdate),
    /// Upstream master #2438: the `nct_salt_sync` action's salt, `None` when
    /// the action was removed. Saved in the credentials, not emitted.
    NctSalt(Option<crate::auth::NctSalt>),
    /// Upstream v7.4.0 #3394 (e7499287, c005143b): `status-mute.update`, a
    /// poster's statuses muted or unmuted. The socket adds the poster's other
    /// address (`idAlt`) from the LID store ([`status_mute_alias_queries`]).
    StatusMute {
        id: String,
        muted: bool,
    },
    /// A business agent or chat assignment action handled on its own
    /// (upstream's `processSyncAction` branch for them). A sync reports these
    /// through `CollectionSync::assignment_updates` instead.
    Assignment(super::AssignmentUpdate),
}
pub struct ActionContext<'a> {
    pub me: Option<&'a Contact>,
    pub initial_sync: bool,
    pub account_settings: Option<&'a mut AccountSettings>,
}
/// JavaScript's `Number(text)` kept only when `Number.isSafeInteger`: white
/// space around it is ignored, and hexadecimal, binary and octal prefixes,
/// exponents and `1.0` are read as JavaScript reads them.
fn js_safe_integer(text: &str) -> Option<i64> {
    let text = text.trim_matches(super::js_space);
    let radix = match text.get(..2) {
        Some("0x" | "0X") => Some(16),
        Some("0b" | "0B") => Some(2),
        Some("0o" | "0O") => Some(8),
        _ => None,
    };
    let value = match radix {
        Some(radix) => {
            let digits = &text[2..];
            if digits.is_empty() || !digits.chars().all(|c| c.is_digit(radix)) {
                return None;
            }
            digits.chars().fold(0f64, |n, c| {
                n * radix as f64 + c.to_digit(radix).unwrap_or(0) as f64
            })
        }
        None => {
            // Rust's float syntax is JavaScript's decimal literal syntax, apart
            // from the spellings of infinity and NaN, which are never safe
            // integers anyway.
            if !text
                .chars()
                .all(|c| c.is_ascii_digit() || matches!(c, '+' | '-' | '.' | 'e' | 'E'))
            {
                return None;
            }
            text.parse::<f64>().ok()?
        }
    };
    const MAX_SAFE: f64 = 9_007_199_254_740_991.0;
    (value.is_finite() && value.fract() == 0.0 && value.abs() <= MAX_SAFE).then_some(value as i64)
}
fn nonempty(s: &Option<String>) -> Option<String> {
    s.as_ref().filter(|s| !s.is_empty()).cloned()
}
/// Apply branch precedence from processSyncAction. Native indices must be arrays
/// of strings/null; chat/contact operations require a chat ID.
pub fn process_action(
    mutation: &ChatMutation,
    context: &mut ActionContext<'_>,
) -> Result<Vec<ActionEvent>, Error> {
    let index = mutation
        .index
        .as_array()
        .ok_or(Error::Input("sync action index must be an array"))?;
    let values: Vec<Option<String>> = index
        .iter()
        .map(|v| match v {
            serde_json::Value::Null => Ok(None),
            serde_json::Value::String(s) => Ok(Some(s.clone())),
            _ => Err(Error::Input("sync action index must contain strings")),
        })
        .collect::<Result<_, _>>()?;
    let at = |i: usize| values.get(i).cloned().flatten();
    let kind = at(0);
    let id = at(1);
    let msg_id = at(2);
    let from_me = at(3).as_deref() == Some("1");
    // Upstream master #2438 (`processSyncAction`, first): a removed salt is
    // cleared, an empty one is ignored.
    if kind.as_deref() == Some("nct_salt_sync") {
        if mutation.operation == proto::syncd_mutation::SyncdOperation::Remove as i32 {
            return Ok(vec![ActionEvent::NctSalt(None)]);
        }
        let salt = mutation
            .sync_action
            .value
            .as_ref()
            .and_then(|a| a.nct_salt_sync_action.as_ref())
            .and_then(|a| a.salt.clone())
            .filter(|s| !s.is_empty());
        return Ok(salt
            .map(|s| ActionEvent::NctSalt(Some(crate::auth::NctSalt(s))))
            .into_iter()
            .collect());
    }
    // Upstream master #3399, WAWebLabelSublistSync: membership is removed by
    // index, without a value, so this comes before the REMOVE rule.
    if kind.as_deref() == Some("label_sublist") {
        let chat = at(2).filter(|c| !c.is_empty());
        let predefined_id = id
            .as_deref()
            .filter(|id| !id.trim_matches(super::js_space).is_empty())
            .and_then(js_safe_integer);
        let (Some(predefined_id), Some(chat_id)) = (predefined_id, chat) else {
            return Ok(vec![]);
        };
        if super::chat_jid(&chat_id).is_none() {
            return Ok(vec![]);
        }
        let sub_list_id = mutation
            .sync_action
            .value
            .as_ref()
            .and_then(|a| a.label_sublist_action.as_deref())
            .and_then(|a| a.sub_list_id);
        return Ok(
            if mutation.operation == proto::syncd_mutation::SyncdOperation::Remove as i32 {
                vec![ActionEvent::LabelSublist(LabelSublistUpdate::Remove {
                    predefined_id,
                    chat_id,
                })]
            } else if let Some(sub_list_id) = sub_list_id {
                vec![ActionEvent::LabelSublist(LabelSublistUpdate::Set {
                    predefined_id,
                    chat_id,
                    sub_list_id,
                })]
            } else {
                vec![]
            },
        );
    }
    // Upstream exempts the assignment indexes from the REMOVE rule: an
    // agent's REMOVE drops it.
    if matches!(kind.as_deref(), Some("deviceAgent" | "agentChatAssignment")) {
        return Ok(super::parse_assignment(mutation, context.me)
            .map(ActionEvent::Assignment)
            .into_iter()
            .collect());
    }
    // Upstream 7.3.0 (6d854213, 90ce0bc0): a REMOVE retracts the mutation at its
    // index and is not applied again. Only a contact's removal is acted on, as
    // WhatsApp Web does, by clearing its name.
    if mutation.operation == proto::syncd_mutation::SyncdOperation::Remove as i32 {
        return Ok(match id.filter(|id| !id.is_empty()) {
            // Upstream 8cce3772: a removed lid_contact clears the name too.
            Some(id) if matches!(kind.as_deref(), Some("contact" | "lid_contact")) => {
                vec![ActionEvent::ContactRemoved(id)]
            }
            _ => vec![],
        });
    }
    // Upstream v7.4.0 #3394: before the chat mute branch, so a status mute
    // never mutes a chat.
    if kind.as_deref() == Some("userStatusMute") {
        let muted = mutation
            .sync_action
            .value
            .as_ref()
            .and_then(|a| a.user_status_mute_action.as_ref())
            .and_then(|a| a.muted);
        return Ok(id
            .as_deref()
            .and_then(crate::jid::normalize_status_poster)
            .zip(muted)
            .map(|(id, muted)| ActionEvent::StatusMute { id, muted })
            .into_iter()
            .collect());
    }
    let required_id = || id.clone().ok_or(Error::Input("sync action chat id"));
    let key = || proto::MessageKey {
        remote_jid: id.clone(),
        id: msg_id.clone(),
        from_me: Some(from_me),
        ..Default::default()
    };
    let a = mutation.sync_action.value.as_ref();
    let condition = |range: Option<action::SyncActionMessageRange>| {
        context.initial_sync.then(|| ChatCondition {
            id: id.clone().unwrap_or_default(),
            message_range: range,
        })
    };
    if let Some(mute) = a.and_then(|a| a.mute_action) {
        return Ok(vec![ActionEvent::Chat(Box::new(ChatUpdate {
            id: required_id()?,
            mute_end_time: Some(
                mute.muted
                    .unwrap_or(false)
                    .then_some(mute.mute_end_timestamp.unwrap_or(0) as f64),
            ),
            conditional: condition(None),
            ..Default::default()
        }))]);
    }
    if a.is_some_and(|a| a.archive_chat_action.is_some())
        || matches!(kind.as_deref(), Some("archive" | "unarchive"))
    {
        let archive = a.and_then(|a| a.archive_chat_action.as_ref());
        let archived = archive.and_then(|a| a.archived).or_else(|| {
            archive
                .is_none()
                .then_some(kind.as_deref() == Some("archive"))
        });
        let range = context
            .account_settings
            .as_ref()
            .filter(|s| s.unarchive_chats)
            .and_then(|_| archive.and_then(|a| a.message_range.clone()));
        return Ok(vec![ActionEvent::Chat(Box::new(ChatUpdate {
            id: required_id()?,
            archived,
            clear_archived: archive.is_some_and(|a| a.archived.is_none()),
            conditional: condition(range),
            ..Default::default()
        }))]);
    }
    if let Some(read) = a.and_then(|a| a.mark_chat_as_read_action.as_ref()) {
        let clear = context.initial_sync && read.read.unwrap_or(false);
        return Ok(vec![ActionEvent::Chat(Box::new(ChatUpdate {
            id: required_id()?,
            unread_count: (!clear).then_some(if read.read.unwrap_or(false) { 0 } else { -1 }),
            clear_unread_count: clear,
            conditional: condition(read.message_range.clone()),
            ..Default::default()
        }))]);
    }
    if a.is_some_and(|a| a.delete_message_for_me_action.is_some())
        || kind.as_deref() == Some("deleteMessageForMe")
    {
        return Ok(vec![ActionEvent::DeleteMessages(vec![key()])]);
    }
    if let Some(contact) = a.and_then(|a| a.contact_action.as_ref()) {
        let Some(id) = id.filter(|s| !s.is_empty()) else {
            tracing::warn!(
                has_full_name = nonempty(&contact.full_name).is_some(),
                has_lid_jid = nonempty(&contact.lid_jid).is_some(),
                has_pn_jid = nonempty(&contact.pn_jid).is_some(),
                "contactAction sync: missing id in index"
            );
            return Ok(vec![]);
        };
        // Source classification uses suffix checks rather than strict JID parsing.
        let pn = id.ends_with("@s.whatsapp.net");
        let lid = nonempty(&contact.lid_jid);
        let mut events = vec![ActionEvent::Contacts(vec![Contact {
            id: id.clone(),
            name: nonempty(&contact.full_name)
                .or_else(|| nonempty(&contact.first_name))
                .or_else(|| nonempty(&contact.username)),
            username: nonempty(&contact.username).map(Some),
            lid: lid.clone(),
            phone_number: if pn {
                Some(id.clone())
            } else {
                nonempty(&contact.pn_jid)
            },
            ..Default::default()
        }])];
        if let Some(lid) = lid.filter(|lid| lid.ends_with("@lid") && pn) {
            events.push(ActionEvent::LidMapping {
                lid: Some(lid),
                pn: id,
            });
        }
        return Ok(events);
    }
    if let Some(name) = a
        .and_then(|a| a.push_name_setting.as_ref())
        .and_then(|s| nonempty(&s.name))
    {
        return Ok(
            if context.me.and_then(|me| me.name.as_deref()) != Some(&name) {
                vec![ActionEvent::PushName(name)]
            } else {
                vec![]
            },
        );
    } else if a.is_some_and(|a| a.push_name_setting.is_some()) {
        return Ok(vec![]);
    }
    if let Some(pin) = a.and_then(|a| a.pin_action) {
        return Ok(vec![ActionEvent::Chat(Box::new(ChatUpdate {
            id: required_id()?,
            pinned: Some(
                pin.pinned
                    .unwrap_or(false)
                    .then_some(a.and_then(|a| a.timestamp).unwrap_or(0) as f64),
            ),
            conditional: condition(None),
            ..Default::default()
        }))]);
    }
    if let Some(setting) = a.and_then(|a| a.unarchive_chats_setting) {
        let value = setting.unarchive_chats.unwrap_or(false);
        tracing::info!(
            "archive setting updated => '{}'",
            setting
                .unarchive_chats
                .map_or_else(|| "undefined".to_owned(), |v| v.to_string())
        );
        if let Some(settings) = context.account_settings.as_mut() {
            settings.unarchive_chats = value;
        }
        return Ok(vec![ActionEvent::UnarchiveChats(value)]);
    }
    if a.is_some_and(|a| a.star_action.is_some()) || kind.as_deref() == Some("star") {
        let starred = a
            .and_then(|a| a.star_action)
            .and_then(|s| s.starred)
            .unwrap_or_else(|| values.last().and_then(|s| s.as_deref()) == Some("1"));
        return Ok(vec![ActionEvent::Stars(vec![StarUpdate {
            key: key(),
            starred,
        }])]);
    }
    if a.is_some_and(|a| a.delete_chat_action.is_some()) || kind.as_deref() == Some("deleteChat") {
        return Ok(if context.initial_sync {
            vec![]
        } else {
            vec![ActionEvent::DeleteChats(vec![id])]
        });
    }
    if a.is_some_and(|a| a.clear_chat_action.is_some()) || kind.as_deref() == Some("clearChat") {
        // WAWebClearChatSync: the index holds deleteStarred, and a clear
        // without a message range is malformed (upstream master #3291).
        let range = a
            .and_then(|a| a.clear_chat_action.as_ref())
            .and_then(|c| c.message_range.clone());
        return Ok(match (id.filter(|id| !id.is_empty()), range) {
            (Some(id), Some(message_range)) => {
                if context.initial_sync {
                    vec![]
                } else {
                    vec![ActionEvent::ClearChat(ChatClear {
                        id,
                        keep_starred: msg_id.as_deref() != Some("1"),
                        message_range,
                    })]
                }
            }
            (id, _) => {
                tracing::debug!(?id, "ignoring malformed chat clear");
                vec![]
            }
        });
    }
    if let Some(label) = a.and_then(|a| a.label_edit_action.as_ref()) {
        return Ok(vec![ActionEvent::LabelEdit(LabelEdit {
            id,
            name: label.name.clone(),
            color: label.color,
            deleted: label.deleted,
            predefined_id: label
                .predefined_id
                .filter(|v| *v != 0)
                .map(|v| v.to_string()),
            list_type: label.r#type,
            is_active: label.is_active,
            is_immutable: label.is_immutable,
            order_index: label.order_index,
        })]);
    }
    if let Some(label) = a.and_then(|a| a.label_association_action.as_ref()) {
        return Ok(vec![ActionEvent::LabelAssociation(LabelAssociation {
            add: label.labeled.unwrap_or(false),
            is_chat: kind.as_deref() == Some("label_jid"),
            label_id: id,
            chat_id: at(2),
            message_id: if kind.as_deref() == Some("label_jid") {
                None
            } else {
                at(3)
            },
        })]);
    }
    if let Some(locale) = a
        .and_then(|a| a.locale_setting.as_ref())
        .and_then(|s| nonempty(&s.locale))
    {
        return Ok(vec![ActionEvent::Setting(SettingUpdate::Locale(locale))]);
    }
    if let Some(setting) = a.and_then(|a| a.time_format_action) {
        return Ok(vec![ActionEvent::Setting(SettingUpdate::TimeFormat(
            setting,
        ))]);
    }
    if let Some(mapping) = a.and_then(|a| a.pn_for_lid_chat_action.as_ref()) {
        return Ok(nonempty(&mapping.pn_jid)
            .map(|pn| ActionEvent::LidMapping { lid: id, pn })
            .into_iter()
            .collect());
    }
    if let Some(setting) = a.and_then(|a| a.privacy_setting_relay_all_calls) {
        return Ok(vec![ActionEvent::Setting(SettingUpdate::RelayAllCalls(
            setting,
        ))]);
    }
    if let Some(setting) = a.and_then(|a| a.status_privacy.as_ref()) {
        return Ok(vec![ActionEvent::Setting(SettingUpdate::StatusPrivacy(
            setting.clone(),
        ))]);
    }
    if kind.as_deref() == Some(super::GROUP_HISTORY_TOGGLE_ACTION) {
        use action::group_history_toggle_action::GroupHistoryToggleMode as Mode;
        // WAWebGroupHistoryToggleSync: only an ON or OFF mode on a group is applied.
        let mode = a
            .and_then(|a| a.group_history_toggle_action.as_ref())
            .and_then(|t| t.group_history_toggle_mode);
        let on = mode == Some(Mode::On as i32);
        let off = mode == Some(Mode::Off as i32);
        return Ok(match id.clone().filter(|id| id.ends_with("@g.us")) {
            Some(id) if on || off => vec![ActionEvent::Chat(Box::new(ChatUpdate {
                id,
                group_history_toggle: Some(on),
                conditional: condition(None),
                ..Default::default()
            }))],
            _ => {
                tracing::debug!(?id, ?mode, "ignoring malformed group history toggle");
                vec![]
            }
        });
    }
    if let Some(lock) = a.and_then(|a| a.lock_chat_action) {
        return Ok(vec![ActionEvent::Lock(ChatLock {
            id,
            locked: lock.locked.unwrap_or(false),
        })]);
    }
    if let Some(settings) = a.and_then(|a| a.chat_lock_settings.as_ref()) {
        // WAWebChatLockSettingsSync (upstream master #3291). The secret code
        // itself (a hash and its salt) is not passed on.
        return Ok(match settings.hide_locked_chats {
            Some(hide_locked_chats) => vec![ActionEvent::LockSettings(ChatLockSettings {
                hide_locked_chats,
                has_secret_code: settings.secret_code.is_some(),
            })],
            None => {
                tracing::debug!("ignoring malformed chat lock settings");
                vec![]
            }
        });
    }
    // Upstream master #3399: keyed on the index, between the lock settings and
    // the favorites. Its call-log and sticker branches here are not ported
    // (calls are not wanted; favourite stickers are parked).
    match kind.as_deref() {
        Some("note_edit") => {
            if let (Some(id), Some(note)) = (
                id.clone().filter(|id| !id.is_empty()),
                a.and_then(|a| a.note_edit_action.as_ref()),
            ) {
                if note.deleted == Some(true) {
                    return Ok(vec![ActionEvent::ChatNote(ChatNoteUpdate::Deleted { id })]);
                }
                let chat = note.chat_jid.clone().filter(|c| {
                    !c.is_empty()
                        && super::chat_jid(c).is_some()
                        && (c.ends_with("@lid") || c.ends_with("@s.whatsapp.net"))
                });
                return Ok(match (note.r#type, chat) {
                    (Some(kind), Some(chat_jid)) => {
                        vec![ActionEvent::ChatNote(ChatNoteUpdate::Edited {
                            id,
                            chat_jid,
                            unstructured: kind
                                == action::note_edit_action::NoteType::Unstructured as i32,
                            content: note.unstructured_content.clone().unwrap_or_default(),
                            created_at: note.created_at,
                            modified_at: a.and_then(|a| a.timestamp),
                        })]
                    }
                    _ => vec![],
                });
            }
        }
        Some("label_reordering") => {
            let ids = a
                .and_then(|a| a.label_reordering_action.as_ref())
                .map(|a| a.sorted_label_ids.clone())
                .unwrap_or_default();
            return Ok(if ids.is_empty() {
                vec![]
            } else {
                vec![ActionEvent::LabelsReordered(ids)]
            });
        }
        Some("quick_reply") => {
            let reply = a.and_then(|a| a.quick_reply_action.as_ref());
            let id = id.clone().filter(|id| !id.is_empty());
            return Ok(match (id, reply) {
                (Some(id), Some(reply))
                    if reply.deleted == Some(true)
                        || (nonempty(&reply.shortcut).is_some()
                            && nonempty(&reply.message).is_some()) =>
                {
                    vec![ActionEvent::QuickReply(QuickReplyUpdate {
                        id,
                        deleted: reply.deleted == Some(true),
                        action: reply.clone(),
                    })]
                }
                _ => vec![],
            });
        }
        _ => {}
    }
    if let Some(favorites) = a.and_then(|a| a.favorites_action.as_ref()) {
        // WAWebFavoritesSync: every change carries the whole list.
        return Ok(vec![ActionEvent::Favorites(
            favorites
                .favorites
                .iter()
                .filter_map(|f| nonempty(&f.id))
                .collect(),
        )]);
    }
    if let Some(setting) = a.and_then(|a| a.privacy_setting_disable_link_previews_action) {
        return Ok(vec![ActionEvent::Setting(
            SettingUpdate::DisableLinkPreviews(setting),
        )]);
    }
    if let Some(setting) = a
        .and_then(|a| a.notification_activity_setting_action)
        .and_then(|a| a.notification_activity_setting)
        .filter(|v| *v != 0)
    {
        return Ok(vec![ActionEvent::Setting(
            SettingUpdate::NotificationActivity(setting),
        )]);
    }
    if let Some(contact) = a.and_then(|a| a.lid_contact_action.as_ref()) {
        let id = required_id()?;
        return Ok(vec![ActionEvent::Contacts(vec![Contact {
            id: id.clone(),
            lid: Some(id),
            name: nonempty(&contact.full_name)
                .or_else(|| nonempty(&contact.first_name))
                .or_else(|| nonempty(&contact.username)),
            username: nonempty(&contact.username).map(Some),
            ..Default::default()
        }])]);
    }
    if let Some(setting) =
        a.and_then(|a| a.privacy_setting_channels_personalised_recommendation_action)
    {
        return Ok(vec![ActionEvent::Setting(
            SettingUpdate::ChannelsPersonalisedRecommendation(setting),
        )]);
    }
    Ok(vec![])
}

/// Upstream v7.4.0 `statusMuteAliases` (Socket/chats.ts, #3394): the users a
/// batch's status mutes are looked up by in the LID store, PN users then LID
/// users, in batch order. Only mutes with a boolean `muted` and a user poster
/// (not a group) count; removals do too. Upstream looks them up once, at the
/// batch's first `userStatusMute` mutation.
pub fn status_mute_alias_queries<'a>(
    mutations: impl IntoIterator<Item = &'a ChatMutation>,
) -> (Vec<String>, Vec<String>) {
    let (mut pns, mut lids) = (vec![], vec![]);
    for mutation in mutations {
        let index = mutation.index.as_array();
        let at = |i: usize| {
            index
                .and_then(|index| index.get(i))
                .and_then(|v| v.as_str())
        };
        let muted = mutation
            .sync_action
            .value
            .as_ref()
            .and_then(|a| a.user_status_mute_action.as_ref())
            .and_then(|a| a.muted);
        if at(0) != Some("userStatusMute") || muted.is_none() {
            continue;
        }
        let Some(jid) = at(1).and_then(crate::jid::normalize_user_jid) else {
            continue;
        };
        if jid.ends_with("@lid") {
            lids.push(jid);
        } else {
            pns.push(jid);
        }
    }
    (pns, lids)
}
/// Whether a mutation is a status mute, at whose first one upstream reads the
/// batch's aliases ([`status_mute_alias_queries`]).
pub fn is_status_mute(mutation: &ChatMutation) -> bool {
    mutation
        .index
        .as_array()
        .and_then(|index| index.first())
        .and_then(|v| v.as_str())
        == Some("userStatusMute")
}
