//! Common chat, protocol and reaction effects for generated and received messages.
use crate::{jid, messages, proto, relay};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum UpsertKind {
    Append,
    #[default]
    Notify,
}
/// Rust-only: the durable-inbox rows behind an upsert's messages
/// (DURABLE_INBOX.md). They are deleted once the last copy of the event, and
/// the last [`Held`], is gone, if a receiver took the event and no [`Held`]
/// was dropped unconfirmed. Every broadcast `recv` clones the event, so a
/// clone counts as taken; an event no receiver took (it lagged, or nobody
/// listened) keeps its rows. Empty for messages that were never kept.
/// Receipts never compare: two upserts are equal whatever their receipts.
#[derive(Default)]
pub struct Receipt(pub(crate) Vec<std::sync::Arc<ReceiptPart>>);
/// One kept row.
pub(crate) struct ReceiptPart {
    pub(crate) seq: i64,
    confirm: tokio::sync::mpsc::UnboundedSender<i64>,
    taken: std::sync::atomic::AtomicBool,
    vetoed: std::sync::atomic::AtomicBool,
    /// The store's rows delivered in this process: an event dropped untaken
    /// takes its row out, so the next connect replays it (early 7.4.0 E1).
    delivered: Option<crate::auth::DeliveredRows>,
}
impl Clone for Receipt {
    fn clone(&self) -> Self {
        for part in &self.0 {
            part.taken.store(true, std::sync::atomic::Ordering::Release);
        }
        Self(self.0.clone())
    }
}
impl ReceiptPart {
    pub(crate) fn new(
        seq: i64,
        confirm: tokio::sync::mpsc::UnboundedSender<i64>,
        delivered: Option<crate::auth::DeliveredRows>,
    ) -> Self {
        Self {
            seq,
            confirm,
            taken: std::sync::atomic::AtomicBool::new(false),
            vetoed: std::sync::atomic::AtomicBool::new(false),
            delivered,
        }
    }
}
impl Drop for ReceiptPart {
    fn drop(&mut self) {
        if !self.taken.load(std::sync::atomic::Ordering::Acquire) {
            // No receiver took the event: it never reached the caller, so
            // the next connect may deliver it again. Synchronous, so it
            // doesn't depend on a task that ends with the connection.
            if let Some(delivered) = &self.delivered
                && let Ok(mut delivered) = delivered.lock()
            {
                delivered.remove(&self.seq);
            }
        } else if !self.vetoed.load(std::sync::atomic::Ordering::Acquire) {
            let _ = self.confirm.send(self.seq);
        }
    }
}
impl Receipt {
    /// Keep the rows until [`Held::confirm`], for a caller that stores the
    /// messages after it lets the event go.
    pub fn hold(&self) -> Held {
        Held(self.0.clone())
    }
    /// How many kept rows this receipt covers.
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    /// For tests outside the crate: a receipt, as a receiver took it, whose
    /// parts, once let go, send their `seq`s to `confirm`.
    #[doc(hidden)]
    pub fn detached(seqs: &[i64], confirm: tokio::sync::mpsc::UnboundedSender<i64>) -> Self {
        let receipt = Self(
            seqs.iter()
                .map(|&seq| std::sync::Arc::new(ReceiptPart::new(seq, confirm.clone(), None)))
                .collect(),
        );
        let _taken = receipt.clone();
        receipt
    }
    pub(crate) fn extend(&mut self, other: Receipt) {
        self.0.extend(other.0);
    }
}
impl std::fmt::Debug for Receipt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Receipt({})", self.0.len())
    }
}
impl PartialEq for Receipt {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
/// A [`Receipt`] kept past the event. [`Held::confirm`] lets the rows go;
/// dropping it unconfirmed keeps them, to be replayed after a restart.
#[must_use = "dropping a Held unconfirmed keeps its messages for replay"]
pub struct Held(Vec<std::sync::Arc<ReceiptPart>>);
impl Held {
    /// The messages are stored: the rows may go once nothing else holds them
    /// (and a receiver took the event).
    pub fn confirm(mut self) {
        self.0.clear();
    }
}
impl Drop for Held {
    fn drop(&mut self) {
        for part in &self.0 {
            part.vetoed
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }
}
impl std::fmt::Debug for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Held({})", self.0.len())
    }
}
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Upsert {
    pub messages: Vec<proto::WebMessageInfo>,
    pub kind: UpsertKind,
    pub request_id: Option<String>,
    /// Runtime receive properties in message order. Our own sent messages
    /// have one too (`protobuf`, with only `key_metadata.device`, upstream
    /// #3615), so its presence no longer means "received".
    pub metadata: Vec<messages::EnvelopeMetadata>,
    /// Message indices for sparse metadata after buffered own/received merges.
    /// Empty means metadata is aligned from index zero.
    pub metadata_indices: Vec<usize>,
    /// Message-aligned runtime overrides (e.g. nullable fields or JS numbers).
    /// Empty when all messages are fully represented by their protobufs.
    pub runtime_fields: Vec<serde_json::Map<String, serde_json::Value>>,
    /// Rust-only: see [`Receipt`].
    pub receipt: Receipt,
}
impl Upsert {
    /// Protocol JSON with buffered runtime overrides applied.
    pub fn message_value(&self, index: usize) -> Option<serde_json::Value> {
        use crate::proto_json::JsonField;
        let mut value = self.messages.get(index)?.to_value();
        if let Some(runtime) = self.runtime_fields.get(index) {
            value
                .as_object_mut()
                .expect("message object")
                .extend(runtime.clone());
        }
        Some(value)
    }
    pub fn metadata_for(&self, index: usize) -> Option<&messages::EnvelopeMetadata> {
        if self.metadata_indices.is_empty() {
            self.metadata.get(index)
        } else {
            self.metadata_indices
                .iter()
                .position(|i| *i == index)
                .and_then(|position| self.metadata.get(position))
        }
    }
}
#[derive(Debug, Clone, PartialEq)]
pub enum Mutation {
    Revoke {
        key: proto::MessageKey,
        original_key: proto::MessageKey,
        /// Runtime properties of the protocol message's key, which upstream
        /// spreads into both keys.
        key_metadata: Option<messages::KeyMetadata>,
    },
    Edit {
        key: proto::MessageKey,
        message: Box<proto::Message>,
        timestamp: f64,
        /// Upstream master 3398j (085bb606): the edit's own time in
        /// milliseconds, `editTimestampMs`, whenever the edit carries one
        /// (0 included, a truthy protobufjs Long).
        edit_timestamp_ms: Option<i64>,
        key_metadata: Option<messages::KeyMetadata>,
    },
}
/// One consolidated source messages.update entry. Protobuf fields retain their
/// native types; runtime overrides preserve explicit nulls and extension fields.
#[derive(Debug, Clone, PartialEq)]
pub struct Update {
    pub key: proto::MessageKey,
    /// Runtime properties of `key`.
    pub key_metadata: Option<messages::KeyMetadata>,
    pub info: proto::WebMessageInfo,
    pub runtime_fields: serde_json::Map<String, serde_json::Value>,
}
impl Update {
    pub fn update_value(&self) -> serde_json::Value {
        use crate::proto_json::JsonField;
        let mut value = self.info.to_value();
        value
            .as_object_mut()
            .expect("message update object")
            .extend(self.runtime_fields.clone());
        value
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct ReactionUpdate {
    pub key: Option<proto::MessageKey>,
    pub reaction: proto::Reaction,
    /// Runtime properties of the reactor's key, used for PN/LID deduplication.
    pub key_metadata: Option<messages::KeyMetadata>,
}
#[derive(Debug, Default, Clone, PartialEq)]
pub struct ChatUpdate {
    pub id: String,
    /// Some(None) represents a source-assigned undefined name/description.
    pub name: Option<Option<String>>,
    pub description: Option<Option<String>>,
    pub messages: Option<Vec<proto::WebMessageInfo>>,
    /// Runtime properties of the messages' keys.
    pub message_key_metadata: Option<Box<messages::KeyMetadata>>,
    pub conversation_timestamp: Option<f64>,
    /// An unread-count delta, matching the upstream buffered chat update.
    pub unread_count: Option<i64>,
    pub archived: Option<bool>,
    pub clear_archived: bool,
    pub mute_end_time: Option<Option<f64>>,
    pub pinned: Option<Option<f64>>,
    /// Source null clears the unread count during initial synchronization.
    pub clear_unread_count: bool,
    pub conditional: Option<crate::app_state::ChatCondition>,
    pub read_only: Option<bool>,
    pub ephemeral_setting_timestamp: Option<f64>,
    /// None means unchanged; Some(None) disables expiration.
    pub ephemeral_expiration: Option<Option<u32>>,
    /// A 1:1 chat's disappearing mode (upstream 7.2.3, #3153).
    pub disappearing_mode: Option<Box<proto::DisappearingMode>>,
    /// A group's `group_history_toggle` preference: share recent messages
    /// by default when adding members (upstream 7.3.1, d61f02f1).
    pub group_history_toggle: Option<bool>,
    /// Extension fields and runtime values outside the native field ranges.
    pub runtime_fields: Option<Box<serde_json::Map<String, serde_json::Value>>>,
}
/// A chat update's message: a received message is a plain envelope holding a
/// decoded protobufjs message, an own one a protobufjs WebMessageInfo.
fn chat_message(
    message: &proto::WebMessageInfo,
    key_metadata: Option<&messages::KeyMetadata>,
) -> serde_json::Value {
    use crate::proto_json::{self, JsonField};
    let Some(metadata) = key_metadata else {
        return proto_json::protobuf(|| message.to_value());
    };
    let mut value = proto_json::plain(|| message.to_value());
    if let Some(content) = &message.message {
        value["message"] = proto_json::protobuf(|| content.to_value());
    }
    metadata.apply(&mut value["key"]);
    value
}
impl crate::proto_json::JsonField for ChatUpdate {
    fn to_value(&self) -> serde_json::Value {
        use serde_json::json;
        let mut value = json!({"id": self.id});
        let fields = value.as_object_mut().expect("chat update object");
        macro_rules! field {
            ($member:ident, $name:literal) => {
                if let Some(value) = &self.$member {
                    fields.insert($name.into(), json!(value));
                }
            };
        }
        // Times as JavaScript writes them: `7`, not `7.0`.
        let number = |v: &f64| crate::proto_json::js_number(*v);
        let maybe = |v: &Option<f64>| v.as_ref().map_or(serde_json::Value::Null, number);
        field!(name, "name");
        field!(description, "description");
        if let Some(v) = &self.conversation_timestamp {
            fields.insert("conversationTimestamp".into(), number(v));
        }
        field!(unread_count, "unreadCount");
        field!(archived, "archived");
        if let Some(v) = &self.mute_end_time {
            fields.insert("muteEndTime".into(), maybe(v));
        }
        if let Some(v) = &self.pinned {
            fields.insert("pinned".into(), maybe(v));
        }
        field!(read_only, "readOnly");
        if let Some(v) = &self.ephemeral_setting_timestamp {
            fields.insert("ephemeralSettingTimestamp".into(), number(v));
        }
        field!(ephemeral_expiration, "ephemeralExpiration");
        field!(group_history_toggle, "groupHistoryToggle");
        if let Some(mode) = &self.disappearing_mode {
            fields.insert(
                "disappearingMode".into(),
                crate::proto_json::protobuf(|| mode.to_value()),
            );
        }
        if let Some(messages) = &self.messages {
            fields.insert(
                "messages".into(),
                json!(
                    messages
                        .iter()
                        .map(|message| {
                            json!({ "message": chat_message(message, self.message_key_metadata.as_deref()) })
                        })
                        .collect::<Vec<_>>()
                ),
            );
        }
        if self.clear_archived {
            fields.insert("archived".into(), serde_json::Value::Null);
        }
        if self.clear_unread_count {
            fields.insert("unreadCount".into(), serde_json::Value::Null);
        }
        if let Some(runtime_fields) = &self.runtime_fields {
            fields.extend(runtime_fields.as_ref().clone());
        }
        value
    }
    fn from_value(value: &serde_json::Value) -> Result<Self, crate::proto_json::Error> {
        use crate::proto_json::{Error, object};
        let mut fields = object(value)?.clone();
        let id = fields
            .remove("id")
            .and_then(|v| v.as_str().map(str::to_owned))
            .ok_or(Error::Input("chat update id"))?;
        let mut result = Self {
            id,
            ..Default::default()
        };
        macro_rules! field {
            ($member:ident, $name:literal, $parse:expr) => {
                if let Some(value) = fields.get($name)
                    && let Some(parsed) = ($parse)(value)
                {
                    result.$member = Some(parsed);
                    fields.remove($name);
                }
            };
        }
        fn text(v: &serde_json::Value) -> Option<Option<String>> {
            if v.is_null() {
                Some(None)
            } else {
                v.as_str().map(|s| Some(s.into()))
            }
        }
        fn number(v: &serde_json::Value) -> Option<Option<f64>> {
            if v.is_null() {
                Some(None)
            } else {
                v.as_f64().map(Some)
            }
        }
        field!(name, "name", text);
        field!(description, "description", text);
        field!(
            conversation_timestamp,
            "conversationTimestamp",
            serde_json::Value::as_f64
        );
        field!(archived, "archived", serde_json::Value::as_bool);
        field!(read_only, "readOnly", serde_json::Value::as_bool);
        field!(
            group_history_toggle,
            "groupHistoryToggle",
            serde_json::Value::as_bool
        );
        field!(mute_end_time, "muteEndTime", number);
        field!(pinned, "pinned", number);
        field!(
            ephemeral_setting_timestamp,
            "ephemeralSettingTimestamp",
            serde_json::Value::as_f64
        );
        field!(
            ephemeral_expiration,
            "ephemeralExpiration",
            |v: &serde_json::Value| {
                if v.is_null() {
                    Some(None)
                } else {
                    v.as_u64().and_then(|n| u32::try_from(n).ok()).map(Some)
                }
            }
        );
        field!(unread_count, "unreadCount", serde_json::Value::as_i64);
        field!(disappearing_mode, "disappearingMode", |v| {
            crate::proto_json::parse::<proto::DisappearingMode>(v)
                .ok()
                .map(Box::new)
        });
        if result.unread_count.is_none()
            && let Some(n) = fields
                .get("unreadCount")
                .and_then(serde_json::Value::as_f64)
            && n.fract() == 0.0
            && (-9223372036854775808.0..9223372036854775808.0).contains(&n)
        {
            result.unread_count = Some(n as i64);
            fields.remove("unreadCount");
        }
        if fields
            .get("archived")
            .is_some_and(serde_json::Value::is_null)
        {
            result.clear_archived = true;
            fields.remove("archived");
        }
        if fields
            .get("unreadCount")
            .is_some_and(serde_json::Value::is_null)
        {
            result.clear_unread_count = true;
            fields.remove("unreadCount");
        }
        if let Some(messages) = fields.get("messages") {
            result.message_key_metadata = messages
                .get(0)
                .and_then(|entry| messages::KeyMetadata::from_key(&entry["message"]["key"]))
                .map(Box::new);
            result.messages = Some(
                messages
                    .as_array()
                    .ok_or(Error::Input("chat messages"))?
                    .iter()
                    .map(|entry| {
                        proto::WebMessageInfo::from_value(
                            entry
                                .get("message")
                                .ok_or(Error::Input("chat message envelope"))?,
                        )
                    })
                    .collect::<Result<_, _>>()?,
            );
            // Preserve future wrapper fields rather than discard them.
            let canonical = result.to_value();
            if canonical.get("messages") == Some(messages) {
                fields.remove("messages");
            }
        }
        if !fields.is_empty() {
            result.runtime_fields = Some(Box::new(fields));
        }
        Ok(result)
    }
}
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Effects {
    pub chat: Option<ChatUpdate>,
    pub mutation: Option<Mutation>,
    pub reaction: Option<ReactionUpdate>,
}
/// Derive chat and supported protocol/reaction effects for our outgoing envelopes.
/// History/app-state and encrypted response processing belongs to the receive pipeline.
pub fn effects(
    message: &proto::WebMessageInfo,
    unarchive: bool,
) -> Result<Effects, messages::Error> {
    let key = message
        .key
        .as_ref()
        .ok_or(messages::Error::Envelope("missing own message key"))?;
    if key.from_me != Some(true) {
        return Err(messages::Error::Envelope("expected own message"));
    }
    effects_received(message, unarchive)
}
/// Shared chat, edit, revoke and reaction effects after received-key cleanup.
pub fn effects_received(
    message: &proto::WebMessageInfo,
    unarchive: bool,
) -> Result<Effects, messages::Error> {
    let key = message
        .key
        .as_ref()
        .ok_or(messages::Error::Envelope("missing message key"))?;
    let remote = messages::incoming::chat_id(key)?;
    let content = relay::normalize(message.message.as_ref());
    let real = messages::incoming::is_real(message);
    let mut chat = ChatUpdate {
        id: jid::normalized_user(remote),
        ..Default::default()
    };
    let timestamp = message.message_timestamp.unwrap_or(0) as f64;
    if real {
        chat.messages = Some(vec![message.clone()]);
        chat.conversation_timestamp = Some(timestamp);
        if messages::incoming::increments_unread(message) {
            chat.unread_count = Some(1);
        }
    }
    // Upstream 7.2.3 (#3153), WAWebEphemeralSyncResponse.syncEphemeralSetting: a
    // 1:1 message's contextInfo carries the chat's disappearing setting.
    let chat_jid = jid::Jid::parse(&chat.id);
    let group = chat_jid.as_ref().is_some_and(|j| j.is_group());
    if real
        && !chat.id.is_empty()
        && !group
        && !chat_jid
            .as_ref()
            .is_some_and(|j| j.is_broadcast() || j.is_newsletter())
        && let Some(context) = messages::generation::content_context_info(content)
        && (context.expiration.is_some_and(|e| e > 0)
            || context.ephemeral_setting_timestamp.is_some())
    {
        chat.ephemeral_expiration = Some(context.expiration.filter(|e| *e != 0));
        if let Some(timestamp) = context.ephemeral_setting_timestamp {
            chat.ephemeral_setting_timestamp = Some(timestamp as f64);
        }
        if let Some(mode) = &context.disappearing_mode {
            chat.disappearing_mode = Some(Box::new(mode.clone()));
        }
    }
    if unarchive
        && (real
            || content
                .and_then(|m| m.reaction_message.as_ref())
                .and_then(|r| r.key.as_ref())
                .and_then(|k| k.from_me)
                == Some(true))
    {
        chat.archived = Some(false);
        chat.read_only = Some(false);
    }
    let mut result = Effects::default();
    if let Some(protocol) = content.and_then(|m| m.protocol_message.as_deref()) {
        use proto::message::protocol_message::Type;
        match protocol.r#type.and_then(|t| Type::try_from(t).ok()) {
            // Upstream 7.2.4 (#3163): an unscheduled message is removed like a
            // sender revoke (WAWebScheduledMsgUnscheduleHandler).
            Some(Type::Revoke | Type::MessageUnschedule) => {
                let original = protocol
                    .key
                    .as_ref()
                    .ok_or(messages::Error::Envelope("missing revoke key"))?;
                let mut target = key.clone();
                target.id = original.id.clone();
                result.mutation = Some(Mutation::Revoke {
                    key: target,
                    original_key: key.clone(),
                    key_metadata: None,
                });
            }
            Some(Type::MessageEdit) => {
                let mut target = key.clone();
                target.id = protocol.key.as_ref().and_then(|k| k.id.clone());
                result.mutation = Some(Mutation::Edit {
                    key: target,
                    message: Box::new(proto::Message {
                        edited_message: Some(Box::new(proto::message::FutureProofMessage {
                            message: protocol.edited_message.clone(),
                        })),
                        ..Default::default()
                    }),
                    // Explicit zero is a truthy protobufjs Long; absent timestamps still fall back.
                    timestamp: protocol
                        .timestamp_ms
                        .map(|v| (v as f64 / 1000.0).floor())
                        .unwrap_or(timestamp),
                    edit_timestamp_ms: protocol.timestamp_ms,
                    key_metadata: None,
                });
            }
            Some(Type::EphemeralSetting) => {
                chat.ephemeral_setting_timestamp = Some(timestamp);
                chat.ephemeral_expiration = Some(protocol.ephemeral_expiration.filter(|v| *v != 0));
            }
            // Upstream 7.2.3 (#3153): WhatsApp Web applies it to every chat but groups.
            // An explicit zero timestamp is a truthy protobufjs Long, so it is kept.
            Some(Type::EphemeralSyncResponse) if !chat.id.is_empty() && !group => {
                chat.ephemeral_setting_timestamp = Some(
                    protocol
                        .ephemeral_setting_timestamp
                        .map_or(timestamp, |t| t as f64),
                );
                chat.ephemeral_expiration = Some(protocol.ephemeral_expiration.filter(|v| *v != 0));
                if let Some(mode) = &protocol.disappearing_mode {
                    chat.disappearing_mode = Some(Box::new(mode.clone()));
                }
            }
            _ => {}
        }
    } else if let Some(reaction) = content.and_then(|m| m.reaction_message.as_ref()) {
        result.reaction = Some(ReactionUpdate {
            key: reaction.key.clone(),
            key_metadata: None,
            reaction: proto::Reaction {
                key: Some(key.clone()),
                text: reaction.text.clone(),
                grouping_key: reaction.grouping_key.clone(),
                sender_timestamp_ms: reaction.sender_timestamp_ms,
                unread: None,
            },
        });
    }
    if chat.messages.is_some() || chat.archived.is_some() || chat.ephemeral_expiration.is_some() {
        result.chat = Some(chat);
    }
    Ok(result)
}
