//! Upstream 7.3.1's `MessageSecretStore` (`Utils/message-secret-store.ts`):
//! the `messageSecret` of messages we send, receive and sync, kept in the
//! auth store so add-ons to them (poll votes, event responses, encrypted
//! reactions and comments, edits, bot replies) decrypt without the caller's
//! `get_message`. Records live in `SqliteAuthStore`'s `message_secrets` table.
//!
//! Writes are synchronous (upstream writes behind, on the next tick) and every
//! call runs under the store's lock, so a read always sees the writes and
//! deletes before it. Storage errors are logged and never returned: like
//! upstream's, these calls never fail message processing. They block on the
//! database, so async callers run them on a blocking executor.
use crate::{
    auth::{MessageSecretRecord, SqliteAuthStore},
    proto,
};
use indexmap::IndexMap;

/// Records written in one transaction, upstream's `WRITE_CHUNK_SIZE`.
pub const WRITE_CHUNK_SIZE: usize = 500;
/// WhatsApp Web deletes status messages, and with them their secrets, 24 hours
/// after they were posted.
pub const STATUS_LIFETIME_S: u64 = 24 * 60 * 60;
const SECRET_LENGTH: usize = 32;

/// `jidDecode`'s user: before `@`, without agent or device; `None` without `@`.
pub(crate) fn decoded_user(jid: &str) -> Option<&str> {
    let (combined, _) = jid.split_once('@')?;
    let user = combined.split(':').next().unwrap_or("");
    Some(user.split('_').next().unwrap_or(""))
}
/// Upstream's `toPlainJid`: a user or chat JID without device or agent, hosted
/// domains on their plain server, `c.us` as `s.whatsapp.net`; empty for a
/// string that is no JID.
pub fn plain_jid(jid: &str) -> String {
    let Some(user) = decoded_user(jid) else {
        return String::new();
    };
    if jid.ends_with("@hosted.lid") {
        return format!("{user}@lid");
    }
    if jid.ends_with("@hosted") {
        return format!("{user}@s.whatsapp.net");
    }
    let server = jid.split_once('@').map_or("", |(_, server)| server);
    format!(
        "{user}@{}",
        if server == "c.us" {
            "s.whatsapp.net"
        } else {
            server
        }
    )
}
/// Upstream's `escapeIdPart`: `%xx` for the id separator `_` and every
/// character a file-based key store may rewrite (`:` `/` `\` and the
/// Windows-reserved ones), control characters and `%` itself.
pub fn escape_id_part(part: &str) -> String {
    let mut out = String::with_capacity(part.len());
    for c in part.chars() {
        if matches!(
            c,
            '%' | '_' | ':' | '/' | '\\' | '<' | '>' | '"' | '|' | '?' | '*'
        ) || ('\u{0}'..='\u{1f}').contains(&c)
        {
            out.push_str(&format!("%{:02x}", c as u32));
        } else {
            out.push(c);
        }
    }
    out
}
fn present(value: Option<&str>) -> Option<&str> {
    value.filter(|v| !v.is_empty())
}
/// Upstream's `getMessageSecretKeyId`: the record id of a message, chat,
/// sender and message id joined with `_`, each a plain JID and escaped. For our
/// own messages the sender is `me`, our PN user. `None` when the key is
/// incomplete, or ours and `me` is unknown.
pub fn key_id(key: &proto::MessageKey, me: Option<&str>) -> Option<String> {
    let id = present(key.id.as_deref())?;
    let remote = present(key.remote_jid.as_deref())?;
    let chat = plain_jid(remote);
    let sender = if key.from_me == Some(true) {
        present(me)
    } else {
        present(key.participant.as_deref()).or(Some(remote))
    };
    let sender = sender.map(plain_jid).unwrap_or_default();
    if chat.is_empty() || sender.is_empty() {
        return None;
    }
    Some(format!(
        "{}_{}_{}",
        escape_id_part(&chat),
        escape_id_part(&sender),
        escape_id_part(id)
    ))
}
/// Upstream's `getEphemeralExpiration`: the disappearing-message timer in the
/// context info of a message's content, in seconds.
pub fn ephemeral_expiration(message: Option<&proto::Message>) -> Option<u64> {
    let content = crate::relay::normalize(message);
    crate::messages::generation::content_context_info(content)?
        .expiration
        .filter(|e| *e != 0)
        .map(u64::from)
}
/// Upstream's `getExpiry`: when WhatsApp Web would delete the message, and so
/// its secret. 24 hours after posting for a status, after the timer for a
/// disappearing message, never otherwise.
pub fn expiry(
    key: &proto::MessageKey,
    timestamp_s: Option<u64>,
    ephemeral_s: Option<u64>,
) -> Option<u64> {
    let ts = timestamp_s.filter(|t| *t != 0)?;
    if key.remote_jid.as_deref() == Some(crate::jid::STORIES_JID) {
        return Some(ts + STATUS_LIFETIME_S);
    }
    ephemeral_s.filter(|e| *e != 0).map(|e| ts + e)
}
/// Upstream's `getMessageSecret`: `messageContextInfo.messageSecret`, or the
/// same field inside future-proof wrappers.
pub fn message_secret(message: Option<&proto::Message>) -> Option<&[u8]> {
    let outer = message?
        .message_context_info
        .as_ref()
        .and_then(|c| c.message_secret.as_deref());
    outer.or_else(|| {
        crate::relay::normalize(message)?
            .message_context_info
            .as_ref()?
            .message_secret
            .as_deref()
    })
}
/// Upstream's `getRevokedMessageKey`: the revoked message's key from our side.
/// The revoke carries it from the revoker's side: an admin revoke names the
/// original sender as participant, otherwise the revoker is the sender.
pub fn revoked_key(
    revoke: &proto::MessageKey,
    target: &proto::MessageKey,
    me_id: Option<&str>,
    me_lid: Option<&str>,
) -> proto::MessageKey {
    let same =
        |a: Option<&str>, b: Option<&str>| a.and_then(decoded_user) == b.and_then(decoded_user);
    if let Some(sender) = present(target.participant.as_deref()) {
        let revoker = present(revoke.participant.as_deref()).or(revoke.remote_jid.as_deref());
        if !same(Some(sender), revoker) {
            let is_me = same(Some(sender), me_id)
                || (present(me_lid).is_some() && same(Some(sender), me_lid));
            return proto::MessageKey {
                remote_jid: revoke.remote_jid.clone(),
                id: target.id.clone(),
                from_me: Some(is_me),
                participant: Some(sender.to_owned()),
            };
        }
    }
    proto::MessageKey {
        id: target.id.clone(),
        ..revoke.clone()
    }
}

/// A stored parent, upstream's `MessageAddonParent` as the store returns it.
#[derive(Clone, PartialEq, Eq)]
pub struct Parent {
    pub message_secret: Vec<u8>,
    /// The parent's send time, for the message-edit window.
    pub timestamp_s: Option<u64>,
}
impl std::fmt::Debug for Parent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Parent")
            .field("timestamp_s", &self.timestamp_s)
            .finish_non_exhaustive()
    }
}
impl Drop for Parent {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.message_secret);
    }
}

/// The LID or PN alternate of a plain user JID, from the LID mapping;
/// `None` when unknown.
pub type Alternate<'a> = &'a dyn Fn(&str) -> Option<String>;

/// Upstream's `MessageSecretStore` over the auth store's table.
#[derive(Clone)]
pub struct Store {
    auth: SqliteAuthStore,
}
impl Store {
    pub fn new(auth: SqliteAuthStore) -> Self {
        Self { auth }
    }
    /// The record a message would be stored with, merged with the one in
    /// memory as upstream does (`remember`); `None` when nothing is to be
    /// written. `batch` holds records prepared earlier in the same call.
    fn prepare(
        &self,
        batch: &IndexMap<String, MessageSecretRecord>,
        key: &proto::MessageKey,
        message: Option<&proto::Message>,
        timestamp_s: Option<u64>,
        ephemeral_s: Option<u64>,
        me: Option<&str>,
    ) -> Option<(String, MessageSecretRecord)> {
        let remote = present(key.remote_jid.as_deref())?;
        if remote.ends_with("@newsletter") {
            return None;
        }
        let secret = message_secret(message).filter(|s| s.len() == SECRET_LENGTH)?;
        let id = key_id(key, me)?;
        // As upstream's default parameter: only a missing timer comes from
        // the message; an explicit 0 is none.
        let ephemeral_s = ephemeral_s.or_else(|| ephemeral_expiration(message));
        let existing = batch
            .get(&id)
            .cloned()
            .or_else(|| self.auth.message_secret_in_memory(&id));
        let same = existing.as_ref().filter(|e| e.secret == secret);
        // A later pass of the same message may add the send time or expiry
        // the first one lacked.
        let ts = timestamp_s
            .filter(|t| *t != 0)
            .or_else(|| same.and_then(|e| e.timestamp_s));
        let record = MessageSecretRecord {
            secret: secret.to_vec(),
            timestamp_s: ts,
            expires_at_s: expiry(key, ts, ephemeral_s)
                .or_else(|| same.and_then(|e| e.expires_at_s)),
        };
        // The same message often passes twice: when sent and as our own upsert.
        if same.is_some_and(|e| {
            e.timestamp_s == record.timestamp_s && e.expires_at_s == record.expires_at_s
        }) {
            return None;
        }
        Some((id, record))
    }
    fn write(&self, records: IndexMap<String, MessageSecretRecord>) {
        let records: Vec<_> = records.into_iter().collect();
        for chunk in records.chunks(WRITE_CHUNK_SIZE) {
            if let Err(error) = self.auth.put_message_secrets(chunk) {
                tracing::warn!(
                    ?error,
                    count = chunk.len(),
                    "failed to store message secrets"
                );
            }
        }
    }
    /// Store the secret of one message, if it carries one (upstream's
    /// `remember`). Without `ephemeral_s`, the timer comes from the message;
    /// `Some(0)` means none.
    pub fn remember(
        &self,
        key: &proto::MessageKey,
        message: Option<&proto::Message>,
        timestamp_s: Option<u64>,
        ephemeral_s: Option<u64>,
        me: Option<&str>,
    ) {
        let mut batch = IndexMap::new();
        if let Some((id, record)) = self.prepare(&batch, key, message, timestamp_s, ephemeral_s, me)
        {
            batch.insert(id, record);
        }
        self.write(batch);
    }
    /// Store the secrets of received or synced messages, in chunks of
    /// [`WRITE_CHUNK_SIZE`] (upstream's `rememberMessages`).
    pub fn remember_messages<'a>(
        &self,
        messages: impl IntoIterator<Item = &'a proto::WebMessageInfo>,
        me: Option<&str>,
    ) {
        let mut batch = IndexMap::new();
        for message in messages {
            let Some(key) = message.key.as_ref() else {
                continue;
            };
            let ephemeral = message
                .ephemeral_duration
                .filter(|e| *e != 0)
                .map(u64::from);
            if let Some((id, record)) = self.prepare(
                &batch,
                key,
                message.message.as_ref(),
                message.message_timestamp,
                ephemeral,
                me,
            ) {
                batch.shift_remove(&id);
                batch.insert(id, record);
            }
        }
        self.write(batch);
    }
    /// The stored parent of a message key (upstream's `get`). A record whose
    /// message has expired at `now_s` is deleted; a secret that is not 32
    /// bytes is a miss.
    pub fn get(&self, key: &proto::MessageKey, me: Option<&str>, now_s: u64) -> Option<Parent> {
        let id = key_id(key, me)?;
        let record = match self.auth.message_secret(&id) {
            Ok(record) => record?,
            Err(error) => {
                tracing::warn!(?error, "failed to read stored message secret");
                return None;
            }
        };
        if record.expires_at_s.is_some_and(|e| e <= now_s) {
            self.delete(&[id]);
            return None;
        }
        (record.secret.len() == SECRET_LENGTH).then(|| Parent {
            message_secret: record.secret.clone(),
            timestamp_s: record.timestamp_s,
        })
    }
    fn delete(&self, ids: &[String]) {
        if ids.is_empty() {
            return;
        }
        match self.auth.delete_message_secrets(ids) {
            Ok(count) => tracing::debug!(count, "deleted message secrets"),
            Err(error) => tracing::warn!(?error, "failed to delete message secrets"),
        }
    }
    /// Every form of a user or chat JID: itself and its LID/PN alternate.
    fn forms(jid: &str, alternate: Alternate<'_>) -> Vec<String> {
        let plain = plain_jid(jid);
        if plain.is_empty() {
            return vec![];
        }
        let alt = if plain.ends_with("@lid") || plain.ends_with("@s.whatsapp.net") {
            alternate(&plain)
                .map(|a| plain_jid(&a))
                .filter(|a| !a.is_empty())
        } else {
            None
        };
        match alt {
            Some(alt) if alt != plain => vec![plain, alt],
            _ => vec![plain],
        }
    }
    /// The ids a message key may be stored under (upstream's `idsOf`).
    fn ids_of(
        &self,
        key: &proto::MessageKey,
        me: Option<&str>,
        alternate: Alternate<'_>,
    ) -> Vec<String> {
        let (Some(id), Some(remote)) = (
            present(key.id.as_deref()),
            present(key.remote_jid.as_deref()),
        ) else {
            return vec![];
        };
        let chats = Self::forms(remote, alternate);
        let group = remote.ends_with("@g.us");
        let from_me = key.from_me == Some(true);
        let participant = present(key.participant.as_deref());
        if group && !from_me && participant.is_none() {
            // The sender is unknown: every record with this id in the chat.
            let msg = escape_id_part(id);
            let mut ids = vec![];
            for chat in &chats {
                match self
                    .auth
                    .message_secret_ids_of_message(&escape_id_part(chat), &msg)
                {
                    Ok(found) => ids.extend(found),
                    Err(error) => tracing::warn!(?error, "failed to list message secrets"),
                }
            }
            return ids;
        }
        let senders: Vec<Option<String>> = if from_me {
            vec![me.map(str::to_owned)]
        } else {
            Self::forms(participant.unwrap_or(remote), alternate)
                .into_iter()
                .map(Some)
                .collect()
        };
        let mut ids = vec![];
        for chat in &chats {
            for sender in &senders {
                // In a 1:1 chat the other side is both chat and sender, so
                // their forms move together.
                if !group && !from_me && Some(chat) != sender.as_ref() {
                    continue;
                }
                let key = proto::MessageKey {
                    remote_jid: Some(chat.clone()),
                    participant: sender.clone(),
                    from_me: key.from_me,
                    id: Some(id.to_owned()),
                };
                if let Some(id) = key_id(&key, me) {
                    ids.push(id);
                }
            }
        }
        ids
    }
    /// Delete the secrets of these messages, under every LID/PN form of their
    /// chat and sender (upstream's `forget`). A group key without a
    /// participant deletes every sender's record of that message.
    pub fn forget(&self, keys: &[proto::MessageKey], me: Option<&str>, alternate: Alternate<'_>) {
        let mut ids: Vec<String> = vec![];
        for key in keys {
            for id in self.ids_of(key, me, alternate) {
                if !ids.contains(&id) {
                    ids.push(id);
                }
            }
        }
        self.delete(&ids);
    }
    /// Delete the secrets of a chat, in both its forms (upstream's
    /// `forgetChat`). With `until_s` (not 0), records of messages sent after
    /// it are kept; records without a send time go too.
    pub fn forget_chat(&self, jid: &str, until_s: Option<i64>, alternate: Alternate<'_>) {
        // A negative bound is a range that no message with a send time is in.
        let until = until_s.filter(|u| *u != 0).map(|u| u.max(0) as u64);
        for chat in Self::forms(jid, alternate) {
            if let Err(error) = self
                .auth
                .delete_chat_message_secrets(&escape_id_part(&chat), until)
            {
                tracing::warn!(?error, "failed to delete message secrets of chat");
            }
        }
    }
    /// Apply an app-state mutation that deletes messages: delete for me,
    /// clear chat and delete chat (upstream's `applySyncAction`). A REMOVE,
    /// which retracts a mutation, and every other action change nothing.
    pub fn apply_sync_action(
        &self,
        mutation: &crate::app_state::ChatMutation,
        me: Option<&str>,
        alternate: Alternate<'_>,
    ) {
        if mutation.operation == proto::syncd_mutation::SyncdOperation::Remove as i32 {
            return;
        }
        let action = mutation.sync_action.value.as_ref();
        let part = |i: usize| present(mutation.index.get(i).and_then(|v| v.as_str()));
        let (kind, jid, msg_id, from_me, participant) =
            (part(0), part(1), part(2), part(3), part(4));
        let Some(jid) = jid else {
            return;
        };
        if action.is_some_and(|a| a.delete_message_for_me_action.is_some())
            || kind == Some("deleteMessageForMe")
        {
            let Some(msg_id) = msg_id else {
                return;
            };
            let key = proto::MessageKey {
                remote_jid: Some(jid.to_owned()),
                id: Some(msg_id.to_owned()),
                from_me: Some(from_me == Some("1")),
                participant: participant.filter(|p| *p != "0").map(str::to_owned),
            };
            self.forget(&[key], me, alternate);
            return;
        }
        let clear = action.and_then(|a| a.clear_chat_action.as_ref());
        let delete = action.and_then(|a| a.delete_chat_action.as_ref());
        if clear.is_some()
            || kind == Some("clearChat")
            || delete.is_some()
            || kind == Some("deleteChat")
        {
            // Upstream master 6ea7170c, ported early: the clear keeps starred
            // messages (WAWebClearChatSync index). Which ones is not known
            // here, so every secret of the chat stays, or votes on a starred
            // poll could no longer be read.
            if kind == Some("clearChat") && msg_id == Some("0") {
                return;
            }
            let range = clear
                .and_then(|c| c.message_range.as_ref())
                .or_else(|| delete.and_then(|d| d.message_range.as_ref()));
            // A present int64 is a protobufjs Long, truthy even when zero.
            let bound =
                range.and_then(|r| r.last_message_timestamp.or(r.last_system_message_timestamp));
            self.forget_chat(jid, bound, alternate);
        }
    }
}
