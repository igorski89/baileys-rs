//! Sending group history (upstream 7.3.1's `sendGroupHistory` in
//! `Socket/messages-send.ts`, roadmap track 12): like WhatsApp's "Send
//! message history", recent group messages go to new members as an
//! encrypted `group-history` upload named by a `messageHistoryBundle`,
//! sent pairwise to the receivers and our other devices
//! (WAWebSendGroupDirectJob), then a `messageHistoryNotice` to the group.
//! Baileys keeps no message store, so the caller passes the messages.
use super::{Error, RelayOptions, Socket};
use crate::{
    group_history::{self as gh, StoredMessage},
    groups, jid, media,
    messages::generation,
    proto,
};
use base64::Engine as _;

/// Upstream's `SendGroupHistoryOptions`, with what Rust needs besides.
#[derive(Debug, Clone)]
pub struct SendGroupHistoryOptions {
    /// Send the `messageHistoryNotice` to the whole group once the server
    /// acknowledged the bundle, so other members know these receivers got
    /// the history (default true, as WA Web).
    pub send_notice: bool,
    /// At most this many messages (default and WA Web's limit: 100; larger
    /// values are capped).
    pub limit: Option<usize>,
    /// Only messages newer than this many seconds (default and WA Web's
    /// limit: 30 days; larger values are capped); must be a positive number
    /// (400).
    pub time_limit_seconds: Option<f64>,
    /// The upload's timeout (upstream's `mediaUploadTimeoutMs`).
    pub media_upload_timeout: Option<std::time::Duration>,
    /// Messages pinned in the group, most recently pinned first; the latest
    /// pin, when older than the window and not media, goes in as an
    /// out-of-window pin.
    pub pinned_messages: Vec<StoredMessage>,
    /// Comments on the shared messages; those whose parent is not bundled
    /// are left out (WA Web fills none yet).
    pub comment_messages: Vec<StoredMessage>,
    /// The chat theme message (WA Web fills none yet).
    pub theme_message: Option<StoredMessage>,
    /// Options added to shared polls (`pollAddOptionMessage` with a
    /// `messageAssociation.parentMessageKey` naming the poll).
    pub poll_add_option_messages: Vec<StoredMessage>,
    /// The group as the caller knows it (upstream's `cachedGroupMetadata`):
    /// used to name the receivers when it knows every one of them, otherwise
    /// the group is fetched. The bundle itself always goes by the live
    /// member list.
    pub cached_group_metadata: Option<groups::Metadata>,
    /// Rust-only: the uploader, instead of the socket's own.
    pub uploader: Option<media::UploadFunction>,
    /// Rust-only: the media key, instead of `Config::media_preparation_hooks`.
    pub media_hooks: Option<media::PreparationHooks>,
    /// Rust-only: the clock and bundle secret, instead of
    /// `Config::generation_hooks`.
    pub hooks: Option<generation::GenerationHooks>,
}
impl Default for SendGroupHistoryOptions {
    fn default() -> Self {
        Self {
            send_notice: true,
            limit: None,
            time_limit_seconds: None,
            media_upload_timeout: None,
            pinned_messages: vec![],
            comment_messages: vec![],
            theme_message: None,
            poll_add_option_messages: vec![],
            cached_group_metadata: None,
            uploader: None,
            media_hooks: None,
            hooks: None,
        }
    }
}
impl SendGroupHistoryOptions {
    /// Upstream's options object as JSON: `sendNotice` (only `false` turns
    /// it off), `limit`, `timeLimitSeconds`, `mediaUploadTimeoutMs`,
    /// `pinnedMessages`, `commentMessages`, `themeMessage` and
    /// `pollAddOptionMessages` (upstream-shaped `WAMessage`s, see
    /// [`StoredMessage::from_value`]). `limit` is read as JavaScript's
    /// `slice` would: a fraction is cut off, anything below 1 (or `null`)
    /// shares nothing. `timeLimitSeconds: null` is not a number (400), as
    /// upstream.
    pub fn from_json(value: &serde_json::Value) -> Result<Self, generation::Error> {
        use serde_json::Value;
        let invalid = |field: &str| generation::Error::Json(format!("invalid option {field}"));
        let mut result = Self::default();
        let Some(options) = value.as_object() else {
            return if value.is_null() {
                Ok(result)
            } else {
                Err(invalid("object"))
            };
        };
        result.send_notice = options.get("sendNotice") != Some(&Value::Bool(false));
        if let Some(limit) = options.get("limit") {
            result.limit = Some(match limit {
                Value::Null => 0,
                // Cut toward zero; below zero is zero.
                Value::Number(n) => n.as_f64().unwrap_or(0.0) as usize,
                _ => return Err(invalid("limit")),
            });
        }
        if let Some(limit) = options.get("timeLimitSeconds") {
            result.time_limit_seconds = Some(match limit {
                Value::Null => f64::NAN,
                Value::Number(n) => n.as_f64().unwrap_or(f64::NAN),
                _ => return Err(invalid("timeLimitSeconds")),
            });
        }
        if let Some(ms) = options.get("mediaUploadTimeoutMs").filter(|v| !v.is_null()) {
            let ms = ms
                .as_f64()
                .filter(|ms| ms.is_finite() && *ms >= 0.0)
                .ok_or_else(|| invalid("mediaUploadTimeoutMs"))?;
            result.media_upload_timeout = Some(std::time::Duration::from_millis(ms as u64));
        }
        let messages = |name: &str| -> Result<Vec<StoredMessage>, generation::Error> {
            match options.get(name) {
                None | Some(Value::Null) => Ok(vec![]),
                Some(Value::Array(items)) => items
                    .iter()
                    .map(|item| {
                        StoredMessage::from_value(item)
                            .map_err(|e| generation::Error::Json(format!("{name}: {e}")))
                    })
                    .collect(),
                Some(_) => Err(invalid(name)),
            }
        };
        result.pinned_messages = messages("pinnedMessages")?;
        result.comment_messages = messages("commentMessages")?;
        result.poll_add_option_messages = messages("pollAddOptionMessages")?;
        if let Some(theme) = options.get("themeMessage").filter(|v| !v.is_null()) {
            result.theme_message = Some(
                StoredMessage::from_value(theme)
                    .map_err(|e| generation::Error::Json(format!("themeMessage: {e}")))?,
            );
        }
        Ok(result)
    }
}

/// Upstream's `SendGroupHistoryResult`.
#[derive(Debug)]
pub struct SendGroupHistoryResult {
    /// The `messageHistoryBundle` message, sent to the receivers and our
    /// other devices only. SERVER_ACK when the notice waited for its ack,
    /// PENDING otherwise.
    pub bundle: proto::WebMessageInfo,
    /// The `messageHistoryNotice` sent to the group, unless `send_notice`
    /// was off or it failed.
    pub notice: Option<proto::WebMessageInfo>,
    /// Set when the server accepted the bundle but relaying the notice
    /// failed; the notice's own ack is not waited for.
    pub notice_error: Option<Error>,
    /// Keys of the in-window messages that went into the bundle, newest
    /// first (not pins, comments, the theme or poll options).
    pub shared_message_keys: Vec<proto::MessageKey>,
}
impl SendGroupHistoryResult {
    /// Upstream's result as JSON: `bundle` and `notice` as protobufjs
    /// `WebMessageInfo`s, `sharedMessageKeys`, and `noticeError` as its
    /// message (upstream: an `Error`, which `JSON.stringify` writes as `{}`).
    pub fn to_json(&self) -> serde_json::Value {
        use crate::proto_json::{self, JsonField};
        let mut value = serde_json::json!({
            "bundle": proto_json::protobuf(|| self.bundle.to_value()),
            "sharedMessageKeys": self
                .shared_message_keys
                .iter()
                .map(|k| proto_json::protobuf(|| k.to_value()))
                .collect::<Vec<_>>(),
        });
        if let Some(notice) = &self.notice {
            value["notice"] = proto_json::protobuf(|| notice.to_value());
        }
        if let Some(error) = &self.notice_error {
            value["noticeError"] = serde_json::json!({"message": error.to_string()});
        }
        value
    }
}

/// Upstream's `resolveGroupDirectRecipients`: each receiver as the group
/// names it (its participant ID, so a LID group gets LIDs), found by its ID,
/// LID or phone number; those that are not members are left out.
pub(super) fn resolve_receivers(
    receivers: &[String],
    participants: &[groups::Participant],
) -> Vec<String> {
    let mut result: Vec<String> = vec![];
    for receiver in receivers {
        let found = participants.iter().find(|p| {
            [&p.id, &p.lid, &p.phone_number]
                .into_iter()
                .any(|jid| jid.as_deref().is_some_and(|jid| same_user(jid, receiver)))
        });
        if let Some(id) = found.map(|p| jid::normalized_user(p.id.as_deref().unwrap_or("")))
            && !result.contains(&id)
        {
            result.push(id);
        }
    }
    result
}
/// Upstream #3567's `groupDirectAccount`: the account a JID belongs to,
/// so that a phone number and a LID with the same digits are told apart and a
/// hosted device belongs to its account. Empty for a JID that doesn't decode.
pub(super) fn group_direct_account(address: &str) -> String {
    jid::Jid::parse(address)
        .map(|j| crate::devices::cache_key(&j.user, &j.server))
        .unwrap_or_default()
}
/// Upstream #3567's `isSameGroupDirectAccount` (two undecodable JIDs are no
/// match, where 7.3.1's `areJidsSameUser` matched them).
pub(super) fn same_user(a: &str, b: &str) -> bool {
    let account = group_direct_account(a);
    !account.is_empty() && account == group_direct_account(b)
}

impl Socket {
    /// Send recent group messages to new members, like WhatsApp's "Send
    /// message history" (upstream 7.3.1's `sendGroupHistory`). Of
    /// `messages`, the ones WA Web would share (last 30 days, at most 100,
    /// supported types; see [`gh::select_messages`]) are packed into a
    /// `GroupHistory` bundle, zlib compressed, encrypted and uploaded as
    /// `group-history` media. The `messageHistoryBundle` goes to the
    /// receivers and our other devices only, pairwise; once the server
    /// acknowledges it, a `messageHistoryNotice` goes to the whole group.
    ///
    /// WhatsApp only lets admins send history, or every member when the
    /// group's `member_share_group_history_mode` is `all_member_share`.
    /// Nothing remembers who already got the history: every call sends to
    /// every receiver given.
    ///
    /// Errors, with upstream's statuses and messages
    /// ([`Error::status_code`]): not a group, no receivers, none of them a
    /// member, a bad `time_limit_seconds` or nothing to share (400); too
    /// many records or too large (413); a message that expired while the
    /// bundle was built, or a receiver that left before the bundle went out
    /// (409); an upload without a direct path (502); a receiver none of
    /// whose devices could be encrypted for (500); an error ack for the
    /// bundle. A failed notice is `notice_error` in the result.
    pub async fn send_group_history(
        &self,
        group: &str,
        receivers: &[String],
        messages: &[StoredMessage],
        options: SendGroupHistoryOptions,
    ) -> Result<SendGroupHistoryResult, Error> {
        if !jid::Jid::parse(group).is_some_and(|j| j.is_group()) {
            return Err(
                gh::Error::Invalid("group history can only be sent to a group".into()).into(),
            );
        }
        if receivers.is_empty() {
            return Err(gh::Error::Invalid("no history receivers given".into()).into());
        }
        // A list from before a receiver joined must not refuse them, so a
        // list that doesn't know every receiver is read again.
        let knows_all = |metadata: &groups::Metadata| {
            receivers.iter().all(|r| {
                !resolve_receivers(std::slice::from_ref(r), &metadata.participants).is_empty()
            })
        };
        let metadata = match options.cached_group_metadata.clone().filter(knows_all) {
            Some(metadata) => metadata,
            None => self.group_metadata(group).await?,
        };
        let history_receivers = resolve_receivers(receivers, &metadata.participants);
        if history_receivers.is_empty() {
            return Err(gh::Error::Invalid(
                "none of the receivers is a participant of the group".into(),
            )
            .into());
        }
        let hooks = options
            .hooks
            .clone()
            .unwrap_or_else(|| self.inner.generation_hooks.clone());
        let now = || -> Result<u64, Error> { Ok((hooks.get().now_ms()? / 1000).max(0) as u64) };
        let selection_now = now()?;
        let group_owned = group.to_owned();
        let SendGroupHistoryOptions {
            limit,
            time_limit_seconds,
            pinned_messages,
            comment_messages,
            theme_message,
            poll_add_option_messages,
            ..
        } = &options;
        let (messages, pinned_messages, comment_messages, theme_message, poll_add_option_messages) = (
            messages.to_vec(),
            pinned_messages.clone(),
            comment_messages.clone(),
            theme_message.clone(),
            poll_add_option_messages.clone(),
        );
        let (limit, time_limit_seconds) = (*limit, *time_limit_seconds);
        let prepared = tokio::task::spawn_blocking(move || {
            gh::prepare(
                &group_owned,
                &messages,
                &gh::Selection {
                    limit,
                    time_limit_seconds,
                    pinned_messages: &pinned_messages,
                    comment_messages: &comment_messages,
                    theme_message: theme_message.as_ref(),
                    poll_add_option_messages: &poll_add_option_messages,
                },
                selection_now,
            )
        })
        .await
        .map_err(|_| Error::Task)??;
        let media_hooks = options
            .media_hooks
            .clone()
            .unwrap_or_else(|| self.inner.media_preparation_hooks.clone());
        let media_key = media_hooks.get().media_key()?;
        let compressed = prepared.compressed.clone();
        let encrypted = tokio::task::spawn_blocking(move || {
            media::EncryptedFile::encrypt_with(
                std::io::Cursor::new(compressed),
                media::MediaType::GroupHistory,
                media_key,
                false,
            )
        })
        .await
        .map_err(|_| Error::Task)??;
        // A message whose timer ran out while the bundle was built is not uploaded.
        let upload_now = now()?;
        if prepared
            .records
            .iter()
            .any(|m| gh::is_expired_disappearing(&m.info, upload_now))
        {
            return Err(gh::Error::Conflict(
                "a bundled message expired while the bundle was built",
            )
            .into());
        }
        let hash =
            base64::engine::general_purpose::STANDARD.encode(encrypted.metadata.file_enc_sha256);
        let upload_options = media::UploadOptions {
            timeout: options.media_upload_timeout,
            ..Default::default()
        };
        let path = encrypted.encrypted.path().to_owned();
        let uploaded = match &options.uploader {
            Some(uploader) => uploader
                .get()
                .upload_media(path, media::MediaType::GroupHistory, hash, upload_options)
                .await
                .map_err(Error::from)?,
            None => {
                self.upload_media(
                    &path,
                    media::MediaType::GroupHistory,
                    &hash,
                    &upload_options,
                )
                .await?
            }
        };
        // The encrypted file is deleted here, as upstream unlinks it.
        let media::EncryptedFile {
            encrypted: file,
            media_key,
            metadata: file_metadata,
            ..
        } = encrypted;
        drop(file);
        // The bundle has no field for a full URL.
        let Some(direct_path) = uploaded.direct_path.filter(|p| !p.is_empty()) else {
            return Err(gh::Error::NoDirectPath.into());
        };
        let history_metadata = proto::message::MessageHistoryMetadata {
            history_receivers: history_receivers.clone(),
            // The time of the oldest bundled message.
            oldest_message_timestamp: prepared
                .selected
                .last()
                .and_then(|m| m.info.message_timestamp)
                .map(|t| t as i64),
            message_count: Some(prepared.selected.len() as i64),
            ..Default::default()
        };
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let user_jid = credentials.me_id()?.to_owned();
        let me_lid = credentials
            .me
            .as_ref()
            .and_then(|me| me.lid.clone())
            .filter(|lid| !lid.is_empty());
        let bundle_secret = hooks.get().message_secret()?;
        let tokens = gh::reporting_tokens(
            &prepared.encoded,
            &bundle_secret,
            &jid::normalized_user(me_lid.as_deref().unwrap_or(&user_jid)),
            group,
        )?;
        let generation_options = generation::Options {
            user_jid: user_jid.clone(),
            timestamp_seconds: Some(upload_now),
            ..Default::default()
        };
        let mut bundle = generation::from_content(
            group,
            proto::Message {
                message_history_bundle: Some(Box::new(proto::message::MessageHistoryBundle {
                    mimetype: Some(gh::MIMETYPE.into()),
                    file_sha256: Some(file_metadata.file_sha256.to_vec()),
                    file_enc_sha256: Some(file_metadata.file_enc_sha256.to_vec()),
                    media_key: Some(media_key.to_vec()),
                    direct_path: Some(direct_path),
                    media_key_timestamp: Some(upload_now as i64),
                    message_history_metadata: Some(history_metadata.clone()),
                    ..Default::default()
                })),
                message_context_info: Some(proto::MessageContextInfo {
                    message_secret: Some(bundle_secret),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &generation_options,
        )?;
        let mut relay = RelayOptions {
            message_id: bundle.key.as_ref().and_then(|k| k.id.clone()),
            // WAWebSendHistoryBundleAction: the notice only follows an
            // acknowledged bundle.
            await_server_ack: options.send_notice,
            ..Default::default()
        };
        relay
            .stanza
            .additional_nodes
            .extend(gh::reporting_node(&tokens));
        Box::pin(self.relay_message_with(
            group,
            bundle.message.clone().unwrap_or_default(),
            relay,
            Some(&history_receivers),
            None,
        ))
        .await?;
        if options.send_notice {
            bundle.status = Some(proto::web_message_info::Status::ServerAck as i32);
        }
        if let Some(sender) = &self.inner.own_messages {
            let _ = sender.send(bundle.clone());
        }
        let mut result = SendGroupHistoryResult {
            shared_message_keys: prepared
                .selected
                .iter()
                .map(|m| m.info.key.clone().unwrap_or_default())
                .collect(),
            bundle,
            notice: None,
            notice_error: None,
        };
        if !options.send_notice {
            return Ok(result);
        }
        let notice = generation::from_content(
            group,
            proto::Message {
                message_history_notice: Some(Box::new(proto::message::MessageHistoryNotice {
                    message_history_metadata: Some(history_metadata),
                    ..Default::default()
                })),
                ..Default::default()
            },
            &generation::Options {
                user_jid,
                timestamp_seconds: Some(now()?),
                ..Default::default()
            },
        )?;
        // The notice is an ordinary sender-key send to the group.
        let sent = Box::pin(self.relay_message(
            group,
            notice.message.clone().unwrap_or_default(),
            RelayOptions {
                message_id: notice.key.as_ref().and_then(|k| k.id.clone()),
                ..Default::default()
            },
        ))
        .await;
        if let Err(error) = sent {
            // The bundle is delivered; the failure is reported, not lost.
            tracing::warn!(
                ?error,
                group,
                bundle = ?result.bundle.key.as_ref().and_then(|k| k.id.as_deref()),
                "failed to send the group history notice"
            );
            result.notice_error = Some(error);
            return Ok(result);
        }
        if let Some(sender) = &self.inner.own_messages {
            let _ = sender.send(notice.clone());
        }
        result.notice = Some(notice);
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use crate::groups::Participant;

    fn member(id: &str, lid: Option<&str>, pn: Option<&str>) -> Participant {
        Participant {
            id: Some(id.into()),
            lid: lid.map(Into::into),
            phone_number: pn.map(Into::into),
            username: None,
            admin: None,
            ..Default::default()
        }
    }

    /// Upstream #3567: a receiver is found by its account, so a phone
    /// number with a member's LID digits is no member.
    #[test]
    fn receivers_are_found_by_account_not_by_digits() {
        let members = [
            member("200@lid", None, Some("300@s.whatsapp.net")),
            member("400@lid", None, None),
        ];
        let resolve = |r: &str| super::resolve_receivers(&[r.to_owned()], &members);
        assert_eq!(resolve("200@s.whatsapp.net"), Vec::<String>::new());
        assert_eq!(resolve("300@lid"), Vec::<String>::new());
        assert_eq!(resolve("200:3@lid"), ["200@lid"]);
        assert_eq!(resolve("200@hosted.lid"), ["200@lid"]);
        assert_eq!(resolve("300@s.whatsapp.net"), ["200@lid"]);
        assert_eq!(resolve("not a jid"), Vec::<String>::new());
        assert!(!super::same_user("x", "y"));
    }
}
