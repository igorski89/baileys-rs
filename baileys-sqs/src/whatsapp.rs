//! The socket operations the connector uses, behind a trait so commands and
//! media handling can be exercised without a WhatsApp server.
use baileys_rs::{
    auth::SqliteAuthStore,
    group_history::StoredMessage,
    groups::AdminReport,
    media::DownloadOptions,
    messages::generation::{Content, Modifiers},
    proto,
    socket::{
        SendGroupHistoryOptions, SendGroupHistoryResult, SendOptions, Socket, presence::Presence,
    },
};
use std::future::Future;
use std::pin::Pin;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// The account's own identity, as upstream's `sock.user`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct User {
    pub id: String,
    pub lid: Option<String>,
}

pub trait WhatsApp: Send + Sync {
    fn user(&self) -> Option<User>;
    fn send_message<'a>(
        &'a self,
        jid: &'a str,
        content: Content,
        modifiers: Modifiers,
        options: SendOptions,
    ) -> BoxFuture<'a, Result<Option<proto::WebMessageInfo>>>;
    fn presence_subscribe<'a>(&'a self, jid: &'a str) -> BoxFuture<'a, Result<()>>;
    fn send_presence_update<'a>(
        &'a self,
        presence: Presence,
        jid: &'a str,
    ) -> BoxFuture<'a, Result<()>>;
    fn read_messages<'a>(&'a self, keys: Vec<proto::MessageKey>) -> BoxFuture<'a, Result<()>>;
    /// `requestPlaceholderResend(key)`: ask the primary phone to resend a
    /// message's content. The request id, `RESOLVED` when the content came
    /// in meanwhile, or `None` when a request for it is still pending.
    fn request_resend<'a>(
        &'a self,
        key: proto::MessageKey,
    ) -> BoxFuture<'a, Result<Option<String>>>;
    /// The chat's other identity from `signalRepository.lidMapping`: the
    /// phone number for a LID, the LID for a phone number, as a user JID.
    fn alternate_jid<'a>(&'a self, jid: &'a str) -> BoxFuture<'a, Result<Option<String>>>;
    /// Whether the chat is addressed by LIDs: a group's addressing mode, or
    /// for a 1:1 chat whether the contact has a LID. `None` when unknown.
    fn lid_addressed<'a>(&'a self, jid: &'a str) -> BoxFuture<'a, Result<Option<bool>>>;
    /// `downloadMediaMessage(msg, 'buffer', {})`: no reupload request.
    fn download_media<'a>(
        &'a self,
        message: &'a proto::WebMessageInfo,
    ) -> BoxFuture<'a, Result<Vec<u8>>>;
    /// `requestPairingCode(phone)`: the code to enter on the phone.
    fn request_pairing_code<'a>(&'a self, phone: &'a str) -> BoxFuture<'a, Result<String>>;
    /// `groupAllowAdminReports(jid, allow)` (upstream 7.3.0).
    fn group_allow_admin_reports<'a>(
        &'a self,
        jid: &'a str,
        allow: bool,
    ) -> BoxFuture<'a, Result<()>>;
    /// `groupFetchAdminReports(jid)` (upstream 7.3.0).
    fn group_fetch_admin_reports<'a>(
        &'a self,
        jid: &'a str,
    ) -> BoxFuture<'a, Result<Vec<AdminReport>>>;
    /// `groupReportMessageToAdmins(jid, messageId)` (upstream 7.3.0).
    fn group_report_message_to_admins<'a>(
        &'a self,
        jid: &'a str,
        message_id: &'a str,
    ) -> BoxFuture<'a, Result<()>>;
    /// `resetGroupSenderKeyMemory(jid)` (upstream 7.2.0).
    fn reset_group_sender_key_memory<'a>(&'a self, jid: &'a str) -> BoxFuture<'a, Result<()>>;
    /// `sendGroupHistory(jid, receivers, messages, options)` (upstream 7.3.1).
    fn send_group_history<'a>(
        &'a self,
        jid: &'a str,
        receivers: Vec<String>,
        messages: Vec<StoredMessage>,
        options: SendGroupHistoryOptions,
    ) -> BoxFuture<'a, Result<SendGroupHistoryResult>>;
}

/// A connected baileys-rs socket and its credential store.
#[derive(Clone)]
pub struct Live {
    pub socket: Socket,
    pub store: SqliteAuthStore,
}

impl WhatsApp for Live {
    fn request_pairing_code<'a>(&'a self, phone: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move { Ok(self.socket.request_pairing_code(phone, None).await?) })
    }

    fn group_allow_admin_reports<'a>(
        &'a self,
        jid: &'a str,
        allow: bool,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { Ok(self.socket.group_allow_admin_reports(jid, allow).await?) })
    }

    fn group_fetch_admin_reports<'a>(
        &'a self,
        jid: &'a str,
    ) -> BoxFuture<'a, Result<Vec<AdminReport>>> {
        Box::pin(async move { Ok(self.socket.group_fetch_admin_reports(jid).await?) })
    }

    fn group_report_message_to_admins<'a>(
        &'a self,
        jid: &'a str,
        message_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            Ok(self
                .socket
                .group_report_message_to_admins(jid, message_id)
                .await?)
        })
    }

    fn reset_group_sender_key_memory<'a>(&'a self, jid: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { Ok(self.socket.reset_group_sender_key_memory(jid).await?) })
    }

    fn send_group_history<'a>(
        &'a self,
        jid: &'a str,
        receivers: Vec<String>,
        messages: Vec<StoredMessage>,
        options: SendGroupHistoryOptions,
    ) -> BoxFuture<'a, Result<SendGroupHistoryResult>> {
        Box::pin(async move {
            Ok(self
                .socket
                .send_group_history(jid, &receivers, &messages, options)
                .await?)
        })
    }

    fn user(&self) -> Option<User> {
        let me = self.store.load_credentials().ok()?.me.clone()?;
        Some(User {
            id: me.id,
            lid: me.lid,
        })
    }

    fn send_message<'a>(
        &'a self,
        jid: &'a str,
        content: Content,
        modifiers: Modifiers,
        options: SendOptions,
    ) -> BoxFuture<'a, Result<Option<proto::WebMessageInfo>>> {
        Box::pin(async move {
            Ok(self
                .socket
                .send_message(jid, &content, &modifiers, options)
                .await?)
        })
    }

    fn presence_subscribe<'a>(&'a self, jid: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { Ok(self.socket.presence_subscribe(jid).await?) })
    }

    fn send_presence_update<'a>(
        &'a self,
        presence: Presence,
        jid: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            Ok(self
                .socket
                .send_presence_update(presence, Some(jid))
                .await?)
        })
    }

    fn read_messages<'a>(&'a self, keys: Vec<proto::MessageKey>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { Ok(self.socket.read_messages(&keys).await?) })
    }

    fn request_resend<'a>(
        &'a self,
        key: proto::MessageKey,
    ) -> BoxFuture<'a, Result<Option<String>>> {
        Box::pin(async move { Ok(self.socket.request_placeholder_resend(&key, None).await?) })
    }

    fn alternate_jid<'a>(&'a self, jid: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        Box::pin(async move {
            let Some(parsed) = baileys_rs::jid::Jid::parse(jid) else {
                return Ok(None);
            };
            let lid = parsed.is_lid_user();
            if !lid && !parsed.is_pn_user() {
                return Ok(None);
            }
            let mapping = self.socket.lid_mapping();
            let jid = jid.to_owned();
            let alternate = tokio::task::spawn_blocking(move || {
                if lid {
                    mapping.get_pn_for_lid(&jid)
                } else {
                    mapping.get_lid_for_pn(&jid)
                }
            })
            .await??;
            Ok(alternate.map(|jid| baileys_rs::jid::normalized_user(&jid)))
        })
    }

    fn lid_addressed<'a>(&'a self, jid: &'a str) -> BoxFuture<'a, Result<Option<bool>>> {
        Box::pin(async move {
            let Some(parsed) = baileys_rs::jid::Jid::parse(jid) else {
                return Ok(None);
            };
            if parsed.is_group() {
                let metadata = self.socket.group_metadata(jid).await?;
                return Ok(Some(
                    metadata.addressing_mode == baileys_rs::groups::AddressingMode::Lid,
                ));
            }
            if parsed.is_lid_user() {
                return Ok(Some(true));
            }
            if !parsed.is_pn_user() {
                return Ok(None);
            }
            Ok(Some(self.alternate_jid(jid).await?.is_some()))
        })
    }

    fn download_media<'a>(
        &'a self,
        message: &'a proto::WebMessageInfo,
    ) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            let mut message = message.clone();
            let (writer, mut reader) = tokio::io::duplex(64 * 1024);
            let collect = tokio::spawn(async move {
                let mut buffer = vec![];
                tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut buffer)
                    .await
                    .map(|_| buffer)
            });
            self.socket
                .download_media_message_to(
                    &mut message,
                    &DownloadOptions::default(),
                    writer,
                    false,
                    None,
                )
                .await?;
            Ok(collect.await??)
        })
    }
}
