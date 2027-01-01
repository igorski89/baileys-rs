//! History download, inflation and chat/message/contact extraction.
mod status;
use crate::{auth::Contact, media, proto, relay, signal::mapping::Mapping};
use flate2::{Decompress, FlushDecompress, Status};
use futures_util::future::BoxFuture;
use prost::Message as _;
pub use status::{ProgressState, StatusTracker, StatusUpdate};
use std::{io::Read, sync::Arc};
use tokio_util::io::SyncIoBridge;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Media(#[from] media::Error),
    #[error(transparent)]
    Protobuf(#[from] prost::DecodeError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Inflate(#[from] flate2::DecompressError),
    #[error("truncated compressed history")]
    Truncated,
    /// Upstream's 413.
    #[error("history sync inflates beyond the size limit")]
    TooLarge,
    #[error("invalid history {0}")]
    Input(&'static str),
    #[error("history worker failed")]
    Task,
}
#[derive(Debug, Clone, PartialEq)]
pub struct Chat {
    pub conversation: proto::Conversation,
    pub last_message_recv_timestamp: Option<f64>,
    /// Buffered runtime fields that cannot be represented by Conversation.
    /// These override the protocol projection, including explicit nulls.
    pub runtime_fields: serde_json::Map<String, serde_json::Value>,
}
impl crate::proto_json::JsonField for Chat {
    fn to_value(&self) -> serde_json::Value {
        let mut value = self.conversation.to_value();
        let object = value.as_object_mut().expect("Conversation JSON object");
        if let Some(timestamp) = self.last_message_recv_timestamp {
            object.insert("lastMessageRecvTimestamp".into(), timestamp.into());
        }
        object.extend(self.runtime_fields.clone());
        value
    }
    fn from_value(value: &serde_json::Value) -> Result<Self, crate::proto_json::Error> {
        use crate::proto_json::{Error, object};
        let mut fields = object(value)?.clone();
        if !fields.get("id").is_some_and(serde_json::Value::is_string) {
            return Err(Error::Input("chat id"));
        }
        let timestamp = fields.remove("lastMessageRecvTimestamp");
        let last_message_recv_timestamp = timestamp.as_ref().and_then(serde_json::Value::as_f64);
        let candidate =
            proto::Conversation::from_value(&serde_json::Value::Object(fields.clone()))?;
        let canonical = candidate.to_value();
        let mut runtime_fields = serde_json::Map::new();
        // Do not expose protobufjs' scalar coercion (e.g. a wrapped uint32 pin
        // timestamp) as protocol data. Keep the exact runtime value instead.
        fields.retain(|name, value| {
            if canonical.get(name) == Some(value) {
                true
            } else {
                runtime_fields.insert(name.clone(), value.clone());
                false
            }
        });
        if let Some(timestamp) = timestamp
            && last_message_recv_timestamp.is_none()
        {
            runtime_fields.insert("lastMessageRecvTimestamp".into(), timestamp);
        }
        Ok(Self {
            conversation: proto::Conversation::from_value(&serde_json::Value::Object(fields))?,
            last_message_recv_timestamp,
            runtime_fields,
        })
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct Processed {
    pub chats: Vec<Chat>,
    pub contacts: Vec<Contact>,
    pub messages: Vec<proto::WebMessageInfo>,
    /// Receive metadata retained when buffered message upserts enter history.
    /// Empty for history downloaded from the protocol; otherwise message-aligned.
    pub message_metadata: Vec<Option<crate::messages::EnvelopeMetadata>>,
    pub message_runtime_fields: Vec<serde_json::Map<String, serde_json::Value>>,
    pub lid_pn_mappings: Vec<Mapping>,
    pub past_participants: Vec<proto::PastParticipants>,
    pub sync_type: i32,
    pub progress: Option<u32>,
    /// Upstream master #2438: the account's `nctSalt` this chunk carried, if
    /// not empty. Saved in the credentials, not emitted.
    pub nct_salt: Option<crate::auth::NctSalt>,
}
impl Processed {
    /// Protocol JSON with buffered runtime overrides applied.
    pub fn message_value(&self, index: usize) -> Option<serde_json::Value> {
        use crate::proto_json::JsonField;
        let mut value = self.messages.get(index)?.to_value();
        if let Some(runtime) = self.message_runtime_fields.get(index) {
            value
                .as_object_mut()
                .expect("message object")
                .extend(runtime.clone());
        }
        Some(value)
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct Set {
    pub data: Processed,
    pub is_latest: Option<bool>,
    pub chunk_order: Option<u32>,
    pub peer_data_request_session_id: Option<String>,
    /// Consolidated by the event buffer, whose set has another shape than
    /// the one processMessage emits directly.
    pub buffered: bool,
    /// Rust-only: an imported group history bundle
    /// (`Socket::import_group_history_bundle`), which upstream emits as
    /// `{chats: [], contacts: [], messages}` with no sync metadata; for a
    /// buffered set, one without a `syncType`. `data.sync_type` is then 0 and
    /// means nothing.
    pub group_history: bool,
}
impl Set {
    /// Whether this is the on-demand (type 6) answer to the request with the
    /// given id for `chat`: its session id is the request's, or, should the
    /// phone use another id, its messages are from that chat. Unverified live.
    pub fn answers(&self, request_id: &str, chat: &str) -> bool {
        self.data.sync_type == 6
            && (self.peer_data_request_session_id.as_deref() == Some(request_id)
                || self
                    .data
                    .messages
                    .iter()
                    .any(|m| m.key.as_ref().and_then(|k| k.remote_jid.as_deref()) == Some(chat)))
    }
}
fn nonempty(v: &Option<String>) -> Option<String> {
    v.as_ref().filter(|s| !s.is_empty()).cloned()
}
fn pn(id: &str) -> bool {
    id.ends_with("@s.whatsapp.net") || id.ends_with("@hosted")
}
fn lid(id: &str) -> bool {
    id.ends_with("@lid") || id.ends_with("@hosted.lid")
}
pub fn notification(
    message: Option<&proto::Message>,
) -> Option<proto::message::HistorySyncNotification> {
    relay::normalize(message)?
        .protocol_message
        .as_ref()?
        .history_sync_notification
        .clone()
}
/// Upstream master #3275's `hydrateLegacyAddOns`: newer clients attach poll
/// votes and event responses in `messageAddOns` instead of `pollUpdates` and
/// `eventResponses`. Applied oldest first, so each person ends up with only
/// their latest vote or response; the legacy fields win when present.
fn hydrate_legacy_add_ons(message: &mut proto::WebMessageInfo) {
    use proto::message_add_on::MessageAddOnType;
    if message.message_add_ons.is_empty() {
        return;
    }
    const READ: i32 = proto::web_message_info::Status::Read as i32;
    let sent_at = |add_on: &proto::MessageAddOn| {
        add_on
            .sender_timestamp_ms
            .or_else(|| {
                add_on
                    .legacy_message
                    .as_ref()?
                    .event_response_message
                    .as_ref()?
                    .timestamp_ms
            })
            .or(add_on.server_timestamp_ms)
            .unwrap_or(0)
    };
    let mut add_ons = message.message_add_ons.clone();
    add_ons.sort_by_key(sent_at);
    let author =
        |key: &proto::MessageKey| crate::messages::encrypted::key_author(Some(key), None, "me");
    if message.poll_updates.is_empty() {
        // a withdrawn (empty) vote stays, so an older vote that arrives later
        // can't bring it back
        let mut votes = indexmap::IndexMap::new();
        for add_on in &add_ons {
            let (Some(key), Some(vote)) = (
                add_on.message_add_on_key.as_ref(),
                add_on
                    .legacy_message
                    .as_ref()
                    .and_then(|l| l.poll_vote.as_ref()),
            ) else {
                continue;
            };
            if add_on.message_add_on_type != Some(MessageAddOnType::PollUpdate as i32) {
                continue;
            }
            votes.insert(
                author(key),
                proto::PollUpdate {
                    poll_update_message_key: Some(key.clone()),
                    vote: Some(vote.clone()),
                    sender_timestamp_ms: add_on.sender_timestamp_ms,
                    server_timestamp_ms: add_on.server_timestamp_ms,
                    unread: add_on.status.map(|status| status != READ),
                    metadata: add_on
                        .message_add_on
                        .as_ref()
                        .and_then(|m| m.poll_update_message.as_ref())
                        .and_then(|p| p.metadata.clone()),
                },
            );
        }
        message.poll_updates = votes.into_values().collect();
    }
    if message.event_responses.is_empty() {
        let mut responses = proto::WebMessageInfo::default();
        for add_on in &add_ons {
            let (Some(key), Some(response)) = (
                add_on.message_add_on_key.as_ref(),
                add_on
                    .legacy_message
                    .as_ref()
                    .and_then(|l| l.event_response_message.as_ref()),
            ) else {
                continue;
            };
            if add_on.message_add_on_type != Some(MessageAddOnType::EventResponse as i32) {
                continue;
            }
            let mut response = *response;
            // live responses are ordered by the sender's clock, so keep it
            // next to the server time; an explicit 0 is a truthy protobufjs Long
            if let Some(ms) = add_on.sender_timestamp_ms {
                response.timestamp_ms = Some(ms);
            }
            crate::messages::updates::update_with_event_response(
                &mut responses,
                proto::EventResponse {
                    event_response_message_key: Some(key.clone()),
                    timestamp_ms: add_on.server_timestamp_ms,
                    event_response_message: Some(response),
                    unread: Some(add_on.status != Some(READ)),
                },
            );
        }
        message.event_responses = responses.event_responses;
    }
}
pub fn process(item: &mut proto::HistorySync) -> Result<Processed, Error> {
    // Shape only, no content: which parts of the payload are present.
    tracing::debug!(
        sync_type = item.sync_type,
        chunk_order = ?item.chunk_order,
        progress = ?item.progress,
        conversations = item.conversations.len(),
        conversation_messages = item.conversations.iter().map(|c| c.messages.len()).sum::<usize>(),
        status_v3_messages = item.status_v3_messages.len(),
        pushnames = item.pushnames.len(),
        global_settings = item.global_settings.is_some(),
        recent_stickers = item.recent_stickers.len(),
        past_participants = item.past_participants.len(),
        call_log_records = item.call_log_records.len(),
        phone_number_to_lid_mappings = item.phone_number_to_lid_mappings.len(),
        accounts = item.accounts.len(),
        "history sync payload"
    );
    let mut result = Processed {
        chats: vec![],
        contacts: vec![],
        messages: vec![],
        message_metadata: vec![],
        message_runtime_fields: vec![],
        lid_pn_mappings: vec![],
        past_participants: item.past_participants.clone(),
        sync_type: item.sync_type,
        progress: item.progress,
        nct_salt: item
            .nct_salt
            .take()
            .filter(|s| !s.is_empty())
            .map(crate::auth::NctSalt),
    };
    for pair in &item.phone_number_to_lid_mappings {
        if let (Some(lid), Some(pn)) = (nonempty(&pair.lid_jid), nonempty(&pair.pn_jid)) {
            result.lid_pn_mappings.push(Mapping { lid, pn });
        }
    }
    match item.sync_type {
        0 | 2 | 3 | 6 | RECENT_CONVERSATIONS_ON_DEMAND => {
            for chat in &mut item.conversations {
                result.contacts.push(Contact {
                    id: chat.id.clone(),
                    name: nonempty(&chat.display_name)
                        .or_else(|| nonempty(&chat.name))
                        .or_else(|| nonempty(&chat.username)),
                    username: nonempty(&chat.username).map(Some),
                    lid: nonempty(&chat.lid_jid).or_else(|| nonempty(&chat.account_lid)),
                    phone_number: nonempty(&chat.pn_jid),
                    ..Default::default()
                });
                let pair = if lid(&chat.id) {
                    nonempty(&chat.pn_jid)
                        .or_else(|| {
                            chat.messages
                                .iter()
                                .filter_map(|m| m.message.as_ref())
                                .filter(|m| m.key.as_ref().and_then(|k| k.from_me) == Some(true))
                                .filter_map(|m| m.user_receipt.first().map(|r| &r.user_jid))
                                .find(|jid| pn(jid))
                                .cloned()
                        })
                        .map(|pn| Mapping {
                            lid: chat.id.clone(),
                            pn,
                        })
                } else if pn(&chat.id) {
                    nonempty(&chat.lid_jid).map(|lid| Mapping {
                        lid,
                        pn: chat.id.clone(),
                    })
                } else {
                    None
                };
                if let Some(pair) = pair {
                    result.lid_pn_mappings.push(pair);
                }
                let messages = std::mem::take(&mut chat.messages);
                let mut received = None;
                for mut record in messages {
                    // Upstream fails on a missing message before putting the
                    // first one back on the chat.
                    let message = record.message.as_mut().ok_or(Error::Input("message"))?;
                    hydrate_legacy_add_ons(message);
                    if chat.messages.is_empty() {
                        chat.messages.push(proto::HistorySyncMsg {
                            message: record.message.clone(),
                            msg_order_id: None,
                        });
                    }
                    let message = record.message.ok_or(Error::Input("message"))?;
                    let key = message.key.as_ref().ok_or(Error::Input("message key"))?;
                    if !key.from_me.unwrap_or(false) && received.is_none_or(|t| t == 0.0) {
                        received = Some(message.message_timestamp.unwrap_or(0) as f64);
                    }
                    use proto::web_message_info::StubType;
                    if matches!(
                        message
                            .message_stub_type
                            .and_then(|t| StubType::try_from(t).ok()),
                        Some(StubType::BizPrivacyModeToBsp | StubType::BizPrivacyModeToFb)
                    ) && let Some(name) = message
                        .message_stub_parameters
                        .first()
                        .filter(|s| !s.is_empty())
                    {
                        result.contacts.push(Contact {
                            id: key
                                .participant
                                .as_ref()
                                .filter(|s| !s.is_empty())
                                .or(key.remote_jid.as_ref())
                                .cloned()
                                .ok_or(Error::Input("business contact id"))?,
                            verified_name: Some(name.clone()),
                            ..Default::default()
                        });
                    }
                    result.messages.push(message);
                }
                result.chats.push(Chat {
                    conversation: chat.clone(),
                    last_message_recv_timestamp: received,
                    runtime_fields: Default::default(),
                });
            }
        }
        4 => {
            for c in &item.pushnames {
                result.contacts.push(Contact {
                    id: c.id.clone().ok_or(Error::Input("pushname id"))?,
                    notify: c.pushname.clone(),
                    ..Default::default()
                });
            }
        }
        _ => {}
    }
    Ok(result)
}
/// The most history one part may unpack to, so a small file can't fill the
/// memory; real parts are far smaller (upstream 7.3.1, dd5f5d16,
/// GHSA-9xf3-r85r-v86j and GHSA-mxpf-29q3-gxf6).
pub const HISTORY_MAX_INFLATED_BYTES: usize = 256 * 1024 * 1024;
/// Strict zlib inflation with bounded compressed input and output scratch space.
/// Like Node inflate, trailing bytes after the first zlib stream are ignored.
/// Fails with [`Error::TooLarge`] past [`HISTORY_MAX_INFLATED_BYTES`].
pub fn inflate(input: impl Read) -> Result<Vec<u8>, Error> {
    inflate_limited(input, HISTORY_MAX_INFLATED_BYTES)
}
/// As [`inflate`], failing once the output passes `max` bytes.
pub fn inflate_limited(mut input: impl Read, max: usize) -> Result<Vec<u8>, Error> {
    let mut decoder = Decompress::new(true);
    let mut compressed = [0; 64 * 1024];
    let mut scratch = [0; 64 * 1024];
    let mut output = Vec::new();
    loop {
        let read = input.read(&mut compressed)?;
        if read == 0 {
            return Err(Error::Truncated);
        }
        let mut offset = 0;
        loop {
            let before_in = decoder.total_in();
            let before_out = decoder.total_out();
            let status = decoder.decompress(
                &compressed[offset..read],
                &mut scratch,
                FlushDecompress::None,
            )?;
            let consumed = (decoder.total_in() - before_in) as usize;
            let produced = (decoder.total_out() - before_out) as usize;
            if output.len() + produced > max {
                return Err(Error::TooLarge);
            }
            output.extend_from_slice(&scratch[..produced]);
            offset += consumed;
            if status == Status::StreamEnd {
                std::io::copy(&mut input, &mut std::io::sink())?;
                return Ok(output);
            }
            if consumed == 0 && produced == 0 {
                break;
            }
            if offset == read && produced < scratch.len() {
                break;
            }
        }
    }
}
type Download = dyn Fn(
        proto::message::HistorySyncNotification,
    ) -> BoxFuture<'static, Result<proto::HistorySync, Error>>
    + Send
    + Sync;
type DownloadRaw = dyn Fn(proto::message::HistorySyncNotification) -> BoxFuture<'static, Result<Vec<u8>, Error>>
    + Send
    + Sync;
/// The inflated `HistorySync` protobuf of one history notification, exactly as
/// the phone sent it (unknown fields included). Not upstream.
#[derive(Debug, Clone, PartialEq)]
pub struct Payload {
    /// The id of the message that carried the notification.
    pub message_id: Option<String>,
    pub sync_type: Option<i32>,
    pub chunk_order: Option<u32>,
    pub peer_data_request_session_id: Option<String>,
    pub bytes: Arc<Vec<u8>>,
}
/// Upstream master's `messaging-history.error` (#3399, c9bf1ae8): a history
/// chunk could not be downloaded or decoded, and nothing of it was imported.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadFailure {
    pub sync_type: Option<i32>,
    pub chunk_order: Option<u32>,
    /// For history asked for with `fetch_message_history`, the ID it returned,
    /// when the phone included it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peer_data_request_session_id: Option<String>,
    /// Whether the failure looks like a temporary network error.
    pub retriable: bool,
    /// Attempts, the first download included.
    pub attempts: u32,
}
/// Upstream's `isHistoryNetworkError` after 2b428445: a connection refused or
/// reset, a name or route that can't be reached, or a socket that broke off;
/// not a timeout, an HTTP status or a bad MAC.
pub fn is_network_error(error: &Error) -> bool {
    // `#[error(transparent)]` hands `source()` on to the wrapped error's own
    // source, so the wrapped error is taken out first.
    let start: &(dyn std::error::Error + 'static) = match error {
        Error::Io(error) => error,
        Error::Media(media::Error::Io(error)) => error,
        Error::Media(media::Error::Http(error)) => error,
        _ => return false,
    };
    network_error_chain(start)
}
fn network_error_chain(start: &(dyn std::error::Error + 'static)) -> bool {
    use std::io::ErrorKind::*;
    let mut source = Some(start);
    while let Some(current) = source {
        if let Some(error) = current.downcast_ref::<reqwest::Error>()
            && error.is_connect()
            && !error.is_timeout()
        {
            return true;
        }
        if let Some(error) = current.downcast_ref::<std::io::Error>() {
            // A connection that broke off mid-body ends in an early EOF
            // (upstream's UND_ERR_SOCKET).
            if matches!(
                error.kind(),
                ConnectionRefused
                    | ConnectionReset
                    | ConnectionAborted
                    | NotConnected
                    | BrokenPipe
                    | NetworkUnreachable
                    | HostUnreachable
                    | UnexpectedEof
            ) {
                return true;
            }
            // An `io::Error`'s `source()` skips the error it wraps.
            if let Some(inner) = error.get_ref() {
                source = Some(inner);
                continue;
            }
        }
        source = current.source();
    }
    false
}
#[derive(Clone)]
pub struct Downloader(Arc<Download>, Option<Arc<DownloadRaw>>);
impl std::fmt::Debug for Downloader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HistoryDownloader").finish_non_exhaustive()
    }
}
impl Downloader {
    pub fn new<F, Fut>(download: F) -> Self
    where
        F: Fn(proto::message::HistorySyncNotification) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<proto::HistorySync, Error>> + Send + 'static,
    {
        Self(Arc::new(move |n| Box::pin(download(n))), None)
    }
    /// A downloader that yields the inflated protobuf bytes, so that
    /// [`download_and_process_raw`](Self::download_and_process_raw) can keep them.
    pub fn new_raw<F, Fut>(download: F) -> Self
    where
        F: Fn(proto::message::HistorySyncNotification) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Vec<u8>, Error>> + Send + 'static,
    {
        let raw: Arc<DownloadRaw> = Arc::new(move |n| Box::pin(download(n)));
        let decode = raw.clone();
        Self(
            Arc::new(move |n| {
                let raw = decode.clone();
                Box::pin(async move {
                    let bytes = raw(n).await?;
                    tokio::task::spawn_blocking(move || {
                        proto::HistorySync::decode(bytes.as_slice()).map_err(Error::from)
                    })
                    .await
                    .map_err(|_| Error::Task)?
                })
            }),
            Some(raw),
        )
    }
    pub fn from_http(client: media::HttpClient, options: media::DownloadOptions) -> Self {
        Self::from_http_with_host(client, options, Arc::new(|| None))
    }
    /// As [`from_http`](Self::from_http), with the host read at each download
    /// when `options.host` is not set.
    pub fn from_http_with_host(
        client: media::HttpClient,
        options: media::DownloadOptions,
        host: media::HostSource,
    ) -> Self {
        Self::new_raw(move |notification| {
            let client = client.clone();
            let mut options = options.clone();
            if options.host.is_none() {
                options.host = host();
            }
            async move {
                let url = media::download_url(
                    notification.direct_path.as_deref(),
                    None,
                    options.host.as_deref(),
                )?;
                let keys = media::Keys::derive(
                    notification
                        .media_key
                        .as_deref()
                        .ok_or(media::Error::MissingMediaKey)?,
                    media::MediaType::History,
                )?;
                let (output, input) = tokio::io::duplex(64 * 1024);
                let download =
                    client.download_to(&url, keys, options.range, options.headers, output);
                let inflated = async move {
                    tokio::task::spawn_blocking(move || inflate(SyncIoBridge::new(input)))
                        .await
                        .map_err(|_| Error::Task)?
                };
                let (downloaded, bytes) =
                    tokio::join!(async { download.await.map_err(Error::from) }, inflated);
                match bytes {
                    // The stream ended early: the download's own error says
                    // why (a connection that broke off is a network error,
                    // upstream's UND_ERR_SOCKET).
                    Err(Error::Truncated) => {
                        downloaded?;
                        Err(Error::Truncated)
                    }
                    // Bad data stops the inflater, which makes the download's
                    // writes fail: the inflater's error is the cause.
                    Err(error) => Err(error),
                    Ok(bytes) => {
                        downloaded?;
                        Ok(bytes)
                    }
                }
            }
        })
    }
    pub async fn download(
        &self,
        notification: proto::message::HistorySyncNotification,
    ) -> Result<proto::HistorySync, Error> {
        (self.0)(notification).await
    }
    /// As [`download_and_process_raw`](Self::download_and_process_raw), and
    /// as upstream master's `readHistoryChunk` (#3399): an initial bootstrap
    /// that isn't inline is downloaded again after a network error, up to 3
    /// attempts, 500 ms and then 1 s apart, while `open` says the connection
    /// is open. A failure that stays is returned with what to report.
    pub async fn download_and_process_retrying(
        &self,
        notification: proto::message::HistorySyncNotification,
        keep: bool,
        open: impl Fn() -> bool,
    ) -> Result<(Processed, Option<Arc<Vec<u8>>>), Box<(Error, DownloadFailure)>> {
        let bootstrap = notification.sync_type == Some(0)
            && notification.initial_hist_bootstrap_inline_payload.is_none();
        let mut attempts = 1;
        loop {
            let error = match self
                .download_and_process_raw(notification.clone(), keep)
                .await
            {
                Ok(done) => return Ok(done),
                Err(error) => error,
            };
            let mut retriable = open() && is_network_error(&error);
            if bootstrap && retriable && attempts < 3 {
                tokio::time::sleep(std::time::Duration::from_millis(500 * u64::from(attempts)))
                    .await;
                if open() {
                    attempts += 1;
                    continue;
                }
                // The connection ended during the wait: report the failure.
                retriable = false;
            }
            tracing::warn!(?error, attempts, retriable, "history chunk failed");
            return Err(Box::new((
                error,
                DownloadFailure {
                    sync_type: notification.sync_type,
                    chunk_order: notification.chunk_order,
                    peer_data_request_session_id: notification.peer_data_request_session_id.clone(),
                    retriable,
                    attempts,
                },
            )));
        }
    }
    pub async fn download_and_process(
        &self,
        notification: proto::message::HistorySyncNotification,
    ) -> Result<Processed, Error> {
        Ok(self.download_and_process_raw(notification, false).await?.0)
    }
    /// As [`download_and_process`](Self::download_and_process), and with `keep`
    /// also the inflated bytes, when they are available: from an inline payload,
    /// or from a downloader made with [`new_raw`](Self::new_raw) or
    /// [`from_http`](Self::from_http).
    pub async fn download_and_process_raw(
        &self,
        notification: proto::message::HistorySyncNotification,
        keep: bool,
    ) -> Result<(Processed, Option<Arc<Vec<u8>>>), Error> {
        let inline = notification.initial_hist_bootstrap_inline_payload.clone();
        let (mut history, raw) = match (inline, &self.1) {
            (Some(bytes), _) => {
                let bytes = tokio::task::spawn_blocking(move || inflate(bytes.as_slice()))
                    .await
                    .map_err(|_| Error::Task)??;
                decode_kept(bytes, keep).await?
            }
            (None, Some(raw)) if keep => decode_kept(raw(notification).await?, true).await?,
            _ => (self.download(notification).await?, None),
        };
        let processed = tokio::task::spawn_blocking(move || process(&mut history))
            .await
            .map_err(|_| Error::Task)??;
        Ok((processed, raw))
    }
}
async fn decode_kept(
    bytes: Vec<u8>,
    keep: bool,
) -> Result<(proto::HistorySync, Option<Arc<Vec<u8>>>), Error> {
    let bytes = Arc::new(bytes);
    let decoded = bytes.clone();
    let history = tokio::task::spawn_blocking(move || {
        proto::HistorySync::decode(decoded.as_slice()).map_err(Error::from)
    })
    .await
    .map_err(|_| Error::Task)??;
    Ok((history, keep.then_some(bytes)))
}
/// The sync type answering a `RecentConversationsOnDemandRequest`, handled like
/// `ON_DEMAND`. Upstream does not process it.
pub const RECENT_CONVERSATIONS_ON_DEMAND: i32 = 9;
type ShouldSync = dyn Fn(&proto::message::HistorySyncNotification) -> bool + Send + Sync;
#[derive(Clone)]
pub struct Policy(Arc<ShouldSync>);
impl Default for Policy {
    fn default() -> Self {
        Self::new(|n| n.sync_type != Some(2))
    }
}
impl std::fmt::Debug for Policy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HistoryPolicy").finish_non_exhaustive()
    }
}
impl Policy {
    pub fn new<F: Fn(&proto::message::HistorySyncNotification) -> bool + Send + Sync + 'static>(
        predicate: F,
    ) -> Self {
        Self(Arc::new(predicate))
    }
    pub fn should_process(&self, n: &proto::message::HistorySyncNotification) -> bool {
        (self.0)(n)
            && n.sync_type
                .is_some_and(|t| (0..=6).contains(&t) || t == RECENT_CONVERSATIONS_ON_DEMAND)
    }
}

/// The peer request upstream's fetchMessageHistory sends to the phone for
/// messages older than the given one.
/// Upstream master #3286's `fetchRecentConversations` request: the phone's
/// most recent chats with their latest messages (WhatsApp Web asks for 10
/// of each). The answer is a set with the sync type
/// `RECENT_CONVERSATIONS_ON_DEMAND`.
/// Whether a history notification answers one of our own requests
/// (`ON_DEMAND` or `RECENT_CONVERSATIONS_ON_DEMAND`).
pub fn is_on_demand(sync_type: Option<i32>) -> bool {
    matches!(sync_type, Some(6 | 9))
}
pub fn recent_conversations_request(
    conversation_count: u32,
    messages_per_conversation: u32,
) -> proto::message::PeerDataOperationRequestMessage {
    use proto::message::{PeerDataOperationRequestType, peer_data_operation_request_message};
    proto::message::PeerDataOperationRequestMessage {
        peer_data_operation_request_type: Some(
            PeerDataOperationRequestType::RecentConversationsOnDemandRequest as i32,
        ),
        recent_conversations_on_demand_request: Some(
            peer_data_operation_request_message::RecentConversationsOnDemandRequest {
                conversation_count: Some(conversation_count),
                messages_per_conversation: Some(messages_per_conversation),
            },
        ),
        ..Default::default()
    }
}
pub fn on_demand_request(
    count: i32,
    oldest: &proto::MessageKey,
    oldest_timestamp_ms: i64,
) -> proto::message::PeerDataOperationRequestMessage {
    use proto::message::{PeerDataOperationRequestType, peer_data_operation_request_message};
    proto::message::PeerDataOperationRequestMessage {
        peer_data_operation_request_type: Some(
            PeerDataOperationRequestType::HistorySyncOnDemand as i32,
        ),
        history_sync_on_demand_request: Some(
            peer_data_operation_request_message::HistorySyncOnDemandRequest {
                chat_jid: oldest.remote_jid.clone(),
                oldest_msg_from_me: oldest.from_me,
                oldest_msg_id: oldest.id.clone(),
                oldest_msg_timestamp_ms: Some(oldest_timestamp_ms),
                on_demand_msg_count: Some(count),
                ..Default::default()
            },
        ),
        ..Default::default()
    }
}

/// Upstream master #3604: the largest notification kept in the credentials.
pub const MAX_KEPT_NOTIFICATION_BYTES: usize = 64 * 1024;
/// Upstream master #3604: how often a kept chunk is started, the first time
/// included.
pub const MAX_STARTS: u32 = 3;

/// Upstream master #3604's history session (`sessions` in
/// `pending-history.ts`), one per auth store: a logout ends it, and chunks of
/// an ended session stop at their next step.
#[derive(Debug, Default)]
pub struct Session {
    /// Bumped by a logout; a chunk started under an older one is inactive.
    pub generation: u64,
    /// The chunks being processed.
    pub open: std::collections::HashSet<String>,
    /// Whether a chunk of a conversation sync was reported in this session.
    pub reported: bool,
    /// Rust-only: conversation chunks finished after their connection's
    /// actor ended, whose record waits for the next login.
    pub unrecorded: std::collections::HashSet<String>,
}
impl Session {
    /// A logout: what was started stops, and the next login starts afresh.
    pub fn end(&mut self) {
        self.generation += 1;
        self.open.clear();
        self.reported = false;
        self.unrecorded.clear();
    }
}
