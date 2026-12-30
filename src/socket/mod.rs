//! Async WhatsApp WebSocket connection with exclusive Noise ownership and IQ routing.
pub mod acks;
mod actor;
mod addon_send;
mod addons;
mod app_state;
mod business;
mod calls;
mod chat_assignment;
mod chats;
mod communities;
pub use business::{ProductCreate, ProductUpdate};
mod channels;
pub mod dispatch;
mod event_responses;
mod events;
mod group_effects;
mod group_history;
mod group_history_send;
mod group_sender_keys;
mod groups;
mod inbox;
mod incoming_messages;
mod incoming_receipts;
pub mod initial_sync;
mod lid_learning;
mod lifecycle;
pub(crate) use lid_learning::{
    add_pair as lid_pair, group_metadata_pairs as lid_learning_group_pairs,
};
pub use lifecycle::{Disconnect, SocketStatus};
mod media;
mod message_secrets;
mod newsletters;
mod notifications;
pub mod presence;
mod protocol_messages;
mod proxy;
mod queue;
mod receipts;
mod relay;
mod retries;
mod retry_recipients;
mod scheduled;
mod send;
pub mod startup;
mod supervisor;
mod username;
use crate::{
    auth::{self, Credentials, SqliteAuthStore},
    binary::{self, BinaryNode},
    connection::{self, PayloadConfig},
    crypto, defaults,
    noise::{self, NoiseHandler},
    proto,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::{FutureExt as _, SinkExt, StreamExt};
pub use group_history_send::{SendGroupHistoryOptions, SendGroupHistoryResult};
pub use notifications::IdentityChange;
use prost::Message;
pub use relay::{RelayOptions, ServerProps};
pub use send::{SendOptions, send_metadata};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::{broadcast, mpsc, oneshot, watch},
    time::timeout,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{self, client::IntoClientRequest},
};

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error(transparent)]
    Call(#[from] crate::calls::Error),
    #[error(transparent)]
    Notification(#[from] crate::notifications::Error),
    #[error(transparent)]
    Chat(#[from] crate::chats::Error),
    #[error(transparent)]
    Mex(#[from] crate::newsletters::Error),
    #[error(transparent)]
    Username(#[from] crate::username::Error),
    #[error(transparent)]
    Scheduled(#[from] crate::scheduled::SendError),
    /// A channel operation refused before it was sent, or by the server.
    #[error(transparent)]
    Channel(#[from] crate::channels::Error),
    #[error(transparent)]
    Wam(#[from] crate::wam::Error),
    #[error(transparent)]
    EventBuffer(#[from] crate::event_buffer::Error),
    #[error(transparent)]
    EventJson(#[from] crate::proto_json::Error),
    #[error("socket event projection failed: {0}")]
    EventProjection(String),
    #[error(transparent)]
    History(#[from] crate::history::Error),
    /// A group history bundle that can't be imported, with upstream's status.
    #[error(transparent)]
    GroupHistory(#[from] crate::group_history::Error),
    #[error(transparent)]
    AppState(#[from] crate::app_state::Error),
    #[error(transparent)]
    Media(#[from] crate::media::Error),
    #[error("media connection query failed: {0}")]
    MediaConnection(Arc<Error>),
    #[error(transparent)]
    Auth(#[from] auth::Error),
    #[error(transparent)]
    Signal(#[from] crate::signal::Error),
    #[error(transparent)]
    Message(#[from] crate::messages::Error),
    #[error(transparent)]
    Generation(#[from] crate::messages::generation::Error),
    #[error(transparent)]
    Relay(#[from] crate::relay::Error),
    #[error(transparent)]
    Retry(#[from] crate::retry::Error),
    #[error(transparent)]
    Receipt(#[from] crate::receipts::Error),
    #[error(transparent)]
    USync(#[from] crate::usync::Error),
    #[error(transparent)]
    Group(#[from] crate::groups::Error),
    #[error(transparent)]
    Connection(#[from] connection::Error),
    #[error(transparent)]
    Noise(#[from] noise::Error),
    #[error(transparent)]
    Binary(#[from] binary::Error),
    #[error(transparent)]
    Crypto(#[from] crypto::Error),
    #[error(transparent)]
    Protobuf(#[from] prost::DecodeError),
    #[error("websocket operation failed: {0}")]
    WebSocket(#[from] tungstenite::Error),
    #[error("proxy connection failed: {0}")]
    Proxy(String),
    #[error("operation timed out")]
    Timeout,
    /// The connection ended with this code; `connection::disconnect_reason` names them.
    #[error("connection closed ({0})")]
    Closed(u16),
    #[error("invalid socket configuration")]
    Config,
    #[error("too many pending queries")]
    PendingLimit,
    /// A query's answer didn't arrive in time (408), as upstream 7.1.0's
    /// `{ msgId, timeoutMs }` data. Other timeouts are `Timeout`.
    #[error("Timed out waiting for response to query {msg_id}")]
    QueryTimeout { msg_id: String, timeout_ms: u64 },
    /// A query was sent with a tag already waiting for its answer (409).
    #[error("duplicate in-flight query tag {msg_id}")]
    DuplicateQuery { msg_id: String },
    #[error("event receiver lagged by {0} events")]
    EventLagged(u64),
    #[error("blocking auth task failed")]
    Task,
    #[error("pre-key upload failed")]
    PreKeyUpload,
    #[error("Pre-key upload timeout")]
    PreKeyUploadTimeout,
    #[error("encrypt/get digest returned no digest node")]
    DigestMissing,
    #[error("malformed <{0}> in the pre-key digest")]
    DigestMalformed(&'static str),
    #[error("invite message has no expiration")]
    InviteExpiration,
    #[error("catalog result has no product")]
    MissingProduct,
    #[error("message tag counter exhausted")]
    TagExhausted,
}
impl Error {
    /// Errors that end the connection wherever they occur: a deliberate close,
    /// a broken transport or encryption, or a timeout of the connection itself.
    pub(crate) fn ends_connection(&self) -> bool {
        matches!(
            self,
            Self::Closed(_)
                | Self::WebSocket(_)
                | Self::Noise(_)
                | Self::Proxy(_)
                | Self::Timeout
                | Self::TagExhausted
        )
    }
    pub fn status_code(&self) -> Option<u16> {
        match self {
            Self::Timeout | Self::QueryTimeout { .. } | Self::PreKeyUploadTimeout => Some(408),
            Self::DuplicateQuery { .. } => Some(409),
            Self::History(crate::history::Error::Media(error)) => error.status_code(),
            Self::GroupHistory(error) => error.status(),
            Self::AppState(crate::app_state::Error::Media(error)) => error.status_code(),
            Self::AppState(crate::app_state::Error::Transport { status_code, .. }) => *status_code,
            Self::AppState(crate::app_state::Error::Modification(_)) => Some(400),
            Self::AppState(
                crate::app_state::Error::NotSynchronized
                | crate::app_state::Error::AssignmentsNotSynchronized
                | crate::app_state::Error::IncompleteSync,
            ) => Some(409),
            Self::Media(error) => error.status_code(),
            Self::MediaConnection(error) => error.status_code(),
            Self::Receipt(error) => Some(error.status_code()),
            Self::Chat(error) => Some(error.status_code()),
            Self::Mex(error) => Some(error.status_code()),
            Self::Username(_) => Some(400),
            Self::Scheduled(e) => Some(e.status_code()),
            Self::Channel(e) => Some(e.status_code()),
            Self::Closed(code) => Some(*code),
            Self::Auth(e) => e.status_code(),
            Self::Signal(e) => e.status_code(),
            Self::Relay(e) => e.status_code(),
            Self::Generation(e) => e.status_code(),
            Self::USync(e) => e.status_code(),
            Self::Group(e) => Some(e.status_code()),
            Self::Binary(binary::Error::Stanza { code, .. }) => {
                code.and_then(|n| n.try_into().ok())
            }
            _ => None,
        }
    }
    fn disconnect_code(&self) -> u16 {
        self.status_code().unwrap_or(500)
    }
}
#[derive(Debug, Clone)]
pub struct Config {
    pub url: String,
    /// Reach the WebSocket through this proxy: `http://`, `socks5://` or `socks5h://`,
    /// optionally with `user:password@`. Media requests use `media_http` instead.
    pub proxy: Option<String>,
    pub origin: String,
    pub headers: BTreeMap<String, String>,
    pub payload: PayloadConfig,
    pub noise: noise::Config,
    pub connect_timeout: Duration,
    pub query_timeout: Duration,
    pub keep_alive_interval: Duration,
    pub qr_timeout: Option<Duration>,
    pub max_pending_queries: usize,
    pub event_capacity: usize,
    pub initialize_session: bool,
    /// Fetch server properties, the blocklist and privacy settings on connection open.
    /// Enabled by default, matching upstream.
    pub fire_init_queries: bool,
    /// Native opt-out for the connection-open presence announcement. Defaults to true.
    pub announce_presence_on_connect: bool,
    /// Announce available (true) or unavailable (false) when the connection opens.
    /// A saved self name is required for either announcement.
    pub mark_online_on_connect: bool,
    /// Sender filter for incoming stanzas; server stanzas bypass it.
    pub should_ignore_jid: presence::IgnoreJid,
    pub devices: crate::devices::Config,
    pub patch_message_before_sending: crate::relay::MessagePatch,
    pub enable_recent_message_cache: bool,
    pub max_msg_retry_count: u64,
    pub enable_auto_session_recreation: bool,
    /// Continue a retry receipt's count from the highest `<enc count>` of
    /// the message when this socket has no count of its own for it, e.g.
    /// after a restart (upstream master #3301, WAWebHandleMsgSendReceipt).
    /// Off by default: it changes the `count` our retry receipts carry.
    pub seed_retry_count_from_message: bool,
    /// Upstream master #3125's `recentMessageCache.groupReconnectScope`:
    /// give the same scope to every socket of one linked account to keep
    /// recent group messages and group-status markers, which answer retry
    /// receipts, across reconnects (`Socket::connect` makes a new socket
    /// each time). Needs `enable_recent_message_cache`. Off (`None`) by
    /// default.
    pub group_reconnect_scope: Option<crate::retry::GroupReconnectScope>,
    /// When the server acks a 1:1 send with a `phash` (it knows devices the
    /// send didn't go to), look both device lists up again and send the
    /// message to the devices it missed, with `device_fanout="false"`
    /// (upstream master #3483, WAWebSendUserMsgJob / WAWebResendUserMsg).
    /// Off by default: it adds a stanza to existing sends.
    pub send_to_missed_devices: bool,
    /// Replace our group sender key when a member who holds it leaves or is
    /// removed, removes a device, reinstalls WhatsApp (identity change) or
    /// changes their number, so they can't read later messages with it; the
    /// next send to the group gives a new key to every device. A resend
    /// carries the key only to a device listed as holding it. An identity
    /// change also drops the user's cached devices, or, when it arrived
    /// offline, deletes their sessions (upstream master #3298, 53e1d2bc).
    /// On by default since 2026-12-30, as upstream master has no switch for
    /// it (`messages-send.ts:518`, `messages-recv.ts:2079`, `:3402`); `false`
    /// keeps 7.3.1's key until our own changes.
    pub rotate_group_sender_keys: bool,
    /// Group and status receipts name their time by status, as upstream
    /// master ad4b9dd9 does: a played receipt is `playedTimestamp` (7.3.1
    /// said `readTimestamp`), and a sender receipt or one without a whole
    /// positive time gives no `message-receipt.update`. Off by default: it
    /// changes the shape of an existing event.
    pub receipt_fields_by_status: bool,
    pub process_receipts: bool,
    /// Automatically process incoming calls, including offline calls.
    pub process_calls: bool,
    /// Optional asynchronous offer cache. External providers remain owned by the caller
    /// and are never closed or cleared when the socket closes.
    pub call_offer_cache: Option<crate::calls::Cache>,
    /// Prepared media fetched from a URL is kept here so it is not uploaded again.
    pub media_cache: Option<crate::cache::Cache<Vec<u8>>>,
    /// Retry counters kept in a caller-supplied store instead of the built-in one.
    pub msg_retry_counter_cache: Option<crate::cache::Cache<u64>>,
    /// Pending placeholder resends, each with the message data it was requested for.
    pub placeholder_resend_cache: Option<crate::cache::Cache<Option<crate::messages::Envelope>>>,
    /// Scheduled messages waiting for their reveal key, and keys that came first
    /// (upstream 7.2.4's `scheduledMessageCache`). Default: in memory, 30 days.
    pub scheduled_message_cache: Option<crate::cache::Cache<crate::scheduled::Entry>>,
    pub process_messages: bool,
    pub send_active_receipts: bool,
    /// Report a view-once message the server delivers to this companion as
    /// `<unavailable type="view_once_unavailable_fanout"/>`, which upstream
    /// acks and drops without an event, as an upsert without content: like
    /// the `view_once` placeholder, with `is_view_once` and its
    /// `unavailable_type` in the key metadata. Off by default (upstream);
    /// the acknowledgement is unchanged and no resend is requested.
    pub report_view_once_fanout: bool,
    /// Upsert every message WhatsApp keeps off linked devices (view-once,
    /// "Restricted chat"/ACP, hosted accounts, bot fanout, or a `<bot>`
    /// child) as a stub `["Message absent from node", <reason>]`, view-once
    /// ones with `is_view_once`, acked without asking the phone (upstream
    /// master #3271). Off by default: without it only `sender_drop` and
    /// hosted messages get a stub naming the reason, ACP and bot-child ones
    /// the plain "absent" stub, a `view_once` placeholder is upserted
    /// without a stub, and the other kinds are acked without an event. Wins over
    /// `report_view_once_fanout`.
    pub report_withheld_messages: bool,
    /// Send receipts to `status@broadcast` as WhatsApp Web does (upstream
    /// master #3279): `class="status"`, `read-self` for a read of a PSA
    /// status (user `0`), and `peer_participant_pn` on a read of a LID
    /// poster's status when its number is known. Off by default: they go
    /// as before, without these. The group-status half of #3279 (status
    /// ids remembered for later reads, 799ed303) is not ported.
    pub status_read_receipts: bool,
    pub retry_request_delay: Duration,
    /// Time allowed for a pre-key upload with its retries before whatever waits
    /// on it moves on; the upload itself is not cancelled.
    pub pre_key_upload_timeout: Duration,
    pub process_media_notifications: bool,
    pub process_app_state_notifications: bool,
    /// Automatically process group, picture, account-sync and device-list notifications,
    /// including offline ones. Disable to dispatch raw Node events with handle_notification.
    pub process_notifications: bool,
    /// Looks up a message by key, as upstream's `getMessage`. Retry receipts are
    /// answered from it when the retry cache misses, by re-sending the message from
    /// this account, so it must only return messages this account sent
    /// (`key.from_me`), as upstream 7.0.2 asks. For a group or status retry,
    /// `key.participant` is the device asking. Group messages go again only to
    /// members, but after a restart nothing says who got a status: an app that
    /// sends statuses to selected people should return `None` for anyone else
    /// (upstream 7.3.1).
    pub get_message: crate::relay::MessageLookup,
    pub generation_hooks: crate::messages::generation::GenerationHooks,
    pub link_previews: LinkPreviewConfig,
    pub emit_own_events: bool,
    /// Rust-only: every received message is kept in the store, in the
    /// transaction that used its keys, until its event's
    /// [`crate::messages::own::Receipt`] is let go; one the process lost
    /// before that is delivered again on the next connect as
    /// [`Event::MessagesReplayed`] (DURABLE_INBOX.md). Kept messages older than this are dropped on connect, with a warning.
    pub durable_inbox_max_age: Duration,
    pub media_http: Option<crate::media::HttpClient>,
    /// Upload hosts tried before the ones the server lists.
    pub custom_upload_hosts: Vec<crate::media::UploadHost>,
    /// Verify the LTHash MACs of app-state patches and snapshots. Off by default.
    pub app_state_mac_verification: MacVerification,
    /// Retries of the storage commit that ends an app-state synchronization.
    pub transaction: TransactionOptions,
    pub media_preparation_hooks: crate::media::PreparationHooks,
    pub history_policy: crate::history::Policy,
    pub history_downloader: Option<crate::history::Downloader>,
    /// Also emit each processed history notification's inflated protobuf as
    /// `Event::HistorySyncPayload`, for callers that keep everything. Off by
    /// default (not upstream). A custom `history_downloader` must be made with
    /// `Downloader::new_raw` for downloaded payloads to be kept.
    pub emit_history_payloads: bool,
    /// Also emit each decrypted incoming message's protobuf, unknown fields
    /// included, as `Event::RawMessage`, for callers that keep everything or
    /// want to see what this schema drops. Off by default (not upstream). The
    /// bytes hold what events hide, such as key shares, so protect them like
    /// the session itself.
    pub emit_raw_messages: bool,
    /// Decrypt received add-ons that use a parent's message secret, as
    /// upstream 7.3.1 does, and emit them: poll votes and event responses as
    /// `messages.update`, encrypted reactions as `messages.reaction`, secret
    /// event, message and poll edits as edits, and an encrypted comment as a
    /// second `messages.upsert` of the decrypted comment. Their parent keys
    /// are moved into our perspective by `incoming::clean_with_addons`, which
    /// changes the keys inside the envelope's own upsert. The parent's secret
    /// comes from the message-secret store, then from `get_message`. Off by
    /// default (Rust-only switch): event responses then keep the 7.0.2 path
    /// and nothing else is decrypted.
    pub decrypt_addons: bool,
    /// Receive group history bundles as upstream 7.3.1 does: a new link
    /// advertises `supportGroupHistory` (unless `payload.history_sync_config`
    /// is set), the empty `<enc type="skmsg" mediatype="group_history">` a
    /// bundle carries beside its pairwise `<enc>` is skipped rather than
    /// failing as undecryptable, so the bundle arrives as a `messages.upsert`
    /// (where it was a CIPHERTEXT stub answered with a retry receipt), and a
    /// change of who may share a group's history is emitted as
    /// `groups.update` with `memberShareGroupHistoryMode`. On by default, as
    /// upstream always does it (off before 2026-12-27; set `false` for that). Importing is
    /// [`Socket::import_group_history_bundle`] or `auto_import_group_history`.
    pub receive_group_history: bool,
    /// Import each received group history bundle that lists us, after its
    /// `messages.upsert`, and emit its messages as `messaging-history.set`
    /// (upstream's `autoImportGroupHistory`, off by default there; on by
    /// default here since 2026-12-27, set `false` to turn it off). Without
    /// `receive_group_history`, a bundle is a CIPHERTEXT stub that still
    /// carries the bundle (upstream keeps what did decrypt too), and is
    /// imported all the same; set both, as the connector's `GROUP_HISTORY`.
    pub auto_import_group_history: bool,
    /// When a status is decrypted on its own status-scoped Signal session
    /// (upstream 7.3.1, #2904, `getStatusSessionMode`). With `Receiver` (or
    /// `Sender`), a `status@broadcast` stanza or a group `<status>` that
    /// carries `<meta session_scope="status">` is decrypted on the status
    /// session (stored in the auth store's `status_sessions` table). Without
    /// it, such a status goes to the chat session: its handshake replaces the
    /// chat session that was open, so our own messages to that sender then
    /// go out on the status ratchet (a receive that fails because of this
    /// was not reproduced here). A status handshake built on the chat session
    /// still decrypts with it. `Forced` uses the status session for
    /// every `status@broadcast` stanza. Also, a retry receipt's session
    /// recreation then works as 7.3.1's, for every chat: on the author's
    /// session (the group's or status's sender, not the chat) in the scope
    /// the stanza was decrypted in, with the cooldown kept per account (a
    /// PN's LID when the mapping is known). `Disabled` by default (Rust-only
    /// default; upstream decrypts in `Receiver` mode when the application
    /// gives no mode). The connector's `STATUS_SESSIONS`.
    pub status_session_mode: crate::messages::status::StatusSessionMode,
    /// Answer and key status stanzas as upstream 7.3.1 does (#2904, #3032):
    /// delivery receipts of personal statuses and of group statuses flagged
    /// on the stanza, and retry receipts of every status, carry
    /// `class="status"`; a `<status>` stanza from anything but
    /// `status@broadcast`, a group or a channel is NACKed 487; an
    /// undecryptable group status older than 24 hours is acked without a
    /// retry, as a personal one is; and a broadcast's key is `fromMe` also
    /// when the participant is our LID and carries the sender's other
    /// address as `participantAlt` instead of `remoteJidAlt`. On by default,
    /// as upstream always does it (off before 2026-12-27; set `false` for that). `statusKind` and
    /// `isGroupStatus` are on received messages either way. The connector's
    /// `STATUS_STANZAS`.
    pub status_stanzas: bool,
    /// Emit a group's admin-reports setting change, an
    /// `allow_admin_reports` or `not_allow_admin_reports` notification, as
    /// `groups.update` with `allowAdminReports` and the acting admin, as
    /// upstream 7.3.0 does (2b2a63ca). Without it the notification is acked
    /// and nothing is emitted, as before. On by default, as upstream always
    /// does it (off before 2026-12-27; set `false` for that). Fetched metadata carries
    /// `allow_admin_reports` either way. The connector's
    /// `GROUP_ADMIN_REPORTS`.
    pub group_admin_reports: bool,
    /// Compute the streaming sidecar of the video and audio this socket
    /// sends, as upstream 7.3.0 does (1317da6d), so receivers can play them
    /// before the whole file has arrived, and drop one the caller set
    /// (`media::PrepareOptions::streaming_sidecar`). Off by default
    /// (Rust-only switch; upstream always does it): video and audio go out
    /// without one, as before. The connector's `STREAMING_SIDECAR`.
    pub streaming_sidecar: bool,
    /// Answer a handshake (`pkmsg`) whose one-time pre-key is gone with a
    /// retry receipt, and emit its CIPHERTEXT stub (with upstream's
    /// "decryptPreKey failed: unknown prekey"), as upstream does (7.3.1, and
    /// 7.0.2 with libsignal's "Invalid PreKey ID"), so the sender can resend
    /// on a new session. On by default, as upstream (off before 2026-12-27);
    /// with `false` such a message is NACKed 487 and dropped, without an event. A message key
    /// that was already used is NACKed 487 either way, as upstream does. The
    /// connector's `RETRY_MISSING_PRE_KEY`.
    pub retry_missing_pre_key: bool,
    /// Post to channels as upstream 7.3.1 does (track 6): media uploaded to
    /// the channel paths and published as `type="media"` with the upload's
    /// handle, one `<meta>` for polls and subscriber-only posts, edits and
    /// deletes under the post's ID (`edit="3"`, `edit="8"`), reactions as
    /// their own stanza, quotes of the same channel, and the server's
    /// acknowledgements tracked: a post's `server_id` comes as a
    /// `messages.update`, edits, deletes and reactions wait for theirs.
    /// `newsletter_react_message` sends a message ID and fails on an error
    /// acknowledgement. On by default since 2026-12-29 (off before; upstream
    /// has no switch and always does it). Off, channel sends go out in
    /// 7.0.2's format, which the server refuses for images (ack error 479)
    /// and doesn't show on followers' phones for text; the switch is kept
    /// only as a way back and is to be removed. The connector's
    /// `CHANNEL_POSTS`.
    pub channel_posts: bool,
    /// Send reactions to statuses as upstream 7.3.1 does (64e06c65,
    /// WAWebSendStatusReactionAction): pairwise to the status's poster (its
    /// LID when known) and this account's other devices, with an empty
    /// `skmsg` `<enc>` and `<meta content_type="add_on">`, never by sender
    /// key to `status_jid_list`; their resends are pairwise too. A reaction
    /// whose key names no poster, isn't ours and has no `status_jid_list`
    /// fails with 400. Off by default (Rust-only switch; upstream always does
    /// it): status reactions go by sender key to `status_jid_list`, as
    /// before. The connector's `STATUS_REACTIONS_PAIRWISE`.
    pub pairwise_status_reactions: bool,
    /// Forward and quote stickers with sound as upstream 7.3.1 does (#3105):
    /// a forwarded one keeps its `audioStickerMessage` wrapper (and goes
    /// without its sound to a channel, status or bot), prepared media
    /// carrying a sticker with a sound is wrapped the same way, and a quoted
    /// one is quoted without its sound. Off by default (Rust-only switch;
    /// upstream always does it): such stickers are forwarded unwrapped,
    /// with their sound, and quoted with it, as before. A new sticker with
    /// sound (`Content::SoundSticker`) is sent as upstream either way. The
    /// connector's `SOUND_STICKER_FORWARDS`.
    pub sound_sticker_forwards: bool,
    /// Upstream 7.3.1's `reconnect` option: what a socket made with
    /// [`Socket::new`] (upstream's `autoConnect: false`) does after a
    /// connection it did not close ends. The default is upstream's
    /// [`crate::reconnect::default_policy`]. [`Socket::connect`] ignores it
    /// with a warning, as upstream with `autoConnect` on.
    pub reconnect: crate::reconnect::Reconnect,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            url: defaults::DEFAULT_WEBSOCKET_URL.into(),
            proxy: None,
            origin: defaults::DEFAULT_ORIGIN.into(),
            headers: BTreeMap::new(),
            payload: PayloadConfig::default(),
            noise: noise::Config::default(),
            connect_timeout: Duration::from_secs(20),
            query_timeout: Duration::from_secs(60),
            keep_alive_interval: Duration::from_secs(30),
            qr_timeout: None,
            max_pending_queries: 128,
            event_capacity: 256,
            initialize_session: true,
            fire_init_queries: true,
            announce_presence_on_connect: true,
            mark_online_on_connect: true,
            should_ignore_jid: Default::default(),
            devices: Default::default(),
            patch_message_before_sending: Default::default(),
            enable_recent_message_cache: true,
            max_msg_retry_count: 5,
            enable_auto_session_recreation: true,
            seed_retry_count_from_message: false,
            group_reconnect_scope: None,
            send_to_missed_devices: false,
            rotate_group_sender_keys: true,
            receipt_fields_by_status: false,
            process_receipts: true,
            process_calls: true,
            call_offer_cache: None,
            media_cache: None,
            msg_retry_counter_cache: None,
            placeholder_resend_cache: None,
            scheduled_message_cache: None,
            process_messages: true,
            send_active_receipts: false,
            report_view_once_fanout: false,
            report_withheld_messages: false,
            status_read_receipts: false,
            retry_request_delay: Duration::from_millis(250),
            pre_key_upload_timeout: defaults::UPLOAD_TIMEOUT,
            process_media_notifications: true,
            process_app_state_notifications: true,
            process_notifications: true,
            get_message: Default::default(),
            generation_hooks: Default::default(),
            link_previews: Default::default(),
            emit_own_events: true,
            durable_inbox_max_age: Duration::from_secs(7 * 24 * 60 * 60),
            media_http: None,
            custom_upload_hosts: vec![],
            app_state_mac_verification: Default::default(),
            transaction: Default::default(),
            media_preparation_hooks: Default::default(),
            history_policy: Default::default(),
            history_downloader: None,
            emit_history_payloads: false,
            emit_raw_messages: false,
            decrypt_addons: false,
            receive_group_history: true,
            auto_import_group_history: true,
            status_session_mode: Default::default(),
            status_stanzas: true,
            group_admin_reports: true,
            streaming_sidecar: false,
            retry_missing_pre_key: true,
            channel_posts: true,
            pairwise_status_reactions: false,
            sound_sticker_forwards: false,
            reconnect: Default::default(),
        }
    }
}
impl Config {
    /// The defaults, set up to receive an account's full history on a new
    /// link: a desktop browser, which WhatsApp sends full history to, and a
    /// policy that also processes the FULL (type 2) sync, which upstream's
    /// default skips. Not upstream API; full history arrives only on the
    /// first connection of a newly linked device.
    ///
    /// Windows, because as of 2026-10-28 the server resets the connection before
    /// the QR code for `Browser::macos("Desktop")` with full history (its
    /// DARWIN sub-platform), upstream's included.
    pub fn full_history() -> Self {
        let mut config = Self::default();
        config.payload.browser = crate::connection::Browser::windows("Desktop");
        config.payload.sync_full_history = true;
        config.history_policy = crate::history::Policy::new(|_| true);
        config
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MacVerification {
    pub patch: bool,
    pub snapshot: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransactionOptions {
    pub max_commit_retries: usize,
    pub delay_between_tries: Duration,
}
impl Default for TransactionOptions {
    fn default() -> Self {
        Self {
            max_commit_retries: 10,
            delay_between_tries: Duration::from_secs(3),
        }
    }
}
/// Built-in link previews for text messages. Upstream generates them only when
/// its optional link-preview-js dependency is installed, so they are opt-in here.
#[derive(Debug, Clone)]
pub struct LinkPreviewConfig {
    /// Fetch the first URL of a text message and attach its title and thumbnail.
    pub enabled: bool,
    /// Width of the inline JPEG thumbnail.
    pub image_thumbnail_width: u32,
    /// Upload the page image as a link thumbnail instead of only inlining it.
    pub high_quality: bool,
    /// Time allowed for the page request.
    pub timeout: Duration,
}
impl Default for LinkPreviewConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            image_thumbnail_width: crate::link_preview::THUMBNAIL_WIDTH_PX,
            high_quality: false,
            timeout: Duration::from_secs(3),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionState {
    Connecting,
    Open,
    /// `message` is that of upstream's Boom error for the close.
    /// `initiated_by` is upstream 7.3.1's `lastDisconnect.initiatedBy`: who
    /// ended the connection, set only for sockets made with [`Socket::new`]
    /// and closes asked for by [`Socket::disconnect`] (as upstream's
    /// `autoConnect: false` sockets and `disconnect()`); `None` otherwise, as
    /// on every close of [`Socket::connect`]'s sockets before 7.3.1.
    Closed {
        code: u16,
        message: String,
        initiated_by: Option<crate::reconnect::Initiator>,
    },
}
#[derive(Clone)]
pub enum Event {
    Connection(ConnectionState),
    Online(bool),
    PresenceUpdated(presence::Update),
    Node(BinaryNode),
    Calls(Vec<crate::calls::Event>),
    Qr(String),
    PairingComplete,
    CredentialsUpdated,
    PendingNotifications,
    MediaUpdated(Vec<crate::media::RetryEvent>),
    ContactsUpdated(Vec<crate::auth::Contact>),
    ContactsUpserted(Vec<crate::auth::Contact>),
    MessagesDeleted(Vec<proto::MessageKey>),
    MessagesStarred(Vec<crate::app_state::StarUpdate>),
    ChatsDeleted(Vec<Option<String>>),
    LabelEdited(crate::app_state::LabelEdit),
    LabelAssociationUpdated(crate::app_state::LabelAssociation),
    SettingUpdated(crate::app_state::SettingUpdate),
    LidMappingUpdated {
        lid: Option<String>,
        pn: String,
    },
    /// The pairs one save of the mapping store wrote (upstream master #3282):
    /// one `lid-mapping.update` per pair, sent as one event so a large group's
    /// pairs can't overrun the event channel.
    LidMappingsSaved(Vec<crate::signal::mapping::Mapping>),
    ChatLocked(crate::app_state::ChatLock),
    /// A WhatsApp Business agent was added, changed or removed (upstream's
    /// `agent.update`). Only for business accounts.
    AgentUpdated(crate::app_state::BusinessAgentUpdate),
    /// A WhatsApp Business chat was assigned, transferred or unassigned
    /// (upstream's `chat-assignment.update`).
    ChatAssignmentUpdated(crate::app_state::ChatAssignmentUpdate),
    MessageStubsUpdated(Vec<crate::messages::incoming::StubUpdate>),
    MessageContentsUpdated(Vec<crate::media::ContentUpdate>),
    GroupsUpdated(Vec<crate::groups::Metadata>),
    /// Groups created while connected, with the acting participant.
    GroupsUpserted(Vec<crate::notifications::GroupUpsert>),
    /// The full blocklist, from `fetch_blocklist` (also run on connection
    /// open), as upstream 7.2.4's `blocklist.set`.
    BlocklistSet(Vec<String>),
    /// Not upstream: a scheduled message's reveal key, or your own scheduled
    /// message's post status, that this socket could not use itself (it
    /// restarted while the message was waiting). A caller that kept the
    /// placeholder reveals it with [`crate::scheduled::reveal`].
    ScheduledMessage(crate::scheduled::Notice),
    /// One account-sync blocklist change: added (blocked) or removed entries.
    BlocklistUpdated {
        blocklist: Vec<Option<String>>,
        add: bool,
    },
    /// One reaction to a newsletter message; the count is always one.
    NewsletterReaction {
        id: Option<String>,
        server_id: Option<String>,
        code: Option<String>,
    },
    /// View count of a newsletter message; NaN when the server text is not numeric.
    NewsletterView {
        id: Option<String>,
        server_id: Option<String>,
        count: f64,
    },
    NewsletterParticipantsUpdated {
        id: Option<String>,
        author: Option<String>,
        user: Option<String>,
        new_role: Option<String>,
        action: Option<String>,
    },
    NewsletterSettingsUpdated {
        id: Option<String>,
        update: serde_json::Value,
    },
    /// New-chat message quota state as sent by the server.
    MessageCappingUpdated(serde_json::Value),
    /// Outgoing-message restriction state; upstream reports it on connection.update.
    ReachoutTimelockUpdated(crate::newsletters::ReachoutTimelock),
    GroupEffects(Vec<crate::messages::group_effects::GroupEvent>),
    MessagesUpdated(Vec<crate::receipts::MessageUpdate>),
    /// Atomic messages.update batches produced by event consolidation.
    /// These can combine status, star, content, edit and revoke fields.
    MessageUpdates(Vec<crate::messages::own::Update>),
    MessageReceiptsUpdated(Vec<crate::receipts::UserUpdate>),
    MessagesUpserted(crate::messages::own::Upsert),
    /// Rust-only: a message the durable inbox kept and delivers again, after
    /// a restart that may have lost it. The same payload as
    /// `MessagesUpserted`, receipt included; as upstream JSON it is a
    /// `messages.upsert`.
    MessagesReplayed(crate::messages::own::Upsert),
    MessageMutations(Vec<crate::messages::own::Mutation>),
    MessageReactions(Vec<crate::messages::own::ReactionUpdate>),
    ChatsUpdated(Vec<crate::messages::own::ChatUpdate>),
    ChatsUpserted(Vec<crate::history::Chat>),
    EventResponsesUpdated(Vec<crate::messages::EventResponseUpdate>),
    MessagingHistorySet(crate::history::Set),
    MessagingHistoryStatus(crate::history::StatusUpdate),
    /// Upstream master's `messaging-history.error` (#3399): a history chunk
    /// could not be downloaded or decoded.
    MessagingHistoryError(crate::history::DownloadFailure),
    /// The inflated protobuf of a processed history notification, sent only
    /// with `Config::emit_history_payloads`. Not upstream; never buffered and
    /// without an upstream JSON form.
    HistorySyncPayload(crate::history::Payload),
    /// A decrypted incoming message's protobuf, sent only with
    /// `Config::emit_raw_messages`. Not upstream; never buffered and without an
    /// upstream JSON form.
    RawMessage(crate::messages::RawMessage),
}
impl std::fmt::Debug for Event {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MessagingHistoryError(failure) => f
                .debug_tuple("MessagingHistoryError")
                .field(failure)
                .finish(),
            Self::MessagingHistoryStatus(status) => f
                .debug_tuple("MessagingHistoryStatus")
                .field(status)
                .finish(),
            Self::RawMessage(v) => f
                .debug_struct("RawMessage")
                .field("id", &v.key.id)
                .field("bytes", &v.bytes.len())
                .finish(),
            Self::HistorySyncPayload(v) => f
                .debug_struct("HistorySyncPayload")
                .field("message_id", &v.message_id)
                .field("sync_type", &v.sync_type)
                .field("bytes", &v.bytes.len())
                .finish(),
            Self::MessagingHistorySet(v) => f
                .debug_struct("MessagingHistorySet")
                .field("chats", &v.data.chats.len())
                .field("messages", &v.data.messages.len())
                .finish(),
            Self::ContactsUpserted(v) => f.debug_tuple("ContactsUpserted").field(&v.len()).finish(),
            Self::MessagesDeleted(v) => f.debug_tuple("MessagesDeleted").field(&v.len()).finish(),
            Self::MessagesStarred(v) => f.debug_tuple("MessagesStarred").field(&v.len()).finish(),
            Self::ChatsDeleted(v) => f.debug_tuple("ChatsDeleted").field(&v.len()).finish(),
            Self::LabelEdited(v) => f.debug_tuple("LabelEdited").field(v).finish(),
            Self::LabelAssociationUpdated(v) => {
                f.debug_tuple("LabelAssociationUpdated").field(v).finish()
            }
            Self::SettingUpdated(v) => f.debug_tuple("SettingUpdated").field(v).finish(),
            Self::LidMappingsSaved(v) => f.debug_tuple("LidMappingsSaved").field(&v.len()).finish(),
            Self::LidMappingUpdated { lid, pn } => f
                .debug_struct("LidMappingUpdated")
                .field("lid", lid)
                .field("pn", pn)
                .finish(),
            Self::ChatLocked(v) => f.debug_tuple("ChatLocked").field(v).finish(),
            Self::AgentUpdated(v) => f.debug_tuple("AgentUpdated").field(v).finish(),
            Self::ChatAssignmentUpdated(v) => {
                f.debug_tuple("ChatAssignmentUpdated").field(v).finish()
            }
            Self::EventResponsesUpdated(updates) => f
                .debug_tuple("EventResponsesUpdated")
                .field(&updates.len())
                .finish(),
            Self::GroupEffects(updates) => {
                f.debug_tuple("GroupEffects").field(&updates.len()).finish()
            }
            Self::ContactsUpdated(updates) => f
                .debug_tuple("ContactsUpdated")
                .field(&updates.len())
                .finish(),
            Self::MessageStubsUpdated(updates) => f
                .debug_tuple("MessageStubsUpdated")
                .field(&updates.len())
                .finish(),
            Self::Online(v) => f.debug_tuple("Online").field(v).finish(),
            Self::PresenceUpdated(v) => f.debug_tuple("PresenceUpdated").field(v).finish(),
            Self::Connection(s) => f.debug_tuple("Connection").field(s).finish(),
            Self::Calls(calls) => f.debug_tuple("Calls").field(calls).finish(),
            Self::Node(n) => f.debug_tuple("Node").field(&n.tag).finish(),
            Self::Qr(_) => f.write_str("Qr(<redacted>)"),
            Self::PairingComplete => f.write_str("PairingComplete"),
            Self::CredentialsUpdated => f.write_str("CredentialsUpdated"),
            Self::PendingNotifications => f.write_str("PendingNotifications"),
            Self::MediaUpdated(events) => {
                f.debug_tuple("MediaUpdated").field(&events.len()).finish()
            }
            Self::MessageContentsUpdated(updates) => f
                .debug_tuple("MessageContentsUpdated")
                .field(&updates.len())
                .finish(),
            Self::MessagesUpserted(upsert) => f
                .debug_tuple("MessagesUpserted")
                .field(&upsert.messages.len())
                .finish(),
            Self::MessagesReplayed(upsert) => f
                .debug_tuple("MessagesReplayed")
                .field(&upsert.messages.len())
                .finish(),
            Self::MessageMutations(updates) => f
                .debug_tuple("MessageMutations")
                .field(&updates.len())
                .finish(),
            Self::MessageReactions(updates) => f
                .debug_tuple("MessageReactions")
                .field(&updates.len())
                .finish(),
            Self::ChatsUpdated(updates) => {
                f.debug_tuple("ChatsUpdated").field(&updates.len()).finish()
            }
            Self::ChatsUpserted(chats) => {
                f.debug_tuple("ChatsUpserted").field(&chats.len()).finish()
            }
            Self::MessagesUpdated(updates) => f
                .debug_tuple("MessagesUpdated")
                .field(&updates.len())
                .finish(),
            Self::MessageUpdates(updates) => f
                .debug_tuple("MessageUpdates")
                .field(&updates.len())
                .finish(),
            Self::MessageReceiptsUpdated(updates) => f
                .debug_tuple("MessageReceiptsUpdated")
                .field(&updates.len())
                .finish(),
            Self::GroupsUpserted(groups) => f
                .debug_tuple("GroupsUpserted")
                .field(&groups.len())
                .finish(),
            Self::ScheduledMessage(notice) => {
                f.debug_tuple("ScheduledMessage").field(notice).finish()
            }
            Self::BlocklistSet(blocklist) => f
                .debug_tuple("BlocklistSet")
                .field(&blocklist.len())
                .finish(),
            Self::BlocklistUpdated { blocklist, add } => f
                .debug_struct("BlocklistUpdated")
                .field("blocklist", &blocklist.len())
                .field("add", add)
                .finish(),
            Self::GroupsUpdated(groups) => {
                f.debug_tuple("GroupsUpdated").field(&groups.len()).finish()
            }
            Self::NewsletterReaction { id, server_id, .. } => f
                .debug_struct("NewsletterReaction")
                .field("id", id)
                .field("server_id", server_id)
                .finish(),
            Self::NewsletterView {
                id,
                server_id,
                count,
            } => f
                .debug_struct("NewsletterView")
                .field("id", id)
                .field("server_id", server_id)
                .field("count", count)
                .finish(),
            Self::NewsletterParticipantsUpdated { id, action, .. } => f
                .debug_struct("NewsletterParticipantsUpdated")
                .field("id", id)
                .field("action", action)
                .finish(),
            Self::NewsletterSettingsUpdated { id, .. } => f
                .debug_struct("NewsletterSettingsUpdated")
                .field("id", id)
                .finish(),
            Self::MessageCappingUpdated(_) => f.write_str("MessageCappingUpdated"),
            Self::ReachoutTimelockUpdated(state) => f
                .debug_tuple("ReachoutTimelockUpdated")
                .field(state)
                .finish(),
        }
    }
}
/// Clears this socket's `lid-mapping.update` listener from the store when the
/// socket goes, so a later socket on the same store isn't told twice.
struct MappingListenerGuard {
    store: SqliteAuthStore,
    id: u64,
}
impl Drop for MappingListenerGuard {
    fn drop(&mut self) {
        self.store.clear_mapping_listener(self.id);
    }
}
/// One result of [`Socket::on_whatsapp_with_lid`] (upstream master #3274's
/// `{ jid, exists, lid }`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OnWhatsApp {
    pub jid: String,
    pub exists: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lid: Option<String>,
}
struct Inner {
    /// Upstream master #3282: every pair the mapping store saves goes out as
    /// `lid-mapping.update`.
    _mapping_listener: MappingListenerGuard,
    /// Runs `learn_lid_mappings` calls one at a time.
    lid_learning_lock: tokio::sync::Mutex<()>,
    call_offer_cache: crate::calls::Cache,
    notification_lock: Arc<tokio::sync::Mutex<()>>,
    devices_lock: tokio::sync::Mutex<()>,
    prekey_low: std::sync::Mutex<std::collections::HashSet<String>>,
    should_ignore_jid: presence::IgnoreJid,
    /// Upstream 7.2.4: the last username emitted per user.
    known_usernames: std::sync::Mutex<crate::username::Known>,
    /// Upstream 7.2.4's `usernameMutex`: username reads and changes in turn.
    username_lock: tokio::sync::Mutex<()>,
    /// WhatsApp Web sends one session id with the availability checks and
    /// the set that follows them (a random UUID per socket, as upstream).
    username_session: String,
    processed_messages: group_effects::ProcessedMessages,
    restricted_recoveries: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Upstream #3272: the reach-out timelock refresh after a 463, at most one
    /// at a time and one a minute per connection.
    reachout_refresh: std::sync::Mutex<acks::ReachoutRefresh>,
    identity_debounce: std::sync::Mutex<std::collections::HashMap<String, tokio::time::Instant>>,
    message_lock: tokio::sync::Mutex<()>,
    durable_inbox_max_age: Duration,
    /// Rust-only: kept rows whose receipts were let go, to delete.
    inbox_confirms: tokio::sync::mpsc::UnboundedSender<i64>,
    scheduled_cache: crate::cache::Cache<crate::scheduled::Entry>,
    /// Serializes the check-and-store of a scheduled message and its reveal key.
    scheduled_lock: tokio::sync::Mutex<()>,
    active_receipts: std::sync::atomic::AtomicBool,
    retry_request_delay: Duration,
    report_view_once_fanout: bool,
    report_withheld_messages: bool,
    status_read_receipts: bool,
    media_cache: tokio::sync::Mutex<media::MediaCache>,
    /// The first host of the last `media_conn` answer, for the socket's own
    /// history and app-state downloads; `None` until one arrives.
    media_host: std::sync::Arc<std::sync::RwLock<Option<String>>>,
    media_store: Option<crate::cache::Cache<Vec<u8>>>,
    media_http: tokio::sync::OnceCell<crate::media::HttpClient>,
    app_state_sync: tokio::sync::OnceCell<crate::app_state::Synchronizer>,
    /// Upstream master #3289: the app-state key ids asked of the phone, and
    /// the connection they were asked on; once per connection.
    requested_app_state_keys: std::sync::Mutex<(u64, std::collections::HashSet<String>)>,
    app_state_apply_lock: tokio::sync::Mutex<()>,
    app_state_options: crate::app_state::SyncOptions,
    custom_upload_hosts: Vec<crate::media::UploadHost>,
    history_policy: crate::history::Policy,
    history_downloader: tokio::sync::OnceCell<crate::history::Downloader>,
    emit_history_payloads: bool,
    emit_raw_messages: bool,
    decrypt_addons: bool,
    receive_group_history: bool,
    auto_import_group_history: bool,
    status_session_mode: crate::messages::status::StatusSessionMode,
    status_stanzas: bool,
    group_admin_reports: bool,
    streaming_sidecar: bool,
    retry_missing_pre_key: bool,
    channel_posts: bool,
    pairwise_status_reactions: bool,
    sound_sticker_forwards: bool,
    /// Channel acknowledgements waited for, and the server IDs of posts.
    channel_acks: std::sync::Mutex<channels::Acks>,
    group_history_imports: std::sync::Mutex<group_history::Imports>,
    media_preparation_hooks: crate::media::PreparationHooks,
    own_messages: Option<queue::Sender<proto::WebMessageInfo>>,
    generation_hooks: crate::messages::generation::GenerationHooks,
    link_previews: LinkPreviewConfig,
    receipt_lock: tokio::sync::Mutex<()>,
    get_message: crate::relay::MessageLookup,
    retry_requests: Arc<retries::RetryRequests>,
    max_msg_retry_count: u64,
    enable_auto_session_recreation: bool,
    seed_retry_count_from_message: bool,
    send_to_missed_devices: bool,
    rotate_group_sender_keys: bool,
    receipt_fields_by_status: bool,
    group_keys: std::sync::Mutex<group_sender_keys::State>,
    /// Per 1:1 chat, the `phash` that last caused a fresh device lookup and
    /// until when it stands (upstream master #3483's `deviceRefreshes`).
    missed_device_refreshes:
        tokio::sync::Mutex<std::collections::HashMap<String, (String, std::time::Instant)>>,
    privacy_settings: std::sync::Mutex<Option<crate::privacy_settings::Settings>>,
    retry_manager: Option<crate::retry::Manager>,
    /// The base keys of resends, kept here when there is no retry manager
    /// (upstream master #3305's `fallbackBaseKeys`: 15 minutes, 1024).
    retry_base_keys: crate::retry::Manager,
    patch_message_before_sending: crate::relay::MessagePatch,
    relay_lock: tokio::sync::Mutex<()>,
    relay_state: std::sync::Mutex<relay::RelayState>,
    store: SqliteAuthStore,
    decryptor: Arc<crate::messages::SignalDecryptor>,
    devices: crate::devices::Cache,
    commands: mpsc::Sender<Command>,
    cancel: mpsc::UnboundedSender<u64>,
    events: events::Emitter,
    state: watch::Receiver<ConnectionState>,
    sequence: AtomicU64,
    prefix: String,
    query_timeout: Duration,
    /// Status, last close and `open` waiters (upstream 7.3.1's lifecycle).
    lifecycle: Arc<lifecycle::Shared>,
    /// Counts the connections that ended (upstream's `appStateConnection`).
    /// A stanza is tagged with the connection it came on (upstream master
    /// #3414's `endedConnections`).
    connection_epoch: AtomicU64,
    /// The last connection that ended with a logout, or -1: the server sends
    /// nothing again that came on it (upstream master #3564's
    /// `loggedOutConnection`).
    logged_out_through: std::sync::atomic::AtomicI64,
    /// Messages being handled, by connection (upstream master #3414's
    /// `openMessages`).
    open_messages: incoming_messages::OpenMessages,
}
impl Inner {
    /// How received stanzas are read, from the configuration.
    fn decrypt_options(&self) -> crate::messages::DecryptOptions {
        crate::messages::DecryptOptions {
            bot_chat: self.decrypt_addons,
            group_history: self.receive_group_history,
            status_mode: self.status_session_mode,
            status_stanzas: self.status_stanzas,
            retry_missing_pre_key: self.retry_missing_pre_key,
            withheld_stubs: self.report_withheld_messages,
        }
    }
}
#[derive(Clone)]
pub struct Socket {
    inner: Arc<Inner>,
}
enum Command {
    /// Rust-only: a stanza worker panicked; close with status 500.
    WorkerPanicked { worker: &'static str },
    /// Upstream master #3577: the offline queue handled everything that came
    /// before the catch-up's end on `connection`.
    OfflineDrained { connection: u64 },
    AppStateKeys {
        keys: Vec<proto::message::AppStateSyncKey>,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    PushName {
        name: String,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    /// Upstream 7.2.4's `updateMeUsername`: `creds.me.username`, saved and
    /// announced only when it changed; `None` clears it.
    MeUsername {
        username: Option<String>,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    UnarchiveChats {
        value: bool,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    UploadPreKeys {
        count: u32,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    /// Upstream master's `digestKeyBundle`: compare the keys on the server
    /// with ours, and repair them when they differ.
    DigestKeyBundle {
        reply: oneshot::Sender<Result<(), Error>>,
    },
    DisappearingMode {
        mode: auth::DisappearingMode,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    SignedPreKey {
        key: Box<crypto::SignedKeyPair>,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    RecordHistory {
        key: Option<proto::MessageKey>,
        timestamp: Option<u64>,
        reply: oneshot::Sender<Result<bool, Error>>,
    },
    IncrementAccountSync {
        reply: oneshot::Sender<Result<(), Error>>,
    },
    Presence {
        presence: presence::Presence,
        to: Option<String>,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    LastPropHash {
        hash: String,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    RetryReceipt {
        node: BinaryNode,
        count: u64,
        include_keys: bool,
        reason: Option<crate::retry::Reason>,
        /// `class="status"` on a status's retry receipt (upstream 7.3.1).
        status_class: bool,
        /// The connection the message came on: a later one sends nothing
        /// (upstream master #3384).
        connection: u64,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    Query {
        node: BinaryNode,
        token: u64,
        timeout: Duration,
        reply: oneshot::Sender<Result<BinaryNode, Error>>,
    },
    Send {
        node: BinaryNode,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    PairingCode {
        phone: String,
        code: Option<String>,
        reply: oneshot::Sender<Result<String, Error>>,
    },
    Close {
        logout: bool,
        /// Send the remove-companion-device request before closing.
        remove: bool,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    /// `Socket::open`: start a connection unless one is running, and
    /// answer once one is open (or none follows).
    Connect {
        reply: oneshot::Sender<Result<(), Error>>,
    },
    /// `Socket::disconnect` (keep the socket) or `Socket::destroy`.
    Disconnect {
        destroy: bool,
        reply: oneshot::Sender<Result<(), Error>>,
    },
}
/// A query handed to the connection; dropping it cancels the wait.
pub(crate) struct StartedQuery {
    socket: Socket,
    receiver: oneshot::Receiver<Result<BinaryNode, Error>>,
    _guard: CancelGuard,
}
impl StartedQuery {
    pub(crate) async fn answer(self) -> Result<BinaryNode, Error> {
        let socket = self.socket;
        self.receiver.await.map_err(|_| socket.closed_error())?
    }
}
struct CancelGuard {
    sender: mpsc::UnboundedSender<u64>,
    token: u64,
}
impl Drop for CancelGuard {
    fn drop(&mut self) {
        let _ = self.sender.send(self.token);
    }
}
type WebSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

impl Socket {
    /// The stored PN/LID mapping, upstream's `signalRepository.lidMapping`.
    /// Its lookups are synchronous and may query USync, so async callers run
    /// them on a blocking executor.
    pub fn lid_mapping(&self) -> crate::signal::mapping::Store {
        self.inner.decryptor.direct.lid_mapping().clone()
    }
    /// Return after the authenticated Noise exchange. Account login/pairing proceeds
    /// through events; an encrypted connection is not yet an authenticated account.
    pub async fn connect(
        mut config: Config,
        store: SqliteAuthStore,
    ) -> Result<(Self, broadcast::Receiver<Event>), Error> {
        prepare(&mut config)?;
        if !config.reconnect.is_default() {
            tracing::warn!(
                "the reconnect option only applies to sockets made with Socket::new; ignoring it"
            );
        }
        let credentials = load_credentials(store.clone()).await?;
        let (ws, noise) = handshake(&config, &credentials).await?;
        let (socket, receiver, task) = Self::build(config, store, false)?;
        tokio::spawn(task.run(Some(lifecycle::Ready {
            ws,
            noise,
            credentials,
        })));
        Ok((socket, receiver))
    }
    /// Upstream 7.3.1's `makeWASocket({ autoConnect: false })`: make a socket
    /// without connecting. It owns its connection: [`Socket::open`]
    /// connects, [`Socket::disconnect`] closes and keeps the socket (its
    /// subscribers, caches and handles), [`Socket::destroy`] releases it,
    /// and a connection that ends by itself is reconnected according to
    /// `Config::reconnect` (by default 515 at once, then a backoff of 1 to
    /// 30 s; it stops on 401, 403, 411, 440, a close by this process, and
    /// while no account is paired). Events of every connection come on the
    /// one receiver. [`Socket::status`] says where it is. Until
    /// [`Socket::open`] the connection state is `Closed` (428).
    pub fn new(
        mut config: Config,
        store: SqliteAuthStore,
    ) -> Result<(Self, broadcast::Receiver<Event>), Error> {
        prepare(&mut config)?;
        let (socket, receiver, task) = Self::build(config, store, true)?;
        tokio::spawn(task.run(None));
        Ok((socket, receiver))
    }
    fn build(
        config: Config,
        store: SqliteAuthStore,
        managed: bool,
    ) -> Result<(Self, broadcast::Receiver<Event>, lifecycle::Task), Error> {
        let lifecycle = Arc::new(lifecycle::Shared::new(managed));
        let (events, receiver) = events::Emitter::new(config.event_capacity);
        let (state, state_rx) = watch::channel(if managed {
            ConnectionState::Closed {
                code: 428,
                message: "Connection Closed".into(),
                initiated_by: None,
            }
        } else {
            ConnectionState::Connecting
        });
        let (commands, command_rx) = mpsc::channel(64);
        events.set_counter_command(commands.downgrade());
        let (cancel, cancel_rx) = mpsc::unbounded_channel();
        let mut random = [0; 4];
        getrandom::fill(&mut random).map_err(|_| crypto::Error::Random)?;
        let prefix = format!(
            "{}.{}-",
            u16::from_be_bytes([random[0], random[1]]),
            u16::from_be_bytes([random[2], random[3]])
        );
        // The pairing a shared group scope belongs to: its identity key.
        let store_identity = config
            .group_reconnect_scope
            .as_ref()
            .and_then(|_| store.load_credentials().ok())
            .map(|creds| creds.signed_identity_key.public.to_vec());
        let retry_manager = config.enable_recent_message_cache.then(|| {
            match (&config.group_reconnect_scope, &store_identity) {
                (Some(scope), Some(identity)) => crate::retry::Manager::with_group_scope(
                    config.max_msg_retry_count,
                    scope,
                    identity,
                ),
                _ => crate::retry::Manager::new(config.max_msg_retry_count),
            }
        });
        let actor_retry_manager = retry_manager.clone();
        let retry_requests = Arc::new(retries::RetryRequests::new(
            config.msg_retry_counter_cache.clone(),
            config.placeholder_resend_cache.clone(),
        ));
        let actor_retry_requests = retry_requests.clone();
        let (receipt_sender, mut receipt_receiver) =
            queue::unbounded::<dispatch::OnlineNode>("receipt");
        let receipt_sender = config.process_receipts.then_some(receipt_sender);
        let (message_sender, message_receiver) = queue::unbounded("message");
        let message_sender = config.process_messages.then_some(message_sender);
        let (notification_sender, notification_receiver) = queue::unbounded("notification");
        let notification_sender = (config.process_app_state_notifications
            || config.process_notifications)
            .then_some(notification_sender);
        let (call_sender, call_receiver) = queue::unbounded("call");
        let call_sender = config.process_calls.then_some(call_sender);
        let (offline_sender, offline_receiver) = mpsc::unbounded_channel::<(BinaryNode, u64)>();
        let (own_sender, own_receiver) = queue::unbounded("own message");
        let inner = Arc::new(Inner {
            call_offer_cache: config.call_offer_cache.clone().unwrap_or_default(),
            notification_lock: Arc::new(tokio::sync::Mutex::new(())),
            devices_lock: tokio::sync::Mutex::new(()),
            prekey_low: Default::default(),
            should_ignore_jid: config.should_ignore_jid.clone(),
            processed_messages: Default::default(),
            restricted_recoveries: Default::default(),
            reachout_refresh: Default::default(),
            identity_debounce: Default::default(),
            message_lock: tokio::sync::Mutex::new(()),
            durable_inbox_max_age: config.durable_inbox_max_age,
            inbox_confirms: inbox::spawn_confirmer(store.clone()),
            scheduled_cache: config.scheduled_message_cache.clone().unwrap_or_else(|| {
                crate::cache::Cache::new(crate::cache::MemoryStore::new(
                    crate::scheduled::RETENTION,
                ))
            }),
            scheduled_lock: tokio::sync::Mutex::new(()),
            active_receipts: std::sync::atomic::AtomicBool::new(config.send_active_receipts),
            retry_request_delay: config.retry_request_delay,
            report_view_once_fanout: config.report_view_once_fanout,
            report_withheld_messages: config.report_withheld_messages,
            status_read_receipts: config.status_read_receipts,
            media_cache: tokio::sync::Mutex::new(Default::default()),
            media_host: Default::default(),
            media_store: config.media_cache.clone(),
            media_http: tokio::sync::OnceCell::new_with(config.media_http.clone()),
            app_state_sync: tokio::sync::OnceCell::new(),
            requested_app_state_keys: Default::default(),
            app_state_apply_lock: tokio::sync::Mutex::new(()),
            app_state_options: crate::app_state::SyncOptions {
                verify_snapshot: config.app_state_mac_verification.snapshot,
                verify_patch: config.app_state_mac_verification.patch,
            },
            custom_upload_hosts: config.custom_upload_hosts.clone(),
            history_policy: config.history_policy.clone(),
            history_downloader: tokio::sync::OnceCell::new_with(config.history_downloader.clone()),
            emit_history_payloads: config.emit_history_payloads,
            emit_raw_messages: config.emit_raw_messages,
            decrypt_addons: config.decrypt_addons,
            receive_group_history: config.receive_group_history,
            auto_import_group_history: config.auto_import_group_history,
            status_session_mode: config.status_session_mode,
            status_stanzas: config.status_stanzas,
            group_admin_reports: config.group_admin_reports,
            streaming_sidecar: config.streaming_sidecar,
            retry_missing_pre_key: config.retry_missing_pre_key,
            channel_posts: config.channel_posts,
            pairwise_status_reactions: config.pairwise_status_reactions,
            sound_sticker_forwards: config.sound_sticker_forwards,
            channel_acks: Default::default(),
            group_history_imports: Default::default(),
            media_preparation_hooks: config.media_preparation_hooks.clone(),
            own_messages: config.emit_own_events.then_some(own_sender),
            generation_hooks: config.generation_hooks.clone(),
            link_previews: config.link_previews.clone(),
            receipt_lock: tokio::sync::Mutex::new(()),
            get_message: config.get_message.clone(),
            retry_requests,
            max_msg_retry_count: config.max_msg_retry_count,
            enable_auto_session_recreation: config.enable_auto_session_recreation,
            seed_retry_count_from_message: config.seed_retry_count_from_message,
            send_to_missed_devices: config.send_to_missed_devices,
            rotate_group_sender_keys: config.rotate_group_sender_keys,
            receipt_fields_by_status: config.receipt_fields_by_status,
            group_keys: Default::default(),
            missed_device_refreshes: Default::default(),
            privacy_settings: std::sync::Mutex::new(None),
            known_usernames: Default::default(),
            username_lock: tokio::sync::Mutex::new(()),
            username_session: crate::username::session_id(),
            retry_manager,
            retry_base_keys: crate::retry::Manager::new(config.max_msg_retry_count),
            patch_message_before_sending: config.patch_message_before_sending.clone(),
            relay_lock: tokio::sync::Mutex::new(()),
            relay_state: std::sync::Mutex::new(Default::default()),
            lid_learning_lock: tokio::sync::Mutex::new(()),
            _mapping_listener: MappingListenerGuard {
                id: store.set_mapping_listener({
                    let events = events.clone();
                    Arc::new(move |pairs: &[crate::signal::mapping::Mapping]| {
                        let _ = events.send(Event::LidMappingsSaved(pairs.to_vec()));
                    })
                }),
                store: store.clone(),
            },
            store: store.clone(),
            decryptor: Arc::new(
                crate::messages::SignalDecryptor::new(store.clone()).with_inbox(true),
            ),
            devices: crate::devices::Cache::new(config.devices.clone()),
            commands,
            cancel,
            events: events.clone(),
            state: state_rx,
            sequence: AtomicU64::new(0),
            prefix: prefix.clone(),
            query_timeout: config.query_timeout,
            lifecycle: lifecycle.clone(),
            connection_epoch: AtomicU64::new(0),
            logged_out_through: std::sync::atomic::AtomicI64::new(-1),
            open_messages: Default::default(),
        });
        send::spawn_own_worker(&inner, own_receiver);
        // A socket made with `Socket::new` starts these for each connection.
        if !managed {
            startup::spawn_worker(&inner, config.fire_init_queries);
            inbox::spawn_replay(&inner);
        }
        dispatch::spawn_worker(&inner, offline_receiver);
        calls::spawn_worker(&inner, call_receiver);
        incoming_messages::spawn_worker(&inner, message_receiver);
        notifications::spawn_worker(&inner, notification_receiver);
        let receipt_inner = Arc::downgrade(&inner);
        supervisor::spawn(supervisor::commands(&inner), "receipt", async move {
            while let Some(online) = receipt_receiver.recv().await {
                let dispatch::OnlineNode { node, scope, .. } = online;
                let _scope = scope;
                let Some(inner) = receipt_inner.upgrade() else {
                    break;
                };
                if let Err(error) = (Socket { inner }).handle_receipt(&node).await {
                    tracing::error!(?error, "unexpected error in 'handling receipt'");
                }
            }
        });
        let task = lifecycle::Task {
            config,
            store,
            prefix,
            commands: command_rx,
            cancel: cancel_rx,
            events,
            state,
            retry_manager: actor_retry_manager,
            retry_requests: actor_retry_requests,
            receipts: receipt_sender,
            messages: message_sender,
            notifications: notification_sender,
            offline: offline_sender,
            calls: call_sender,
            inner: Arc::downgrade(&inner),
            shared: lifecycle,
        };
        Ok((Self { inner }, receiver, task))
    }
    pub fn message_retry_manager(&self) -> Option<crate::retry::Manager> {
        self.inner.retry_manager.clone()
    }
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.inner.events.subscribe()
    }
    /// Begin collecting the twelve upstream bufferable event families.
    pub fn buffer_events(&self) {
        self.inner.events.buffer();
    }
    pub fn is_buffering_events(&self) -> bool {
        self.inner.events.is_buffering()
    }
    pub fn initial_sync_phase(&self) -> initial_sync::Phase {
        self.inner.events.initial_sync_phase()
    }
    pub fn flush_events(&self) -> Result<bool, Error> {
        self.inner.events.flush()
    }
    /// Complete a manually started buffered operation; also call on failure.
    pub fn finish_buffered_events(&self, success: bool) {
        self.inner.events.finish(success);
    }
    /// Run an operation with source-compatible completion/debounce timing.
    /// Dropping the future completes the scope through its failure path.
    pub async fn with_buffered_events<T>(
        &self,
        operation: impl std::future::Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        self.inner.events.buffer();
        let scope = events::Scope(Some(self.inner.events.clone()));
        let result = operation.await;
        scope.finish(result.is_ok());
        result
    }
    /// Buffer an explicitly dispatched online stanza and flush when it ends.
    /// This releases the shared buffer even if other operations are still running,
    /// matching processNodeWithBuffer. Dropping the future also releases it.
    pub async fn with_node_events<T>(
        &self,
        operation: impl std::future::Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        let scope = self.inner.events.node_scope();
        let result = operation.await;
        scope.finish()?;
        result
    }
    pub fn state(&self) -> ConnectionState {
        self.inner.state.borrow().clone()
    }
    pub async fn wait_for_open(&self, limit: Duration) -> Result<(), Error> {
        let mut state = self.inner.state.clone();
        timeout(limit, async {
            loop {
                let current = state.borrow().clone();
                match current {
                    ConnectionState::Open => return Ok(()),
                    ConnectionState::Closed { code, .. } => return Err(Error::Closed(code)),
                    ConnectionState::Connecting => (),
                }
                state.changed().await.map_err(|_| Error::Closed(428))?;
            }
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
    pub async fn query(
        &self,
        mut node: BinaryNode,
        limit: Option<Duration>,
    ) -> Result<BinaryNode, Error> {
        let token = self
            .inner
            .sequence
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::TagExhausted)?;
        if node.attrs.get("id").is_none_or(|s| s.is_empty()) {
            node.attrs
                .insert("id".into(), format!("{}{token}", self.inner.prefix));
        }
        self.start_query(node, token, limit).await?.answer().await
    }
    /// Hands a query to the connection, which registers its ID and sends it
    /// in order with other sends; the answer is awaited separately.
    async fn start_query(
        &self,
        node: BinaryNode,
        token: u64,
        limit: Option<Duration>,
    ) -> Result<StartedQuery, Error> {
        let (reply, receiver) = oneshot::channel();
        self.inner
            .commands
            .send(Command::Query {
                node,
                token,
                timeout: limit.unwrap_or(self.inner.query_timeout),
                reply,
            })
            .await
            .map_err(|_| self.closed_error())?;
        Ok(StartedQuery {
            socket: self.clone(),
            receiver,
            _guard: CancelGuard {
                sender: self.inner.cancel.clone(),
                token,
            },
        })
    }
    /// Sends a stanza that carries its own ID and returns a handle for its
    /// answer (for a message, the server's ack), so the caller can release
    /// its locks before waiting.
    pub(crate) async fn send_awaiting_answer(
        &self,
        node: BinaryNode,
    ) -> Result<StartedQuery, Error> {
        let token = self
            .inner
            .sequence
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::TagExhausted)?;
        self.start_query(node, token, None).await
    }
    pub async fn issue_privacy_tokens(
        &self,
        jids: &[String],
        timestamp: Option<u64>,
    ) -> Result<BinaryNode, Error> {
        let timestamp = match timestamp {
            Some(timestamp) => timestamp,
            None => std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|_| Error::Config)?
                .as_secs(),
        };
        self.query(crate::privacy::issuance_query(jids, timestamp), None)
            .await
    }
    pub async fn execute_usync(
        &self,
        query: &crate::usync::Query,
    ) -> Result<Option<crate::usync::ResultList>, Error> {
        let sequence = self
            .inner
            .sequence
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::TagExhausted)?;
        let stanza = query.stanza(&format!("{}{sequence}", self.inner.prefix))?;
        Ok(query.parse(&self.query(stanza, None).await?)?)
    }
    pub async fn on_whatsapp(&self, inputs: &[String]) -> Result<Vec<(String, bool)>, Error> {
        let query = crate::usync::contact_query(inputs);
        if query.users.is_empty() {
            return Ok(vec![]);
        }
        Ok(self
            .execute_usync(&query)
            .await?
            .map(|results| {
                results
                    .list
                    .into_iter()
                    .filter_map(|user| {
                        if matches!(
                            user.protocols.get("contact"),
                            Some(crate::usync::Value::Contact(true))
                        ) {
                            Some((user.id, true))
                        } else {
                            None
                        }
                    })
                    .collect()
            })
            .unwrap_or_default())
    }
    /// Upstream master #3274's `onWhatsApp`: phone numbers and LIDs (hosted
    /// kinds too). Numbers go in one query with the contact and LID
    /// protocols, LIDs in another with the LID protocol; each result names
    /// the account's number (or the LID, when no number is known) and its
    /// LID. The pairs found are learned, each new contact's session moved to
    /// its LID first. A new method, so [`Self::on_whatsapp`]'s query stays as
    /// it was; `None` when the one query sent gets no result.
    pub async fn on_whatsapp_with_lid(
        &self,
        inputs: &[String],
    ) -> Result<Option<Vec<OnWhatsApp>>, Error> {
        use crate::usync::{Protocol, Query, User, Value};
        let is_lid = |jid: &str| {
            crate::jid::Jid::parse(jid).is_some_and(|j| j.is_lid_user() || j.is_hosted_lid_user())
        };
        let is_pn = |jid: &str| {
            crate::jid::Jid::parse(jid).is_some_and(|j| j.is_pn_user() || j.is_hosted_pn_user())
        };
        let mut phone_query = Query::default();
        let mut lid_query = Query::default();
        for input in inputs {
            if is_lid(input) {
                if lid_query.users.is_empty() {
                    lid_query = lid_query.with_protocol(Protocol::Lid);
                }
                lid_query
                    .users
                    .push(User::with_id(crate::jid::normalized_user(input)));
            } else {
                if phone_query.users.is_empty() {
                    phone_query = phone_query
                        .with_protocol(Protocol::Contact)
                        .with_protocol(Protocol::Lid);
                }
                let phone = input.replacen('+', "", 1);
                let user = phone
                    .split('@')
                    .next()
                    .unwrap_or("")
                    .split(':')
                    .next()
                    .unwrap_or("");
                phone_query.users.push(User::with_phone(format!("+{user}")));
            }
        }
        let (phones, lids) = (!phone_query.users.is_empty(), !lid_query.users.is_empty());
        if !phones && !lids {
            return Ok(Some(vec![]));
        }
        let (phone_results, lid_results) = tokio::join!(
            async {
                if phones {
                    self.execute_usync(&phone_query).await
                } else {
                    Ok(None)
                }
            },
            async {
                if !lids {
                    return Ok(None);
                }
                match self.execute_usync(&lid_query).await {
                    Err(error) if phones => {
                        tracing::warn!(
                            ?error,
                            "LID lookup failed, returning only the phone number results"
                        );
                        Ok(None)
                    }
                    result => result,
                }
            }
        );
        let (phone_results, lid_results) = (phone_results?, lid_results?);
        if (phones && phone_results.is_none() && !lids)
            || (lids && lid_results.is_none() && !phones)
        {
            return Ok(None);
        }
        let text = |user: &crate::usync::ResultUser, name: &str| match user.protocols.get(name) {
            Some(Value::Text(text)) if !text.is_empty() => Some(text.clone()),
            _ => None,
        };
        let mut output = vec![];
        let mut pairs: Vec<crate::signal::mapping::Mapping> = vec![];
        for item in phone_results.iter().flat_map(|r| &r.list) {
            let Some(Value::Contact(exists)) = item.protocols.get("contact") else {
                continue;
            };
            if !exists {
                continue;
            }
            let id_is_lid = is_lid(&item.id);
            let lid = if id_is_lid {
                Some(item.id.clone())
            } else {
                text(item, "lid").filter(|lid| is_lid(lid))
            };
            let pn = if id_is_lid {
                item.pn.clone()
            } else {
                Some(item.id.clone())
            };
            if let (Some(lid), Some(pn)) = (&lid, &pn)
                && is_pn(pn)
            {
                pairs.push(crate::signal::mapping::Mapping {
                    lid: lid.clone(),
                    pn: pn.clone(),
                });
            }
            output.push(OnWhatsApp {
                jid: pn.unwrap_or_else(|| item.id.clone()),
                exists: *exists,
                lid,
            });
        }
        for item in lid_results.iter().flat_map(|r| &r.list) {
            let listed_lid = text(item, "lid");
            if listed_lid.is_none() && item.pn.is_none() {
                continue;
            }
            let lid = if is_lid(&item.id) {
                Some(item.id.clone())
            } else {
                listed_lid
            };
            let mut pn = [item.pn.as_deref(), Some(item.id.as_str())]
                .into_iter()
                .flatten()
                .find(|jid| is_pn(jid))
                .map(crate::jid::normalized_user);
            if let (Some(lid), Some(pn)) = (&lid, &pn) {
                pairs.push(crate::signal::mapping::Mapping {
                    lid: lid.clone(),
                    pn: pn.clone(),
                });
            } else if let Some(lid) = &lid {
                // The phone lookup of the same call may have just answered with the pair.
                let learned = pairs.iter().find(|p| &p.lid == lid).map(|p| p.pn.clone());
                let stored = match learned {
                    Some(pn) => Some(pn),
                    None => {
                        let mapping = self.inner.decryptor.direct.lid_mapping().clone();
                        let lid = lid.clone();
                        match tokio::task::spawn_blocking(move || mapping.get_pn_for_lid(&lid))
                            .await
                        {
                            Ok(Ok(pn)) => pn,
                            error => {
                                tracing::warn!(
                                    ?error,
                                    "failed to read the phone number of a LID, returning the LID"
                                );
                                None
                            }
                        }
                    }
                };
                pn = stored.map(|pn| crate::jid::normalized_user(&pn));
            }
            output.push(OnWhatsApp {
                jid: pn.unwrap_or_else(|| item.id.clone()),
                exists: true,
                lid,
            });
        }
        // The lookup itself succeeded, so its result is returned either way.
        self.learn_lid_mappings_or_warn(pairs, "onWhatsApp").await;
        Ok(Some(output))
    }
    pub async fn fetch_lid_mappings(
        &self,
        jids: &[String],
    ) -> Result<Vec<crate::signal::mapping::Mapping>, Error> {
        let mut query = crate::usync::Query::default().with_protocol(crate::usync::Protocol::Lid);
        query.context = "background".into();
        query.users = jids
            .iter()
            .filter(|jid| {
                let lid = crate::jid::Jid::parse(jid).is_some_and(|j| j.is_lid_user());
                if lid {
                    tracing::warn!("LID user found in LID fetch call");
                }
                !lid
            })
            .map(crate::usync::User::with_id)
            .collect();
        if query.users.is_empty() {
            return Ok(vec![]);
        }
        Ok(self
            .execute_usync(&query)
            .await?
            .map(|results| {
                results
                    .list
                    .into_iter()
                    .filter_map(|user| match user.protocols.get("lid") {
                        Some(crate::usync::Value::Text(lid)) if !lid.is_empty() => {
                            Some(crate::signal::mapping::Mapping {
                                pn: user.id,
                                lid: lid.clone(),
                            })
                        }
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default())
    }
    /// Resolve stored PN aliases, fetching missing users through background LID USync.
    pub async fn resolve_lid_mappings(
        &self,
        pns: &[String],
    ) -> Result<Vec<crate::signal::mapping::Mapping>, Error> {
        let mapping = self.inner.decryptor.direct.lid_mapping().clone();
        let inputs = pns.to_vec();
        let stored = tokio::task::spawn_blocking(move || mapping.get_lids_for_pns(&inputs))
            .await
            .map_err(|_| Error::Task)??;
        let known: std::collections::HashSet<_> = stored
            .iter()
            .filter_map(|p| crate::jid::Jid::parse(&p.pn).map(|j| j.user))
            .collect();
        let missing: indexmap::IndexSet<_> = pns
            .iter()
            .filter_map(|pn| crate::jid::Jid::parse(pn))
            .filter(|j| j.is_pn_user() || j.is_hosted_pn_user())
            .filter(|j| !known.contains(&j.user))
            .map(|j| crate::jid::encode(&j.user, "s.whatsapp.net", None, None))
            .collect();
        if missing.is_empty() {
            return Ok(stored);
        }
        let fetched = self
            .fetch_lid_mappings(&missing.into_iter().collect::<Vec<_>>())
            .await?;
        if fetched.is_empty() {
            tracing::warn!("USync fetch yielded no results for pending PNs");
        }
        let mapping = self.inner.decryptor.direct.lid_mapping().clone();
        let inputs = pns.to_vec();
        Ok(tokio::task::spawn_blocking(move || {
            mapping.store_mappings(&fetched)?;
            mapping.get_lids_for_pns(&inputs)
        })
        .await
        .map_err(|_| Error::Task)??)
    }
    /// Check unique sessions, resolve PN aliases and fetch missing/forced bundles.
    /// A PN device with no known LID is asked for by its PN (upstream master
    /// #3285, 7604d413); before, it was left out of the encrypt IQ.
    pub async fn assert_sessions(&self, jids: &[String], force: bool) -> Result<bool, Error> {
        self.assert_sessions_ready(jids, force, None).await
    }
    /// [`Self::assert_sessions`], adding to `ready` the devices that have a
    /// session now: those that had one and those whose bundle was set up
    /// (upstream master #3458). A store that fails adds none it fetched.
    pub(crate) async fn assert_sessions_ready(
        &self,
        jids: &[String],
        force: bool,
        mut ready: Option<&mut std::collections::HashSet<String>>,
    ) -> Result<bool, Error> {
        let unique = jids.iter().cloned().collect::<indexmap::IndexSet<_>>();
        let mut required = vec![];
        for jid in unique {
            if !force {
                let resolved = if crate::jid::Jid::parse(&jid)
                    .is_some_and(|j| j.is_pn_user() || j.is_hosted_pn_user())
                {
                    self.resolve_lid_mappings(std::slice::from_ref(&jid))
                        .await
                        .is_ok()
                } else {
                    true
                };
                let repository = self.inner.decryptor.direct.clone();
                let check = jid.clone();
                if resolved
                    && tokio::task::spawn_blocking(move || {
                        repository.validate_session(&check).unwrap_or(false)
                    })
                    .await
                    .map_err(|_| Error::Task)?
                {
                    if let Some(ready) = ready.as_deref_mut() {
                        ready.insert(jid);
                    }
                    continue;
                }
            }
            required.push(jid);
        }
        if required.is_empty() {
            return Ok(false);
        }
        let asked = required.clone();
        let mut wire = required
            .iter()
            .filter(|jid| {
                crate::jid::Jid::parse(jid)
                    .is_some_and(|j| j.is_lid_user() || j.is_hosted_lid_user())
            })
            .cloned()
            .collect::<Vec<_>>();
        let pns = required
            .into_iter()
            .filter(|jid| {
                crate::jid::Jid::parse(jid).is_some_and(|j| j.is_pn_user() || j.is_hosted_pn_user())
            })
            .collect::<Vec<_>>();
        // Upstream master #3285 (7604d413): the LID when mapped, per device,
        // otherwise the PN itself.
        let device_of =
            |jid: &str| crate::jid::Jid::parse(jid).map(|j| (j.user, j.device.unwrap_or(0)));
        let mapped: std::collections::HashMap<_, _> = self
            .resolve_lid_mappings(&pns)
            .await?
            .into_iter()
            .filter_map(|p| Some((device_of(&p.pn)?, p.lid)))
            .collect();
        wire.extend(pns.into_iter().map(|pn| {
            device_of(&pn)
                .and_then(|device| mapped.get(&device).cloned())
                .unwrap_or(pn)
        }));
        let result = self
            .query(
                crate::signal::wire::session_query_with_reason(&wire, force)?,
                None,
            )
            .await?;
        let repository = self.inner.decryptor.direct.clone();
        let (injected, set_up) = tokio::task::spawn_blocking(move || {
            crate::signal::wire::inject_session_bundles_reporting(&result, &repository)
        })
        .await
        .map_err(|_| Error::Task)?;
        if let Some(ready) = ready {
            // Each asked device by the address it was asked for (`wire`
            // keeps `asked`'s LIDs first, then its numbers, as built above).
            let device = |jid: &str| {
                crate::jid::Jid::parse(jid).map(|j| (j.user, j.device.unwrap_or(0), j.server))
            };
            let set_up: std::collections::HashSet<_> =
                set_up.iter().filter_map(|jid| device(jid)).collect();
            let kind = |jid: &String, lid: bool| {
                crate::jid::Jid::parse(jid).is_some_and(|j| {
                    if lid {
                        j.is_lid_user() || j.is_hosted_lid_user()
                    } else {
                        j.is_pn_user() || j.is_hosted_pn_user()
                    }
                })
            };
            let lids = asked.iter().filter(|jid| kind(jid, true));
            let pns = asked.iter().filter(|jid| kind(jid, false));
            for (jid, asked_as) in lids.chain(pns).zip(&wire) {
                if device(asked_as).is_some_and(|d| set_up.contains(&d)) {
                    ready.insert(jid.clone());
                }
            }
        }
        injected?;
        Ok(true)
    }
    /// Discover relay devices, refresh returned LID sessions, and persist device lists.
    pub async fn get_usync_devices(
        &self,
        jids: &[String],
        use_cache: bool,
        ignore_zero: bool,
    ) -> Result<Vec<crate::devices::Device>, Error> {
        let mut plan = self.inner.devices.plan(jids, use_cache).await?;
        if plan.to_fetch.is_empty() {
            return Ok(plan.devices);
        }
        let mut query = crate::usync::Query::default()
            .with_protocol(crate::usync::Protocol::Devices)
            .with_protocol(crate::usync::Protocol::Lid);
        query.context = "message".into();
        query.users = plan
            .to_fetch
            .iter()
            .map(crate::usync::User::with_id)
            .collect();
        let Some(result) = self.execute_usync(&query).await? else {
            return Ok(plan.devices);
        };
        let lid_results = result
            .list
            .iter()
            .filter_map(|u| match u.protocols.get("lid") {
                Some(crate::usync::Value::Text(lid)) if !lid.is_empty() => {
                    Some((u.id.clone(), lid.clone()))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if !lid_results.is_empty() {
            // Upstream 7.2.1 (#3067): a new session is forced only for LIDs this
            // reply maps for the first time or differently; for known ones a
            // session is only ensured. 7.0.2 forced every LID on every
            // device-cache miss, replacing each contact's open session.
            //
            // Upstream #3221 (after 7.2.4): only a reply pairing a LID with a
            // PN is a mapping. A query addressed by LID gets the same LID echoed
            // back; that is an already-addressed LID, neither stored (it was
            // logged as an invalid mapping) nor counted as new (which forced a
            // prekey fetch and a fresh session for it).
            let is_lid = |jid: &Option<crate::jid::Jid>| {
                jid.as_ref()
                    .is_some_and(|j| j.is_lid_user() || j.is_hosted_lid_user())
            };
            let is_pn = |jid: &Option<crate::jid::Jid>| {
                jid.as_ref()
                    .is_some_and(|j| j.is_pn_user() || j.is_hosted_pn_user())
            };
            let mut pairs = vec![];
            let mut known_lids = vec![];
            for (id, lid) in lid_results {
                let (id_jid, lid_jid) = (crate::jid::Jid::parse(&id), crate::jid::Jid::parse(&lid));
                if is_lid(&lid_jid) && is_pn(&id_jid) {
                    pairs.push(crate::signal::mapping::Mapping { lid, pn: id });
                } else if is_pn(&lid_jid) && is_lid(&id_jid) {
                    pairs.push(crate::signal::mapping::Mapping { lid: id, pn: lid });
                } else {
                    known_lids.push(lid);
                }
            }
            let mut new_lids = vec![];
            if !pairs.is_empty() {
                let mapping = self.inner.decryptor.direct.lid_mapping().clone();
                let updates = pairs.clone();
                let known = tokio::task::spawn_blocking(move || {
                    let by_pn: Vec<Option<(String, String)>> = updates
                        .iter()
                        .map(|pair| {
                            let lid = crate::jid::Jid::parse(&pair.lid)?;
                            let pn = crate::jid::Jid::parse(&pair.pn)?;
                            Some((pn.user, lid.user))
                        })
                        .collect();
                    let pn_users: Vec<String> =
                        by_pn.iter().flatten().map(|(pn, _)| pn.clone()).collect();
                    let existing = mapping.stored_lid_users(&pn_users)?;
                    mapping.store_mappings(&updates)?;
                    Ok::<_, Error>(
                        by_pn
                            .iter()
                            .map(|pair| {
                                pair.as_ref().is_some_and(|(pn, lid)| {
                                    !pn.is_empty()
                                        && !lid.is_empty()
                                        && existing.get(pn) == Some(lid)
                                })
                            })
                            .collect::<Vec<bool>>(),
                    )
                })
                .await
                .map_err(|_| Error::Task)??;
                for (pair, known) in pairs.into_iter().zip(known) {
                    if known {
                        known_lids.push(pair.lid);
                    } else {
                        new_lids.push(pair.lid);
                    }
                }
            }
            if !new_lids.is_empty()
                && let Err(error) = self.assert_sessions(&new_lids, true).await
            {
                tracing::warn!(
                    ?error,
                    count = new_lids.len(),
                    "failed to assert sessions for newly mapped LIDs"
                );
            }
            if !known_lids.is_empty()
                && let Err(error) = self.assert_sessions(&known_lids, false).await
            {
                tracing::warn!(
                    ?error,
                    count = known_lids.len(),
                    "failed to assert sessions for known LIDs"
                );
            }
        }
        let credentials = load_credentials(self.inner.store.clone()).await?;
        let extracted = crate::usync::extract_device_jids(
            &result.list,
            credentials.me_id()?,
            credentials
                .me
                .as_ref()
                .and_then(|me| me.lid.as_deref())
                .unwrap_or_default(),
            ignore_zero,
        )?;
        // Cache writes are serialized with device-list notifications.
        let update = {
            let _serial = self.inner.devices_lock.lock().await;
            self.inner.devices.update(extracted).await?
        };
        // Session migration looks device lists up by phone number only, so a
        // LID list can't replace that inventory (upstream 7.3.0, c6f6e84f).
        let updates = update
            .rosters
            .iter()
            .filter(|(key, _)| key.ends_with("@s.whatsapp.net"))
            .filter_map(|(_, devices)| {
                let first = devices.first()?;
                Some(crate::auth::KeyMutation::put(
                    &first.user,
                    crate::auth::KeyValue::DeviceList(
                        devices
                            .iter()
                            .map(|d| d.device.unwrap_or(0).to_string())
                            .collect(),
                    ),
                ))
            })
            .collect::<Vec<_>>();
        plan.devices.extend(update.devices);
        if !updates.is_empty() {
            let store = self.inner.store.clone();
            let outcome = tokio::task::spawn_blocking(move || {
                use crate::auth::KeyStore;
                store.set(&updates)
            })
            .await
            .map_err(|_| Error::Task)?;
            if let Err(error) = outcome {
                tracing::warn!(?error, "failed to persist discovered device lists");
            }
        }
        Ok(plan.devices)
    }
    pub async fn invalidate_user_devices(&self, jids: &[String]) -> Result<(), Error> {
        // Device lists are keyed by account JID (upstream 7.3.0, c6f6e84f).
        let keys = jids
            .iter()
            .map(|j| {
                crate::jid::Jid::parse(j)
                    .map(|j| crate::devices::cache_key(&j.user, &j.server))
                    .ok_or(crate::signal::Error::Address)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(self.inner.devices.invalidate_users(&keys).await?)
    }
    /// Fetch bundles and establish sessions on a blocking executor.
    pub async fn establish_sessions(
        &self,
        jids: &[String],
        repository: crate::signal::direct::Repository,
    ) -> Result<usize, Error> {
        if jids.is_empty() {
            return Ok(0);
        }
        let result = self
            .query(crate::signal::wire::session_query(jids)?, None)
            .await?;
        Ok(tokio::task::spawn_blocking(move || {
            crate::signal::wire::inject_session_bundles(&result, &repository)
        })
        .await
        .map_err(|_| Error::Task)??)
    }
    /// Decode/decrypt a received Node event using this socket's persistent keys.
    /// Consumes Signal counters; callers must process each stanza once, in arrival order.
    /// Disable automatic processing before using this on raw Node events.
    /// handle_message adds receipt/acknowledgement and retry orchestration.
    pub async fn decrypt_message(
        &self,
        node: BinaryNode,
    ) -> Result<crate::messages::Decrypted, Error> {
        let store = self.inner.store.clone();
        // Manual decryption keeps nothing in the durable inbox: its caller
        // has the result.
        let decryptor = self.inner.decryptor.as_ref().clone().with_inbox(false);
        let options = self.inner.decrypt_options();
        tokio::task::spawn_blocking(move || {
            let credentials = store.load_credentials()?;
            let me = credentials.me_id()?;
            let lid = credentials
                .me
                .as_ref()
                .and_then(|me| me.lid.as_deref())
                .unwrap_or_default();
            Ok(crate::messages::decrypt_node_with(
                &node, me, lid, &decryptor, options,
            )?)
        })
        .await
        .map_err(|_| Error::Task)?
    }
    /// Encrypt a fanout using persistent sessions. Session discovery and stanza relay
    /// are separate steps; this call consumes counters for successful recipients.
    pub async fn create_participant_nodes(
        &self,
        recipients: Vec<String>,
        message: proto::Message,
        extra_attrs: indexmap::IndexMap<String, String>,
        device_sent_message: Option<proto::Message>,
    ) -> Result<crate::relay::ParticipantNodes, Error> {
        if recipients.is_empty() {
            return Ok(Default::default());
        }
        let repository = crate::relay::Repository::with_mappings(
            self.inner.store.clone(),
            self.inner.decryptor.direct.lid_mapping().clone(),
        );
        let patch = self.inner.patch_message_before_sending.clone();
        tokio::task::spawn_blocking(move || {
            Ok(repository.transaction(&recipients, |transaction| {
                let credentials = transaction.credentials()?;
                let me = credentials.me_id()?;
                let lid = credentials.me.as_ref().and_then(|me| me.lid.as_deref());
                crate::relay::create_participant_nodes_patched(
                    crate::relay::Fanout {
                        recipients: &recipients,
                        message: &message,
                        me,
                        me_lid: lid,
                        extra_attrs: &extra_attrs,
                        device_sent_message: device_sent_message.as_ref(),
                    },
                    transaction,
                    |message, recipients| patch.apply(message, Some(recipients)),
                )
            })?)
        })
        .await
        .map_err(|_| Error::Task)?
    }
    pub async fn relay_newsletter(
        &self,
        destination: &str,
        message: &proto::Message,
        message_id: Option<&str>,
        options: &crate::relay::StanzaOptions,
    ) -> Result<String, Error> {
        if !crate::jid::Jid::parse(destination).is_some_and(|jid| jid.is_newsletter()) {
            return Err(crate::relay::Error::Recipient.into());
        }
        self.relay_message(
            destination,
            message.clone(),
            RelayOptions {
                message_id: message_id.map(str::to_owned),
                stanza: options.clone(),
                ..Default::default()
            },
        )
        .await
    }
    pub async fn send_node(&self, node: BinaryNode) -> Result<(), Error> {
        let (reply, receiver) = oneshot::channel();
        self.inner
            .commands
            .send(Command::Send { node, reply })
            .await
            .map_err(|_| self.closed_error())?;
        receiver.await.map_err(|_| self.closed_error())?
    }
    pub async fn request_pairing_code(
        &self,
        phone: impl Into<String>,
        code: Option<String>,
    ) -> Result<String, Error> {
        let (reply, receiver) = oneshot::channel();
        self.inner
            .commands
            .send(Command::PairingCode {
                phone: phone.into(),
                code,
                reply,
            })
            .await
            .map_err(|_| self.closed_error())?;
        receiver.await.map_err(|_| self.closed_error())?
    }
    pub async fn close(&self) -> Result<(), Error> {
        self.close_inner(false, false).await
    }
    /// Unlink this device and close. Upstream sends `remove-companion-device`
    /// and closes without waiting; on an open connection this waits for the
    /// server's answer first (up to the query timeout), and a 401 close that
    /// the removal itself causes counts as success.
    pub async fn logout(&self) -> Result<(), Error> {
        if !matches!(self.state(), ConnectionState::Open) {
            return self.close_inner(true, true).await;
        }
        let credentials = load_credentials(self.inner.store.clone()).await?;
        let Some(jid) = credentials.me.as_ref().map(|me| me.id.clone()) else {
            return self.close_inner(true, false).await;
        };
        let removed = self
            .query(
                BinaryNode::new("iq")
                    .attr("to", "@s.whatsapp.net")
                    .attr("type", "set")
                    .attr("xmlns", "md")
                    .with_content(crate::binary::NodeContent::Children(vec![
                        BinaryNode::new("remove-companion-device")
                            .attr("jid", jid)
                            .attr("reason", "user_initiated"),
                    ])),
                None,
            )
            .await;
        match &removed {
            Ok(_) => tracing::info!("companion device removed"),
            Err(error) => tracing::warn!(?error, "remove-companion-device failed"),
        }
        match self.close_inner(true, false).await {
            Err(Error::Closed(401)) => Ok(()),
            result => result,
        }
    }
    async fn close_inner(&self, logout: bool, remove: bool) -> Result<(), Error> {
        let (reply, receiver) = oneshot::channel();
        self.inner
            .commands
            .send(Command::Close {
                logout,
                remove,
                reply,
            })
            .await
            .map_err(|_| self.closed_error())?;
        receiver.await.map_err(|_| self.closed_error())?
    }
    fn closed_error(&self) -> Error {
        match self.state() {
            ConnectionState::Closed { code, .. } => Error::Closed(code),
            _ => Error::Closed(428),
        }
    }
}
/// What `Socket::connect` and `Socket::new` check and adjust in the
/// configuration before anything connects.
fn prepare(config: &mut Config) -> Result<(), Error> {
    // Upstream 7.2.0 (c4c8c2cd) always advertises group history support
    // when pairing; here only with `receive_group_history`.
    if config.receive_group_history && config.payload.history_sync_config.is_none() {
        config.payload.history_sync_config = Some(proto::device_props::HistorySyncConfig {
            support_group_history: Some(true),
            ..connection::upstream_history_sync_config()
        });
    }
    if config.payload.browser.1.to_lowercase().contains("android") {
        tracing::warn!(
            "⚠️ Using the Android browser is experimental and may lead to unexpected behavior. Use at your own risk."
        );
    }
    // Upstream asks the predicate about each of PROCESSABLE_HISTORY_TYPES
    // (0..=6), every one of them, before counting the refusals.
    let refused = (0..=6)
        .filter(|&sync_type| {
            !config
                .history_policy
                .should_process(&crate::proto::message::HistorySyncNotification {
                    sync_type: Some(sync_type),
                    ..Default::default()
                })
        })
        .count();
    let sync_disabled = refused == 7;
    if sync_disabled {
        tracing::warn!(
            "⚠️ DANGER: DISABLING ALL SYNC BY shouldSyncHistoryMsg PREVENTS BAILEYS FROM ACCESSING INITIAL LID MAPPINGS, LEADING TO INSTABILIY AND SESSION ERRORS"
        );
    }
    if config.connect_timeout.is_zero()
        || config.query_timeout.is_zero()
        || config.keep_alive_interval.is_zero()
        || config.event_capacity == 0
        || config.max_pending_queries == 0
        || config.qr_timeout.is_some_and(|d| d.is_zero())
    {
        return Err(Error::Config);
    }
    Ok(())
}
/// The WebSocket and Noise handshake of one connection.
async fn handshake(
    config: &Config,
    credentials: &Credentials,
) -> Result<(WebSocket, NoiseHandler), Error> {
    let url = websocket_url(&config.url, credentials.routing_info.as_deref())?;
    let mut request = url.as_str().into_client_request()?;
    request
        .headers_mut()
        .insert("origin", config.origin.parse().map_err(|_| Error::Config)?);
    for (name, value) in &config.headers {
        request.headers_mut().insert(
            tungstenite::http::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| Error::Config)?,
            value.parse().map_err(|_| Error::Config)?,
        );
    }
    let ((ws, _), noise) = timeout(config.connect_timeout, async {
        let (mut ws, response) = match &config.proxy {
            Some(proxy) => {
                let host = url.host_str().ok_or(Error::Config)?;
                let port = url.port_or_known_default().ok_or(Error::Config)?;
                let stream = proxy::connect(proxy, host, port).await?;
                tokio_tungstenite::client_async_tls(request, stream).await?
            }
            None => tokio_tungstenite::connect_async(request).await?,
        };
        let ephemeral = crypto::KeyPair::generate()?;
        let public = ephemeral.public;
        let mut noise_config = config.noise.clone();
        noise_config.routing_info = credentials.routing_info.clone();
        let mut noise = NoiseHandler::new(ephemeral, noise_config)?;
        tracing::info!(browser = ?config.payload.browser, "connected to WA");
        let hello = proto::HandshakeMessage {
            client_hello: Some(proto::handshake_message::ClientHello {
                ephemeral: Some(public.to_vec()),
                ..Default::default()
            }),
            ..Default::default()
        };
        ws.send(tungstenite::Message::Binary(
            noise.encode_frame(&hello.encode_to_vec())?.into(),
        ))
        .await?;
        let server_hello = loop {
            if let Some(noise::Frame::Handshake(frame)) = noise.next_frame()? {
                break proto::HandshakeMessage::decode(frame.as_slice())?;
            }
            match ws.next().await {
                Some(Ok(tungstenite::Message::Binary(bytes))) => noise.push_bytes(&bytes)?,
                Some(Ok(tungstenite::Message::Ping(bytes))) => {
                    ws.send(tungstenite::Message::Pong(bytes)).await?
                }
                Some(Ok(tungstenite::Message::Pong(_))) => (),
                Some(Ok(tungstenite::Message::Close(_))) | None => {
                    return Err(Error::Closed(428));
                }
                Some(Err(e)) => return Err(e.into()),
                _ => return Err(Error::Config),
            }
        };
        let static_key = noise.process_handshake(&server_hello, &credentials.noise_key)?;
        let me = credentials
            .me
            .as_ref()
            .filter(|_| !connection::pairing_pending(credentials));
        let payload = if let Some(me) = me {
            let payload = connection::login_payload(&me.id, &config.payload)?;
            tracing::info!("logging in...");
            payload
        } else {
            let payload = connection::registration_payload(credentials, &config.payload)?;
            tracing::info!("not logged in, attempting registration...");
            payload
        };
        let finish = proto::HandshakeMessage {
            client_finish: Some(proto::handshake_message::ClientFinish {
                r#static: Some(static_key),
                payload: Some(noise.encrypt(&payload.encode_to_vec())?),
                ..Default::default()
            }),
            ..Default::default()
        };
        ws.send(tungstenite::Message::Binary(
            noise.encode_frame(&finish.encode_to_vec())?.into(),
        ))
        .await?;
        noise.finish_init()?;
        Ok::<_, Error>(((ws, response), noise))
    })
    .await
    .map_err(|_| Error::Timeout)??;
    Ok((ws, noise))
}
async fn load_credentials(store: SqliteAuthStore) -> Result<Credentials, Error> {
    tokio::task::spawn_blocking(move || store.load_credentials())
        .await
        .map_err(|_| Error::Task)?
        .map_err(Error::from)
}
async fn save_credentials(store: SqliteAuthStore, credentials: Credentials) -> Result<(), Error> {
    tokio::task::spawn_blocking(move || store.save_credentials(&credentials))
        .await
        .map_err(|_| Error::Task)?
        .map_err(Error::from)
}
/// Callback names emitted by Baileys' stanza router, for equivalent Rust filters.
pub fn callback_names(node: &BinaryNode) -> Vec<String> {
    let child = node
        .all_children()
        .first()
        .map(|c| c.tag.as_str())
        .unwrap_or("");
    let mut names = Vec::new();
    for (key, value) in &node.attrs {
        names.push(format!("CB:{},{key}:{value},{child}", node.tag));
        names.push(format!("CB:{},{key}:{value}", node.tag));
        names.push(format!("CB:{},{key}", node.tag));
    }
    names.push(format!("CB:{},,{child}", node.tag));
    names.push(format!("CB:{}", node.tag));
    names
}

/// The WebSocket address. Upstream 7.2.3 (#3137): only the default endpoint gets
/// the account's routing data; custom URLs are left as they are.
fn websocket_url(address: &str, routing: Option<&[u8]>) -> Result<url::Url, Error> {
    let mut url = url::Url::parse(address).map_err(|_| Error::Config)?;
    if !matches!(url.scheme(), "ws" | "wss") {
        return Err(Error::Config);
    }
    if url.as_str() == defaults::DEFAULT_WEBSOCKET_URL
        && let Some(routing) = routing.filter(|r| !r.is_empty())
    {
        url.query_pairs_mut()
            .append_pair("ED", &URL_SAFE_NO_PAD.encode(routing));
    }
    Ok(url)
}
#[cfg(test)]
mod websocket_url_tests {
    use super::*;
    #[test]
    fn routing_goes_only_to_the_default_endpoint() {
        let url = |a: &str, r: Option<&[u8]>| websocket_url(a, r).unwrap().to_string();
        assert_eq!(
            url(defaults::DEFAULT_WEBSOCKET_URL, Some(b"route")),
            "wss://web.whatsapp.com/ws/chat?ED=cm91dGU"
        );
        assert_eq!(
            url(defaults::DEFAULT_WEBSOCKET_URL, Some(b"")),
            defaults::DEFAULT_WEBSOCKET_URL
        );
        assert_eq!(
            url(defaults::DEFAULT_WEBSOCKET_URL, None),
            defaults::DEFAULT_WEBSOCKET_URL
        );
        assert_eq!(
            url("wss://proxy.example/ws/chat", Some(b"route")),
            "wss://proxy.example/ws/chat"
        );
        assert!(websocket_url("tcp://web.whatsapp.com", None).is_err());
    }
}
