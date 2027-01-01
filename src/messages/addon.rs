//! Upstream 7.3.1's `Utils/message-addon.ts`: one decryption core for every
//! message that piggybacks on a parent's `messageContextInfo.messageSecret`
//! (WA Web `WAWebAddonEncryption`, `WAWebBotMessageSecret`): poll votes,
//! encrypted reactions and comments, event responses, secret-encrypted event,
//! message and poll edits, poll option additions, and Meta AI `msmsg` replies.
//!
//! Upstream master hunks of 2026-12-22 are ported early (see SHORTCOMINGS.md):
//! a bot reply's author must be a bot JID, its target sender is also tried
//! as given (normalised), and its parent is also looked for under the chat's
//! other form (`target_chat_lid`).
//!
//! The decision logic is synchronous and pure: the parent and LID/PN lookups
//! come from a [`Lookups`] the caller supplies. They block on the store or the
//! app, so async callers run [`decrypt`] and [`decrypt_bot`] on a blocking
//! thread.
use super::{secret_crypto, secrets};
use crate::proto;
use prost::Message as _;
use std::collections::HashMap;
use zeroize::Zeroizing;

/// The default `message_edit_window_duration_seconds` WA AB prop.
pub const MESSAGE_EDIT_WINDOW_SECONDS: u64 = 20 * 60;

/// Upstream's `MessageAddonKind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    PollVote,
    EncReaction,
    EncComment,
    EventResponse,
    EventEdit,
    MessageEdit,
    PollEdit,
    PollAddOption,
    BotMessage,
}
impl Kind {
    /// Upstream's string for the kind.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PollVote => "pollVote",
            Self::EncReaction => "encReaction",
            Self::EncComment => "encComment",
            Self::EventResponse => "eventResponse",
            Self::EventEdit => "eventEdit",
            Self::MessageEdit => "messageEdit",
            Self::PollEdit => "pollEdit",
            Self::PollAddOption => "pollAddOption",
            Self::BotMessage => "botMessage",
        }
    }
    /// The HKDF use case; none for bot replies, which have their own key.
    pub const fn use_case(self) -> Option<secret_crypto::UseCase> {
        use secret_crypto::UseCase;
        Some(match self {
            Self::PollVote => UseCase::PollVote,
            Self::EncReaction => UseCase::EncReaction,
            Self::EncComment => UseCase::EncComment,
            Self::EventResponse => UseCase::EventResponse,
            Self::EventEdit => UseCase::EventEdit,
            Self::MessageEdit => UseCase::MessageEdit,
            Self::PollEdit => UseCase::PollEdit,
            Self::PollAddOption => UseCase::PollAddOption,
            Self::BotMessage => return None,
        })
    }
    /// Edits must come from the parent's author.
    const fn is_edit(self) -> bool {
        matches!(self, Self::EventEdit | Self::MessageEdit | Self::PollEdit)
    }
}
impl std::fmt::Display for Kind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Upstream's `MessageAddonFailureReason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Reason {
    /// The message carries no add-on this module understands.
    NotAddon,
    /// A missing target key, an IV that is not 12 bytes, a payload shorter
    /// than the GCM tag, or a bad msmsg envelope or author.
    InvalidEnvelope,
    /// No parent under its key or its LID/PN alternate.
    ParentMissing,
    SecretMissing,
    SecretBadLength,
    /// No JID candidate pair authenticated.
    DecryptFailed,
    /// Decrypted, but the plaintext is not the expected protobuf.
    DecodeFailed,
    /// Decoded, but the payload breaks a WA rule (missing reaction timestamp,
    /// bad option hash, edit key mismatch).
    InvalidPayload,
    /// An edit whose author is not the parent's author.
    SenderMismatch,
    /// A message edit authored 20 minutes or more after its parent.
    OutsideEditWindow,
}
impl Reason {
    /// Upstream's string for the reason.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotAddon => "not-addon",
            Self::InvalidEnvelope => "invalid-envelope",
            Self::ParentMissing => "parent-missing",
            Self::SecretMissing => "secret-missing",
            Self::SecretBadLength => "secret-bad-length",
            Self::DecryptFailed => "decrypt-failed",
            Self::DecodeFailed => "decode-failed",
            Self::InvalidPayload => "invalid-payload",
            Self::SenderMismatch => "sender-mismatch",
            Self::OutsideEditWindow => "outside-edit-window",
        }
    }
    /// Upstream logs these two at debug and every other failure at warn.
    pub const fn is_expected(self) -> bool {
        matches!(self, Self::ParentMissing | Self::SecretMissing)
    }
}
impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An add-on found in a message (upstream's `MessageAddonEnvelope`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Envelope<'a> {
    pub kind: Kind,
    pub target_key: Option<&'a proto::MessageKey>,
    pub enc_payload: Option<&'a [u8]>,
    pub enc_iv: Option<&'a [u8]>,
}

/// The add-on in a message, looking through future-proof wrappers (upstream's
/// `getMessageAddonEnvelope`). A `secretEncryptedMessage` of type 0, 3
/// (scheduled) or one unknown here is none.
pub fn envelope(message: Option<&proto::Message>) -> Option<Envelope<'_>> {
    let content = crate::relay::normalize(message)?;
    fn bytes(b: &Option<Vec<u8>>) -> Option<&[u8]> {
        b.as_deref()
    }
    if let Some(poll) = content.poll_update_message.as_ref() {
        let vote = poll.vote.as_ref();
        return Some(Envelope {
            kind: Kind::PollVote,
            target_key: poll.poll_creation_message_key.as_ref(),
            enc_payload: vote.and_then(|v| bytes(&v.enc_payload)),
            enc_iv: vote.and_then(|v| bytes(&v.enc_iv)),
        });
    }
    if let Some(m) = content.enc_reaction_message.as_ref() {
        return Some(Envelope {
            kind: Kind::EncReaction,
            target_key: m.target_message_key.as_ref(),
            enc_payload: bytes(&m.enc_payload),
            enc_iv: bytes(&m.enc_iv),
        });
    }
    if let Some(m) = content.enc_comment_message.as_ref() {
        return Some(Envelope {
            kind: Kind::EncComment,
            target_key: m.target_message_key.as_ref(),
            enc_payload: bytes(&m.enc_payload),
            enc_iv: bytes(&m.enc_iv),
        });
    }
    if let Some(m) = content.enc_event_response_message.as_ref() {
        return Some(Envelope {
            kind: Kind::EventResponse,
            target_key: m.event_creation_message_key.as_ref(),
            enc_payload: bytes(&m.enc_payload),
            enc_iv: bytes(&m.enc_iv),
        });
    }
    let m = content.secret_encrypted_message.as_ref()?;
    let kind = match m.secret_enc_type? {
        1 => Kind::EventEdit,
        2 => Kind::MessageEdit,
        4 => Kind::PollEdit,
        5 => Kind::PollAddOption,
        _ => return None,
    };
    Some(Envelope {
        kind,
        target_key: m.target_message_key.as_ref(),
        enc_payload: bytes(&m.enc_payload),
        enc_iv: bytes(&m.enc_iv),
    })
}

/// The add-on kind of a message, if it has one (upstream's `getMessageAddonKind`).
pub fn kind(message: Option<&proto::Message>) -> Option<Kind> {
    envelope(message).map(|e| e.kind)
}

/// Whether `processMessage` takes the add-on branch for a message: it has an
/// add-on, and neither a protocol message nor a reaction, whose branches
/// come first.
pub fn takes_branch(message: Option<&proto::Message>) -> bool {
    let Some(content) = crate::relay::normalize(message) else {
        return false;
    };
    content.protocol_message.is_none()
        && content.reaction_message.is_none()
        && kind(Some(content)).is_some()
}

/// A parent as a lookup returns it (upstream's `MessageAddonParent`). An empty
/// secret still counts as found: the lookup stops there and the add-on fails
/// as `secret-missing`.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Parent {
    pub message_secret: Option<Vec<u8>>,
    /// The parent's send time in seconds; enables the message-edit window.
    pub timestamp_s: Option<u64>,
}
impl Parent {
    /// The parent as the app's `get_message` gives it (upstream's
    /// `makeAddonParentLookup`): its secret, and no send time.
    pub fn from_message(message: &proto::Message) -> Self {
        Self {
            message_secret: secrets::message_secret(Some(message)).map(<[u8]>::to_vec),
            timestamp_s: None,
        }
    }
}
impl From<secrets::Parent> for Parent {
    fn from(parent: secrets::Parent) -> Self {
        Self {
            message_secret: Some(parent.message_secret.clone()),
            timestamp_s: parent.timestamp_s,
        }
    }
}
impl std::fmt::Debug for Parent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Parent")
            .field(
                "message_secret_len",
                &self.message_secret.as_ref().map(Vec::len),
            )
            .field("timestamp_s", &self.timestamp_s)
            .finish()
    }
}
impl Drop for Parent {
    fn drop(&mut self) {
        if let Some(secret) = self.message_secret.as_mut() {
            zeroize::Zeroize::zeroize(secret);
        }
    }
}

/// Where the parent was found.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Source {
    /// The message-secret store, under the target key.
    Stored,
    /// The store, under the key's LID/PN alternate.
    StoredAlternate,
    /// The app's `get_message`, under the target key.
    App,
    /// The app, under the alternate key.
    AppAlternate,
}

/// The lookups the decryption needs (upstream's `MessageAddonDeps`). A failing
/// lookup is a miss; implementations log their own errors.
pub trait Lookups {
    /// A parent the message-secret store kept (upstream's `getStoredParent`).
    fn stored_parent(&self, key: &proto::MessageKey) -> Option<Parent>;
    /// A parent from the app (upstream's `getParent`, the socket's `get_message`).
    fn app_parent(&self, key: &proto::MessageKey) -> Option<Parent>;
    /// The PN of a plain `@lid` user, or the LID of a plain `@s.whatsapp.net`
    /// one; only asked for those two forms.
    fn alternate(&self, plain: &str) -> Option<String>;
}

/// Our account, as in the credentials' `me`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Me<'a> {
    pub id: &'a str,
    pub lid: Option<&'a str>,
}

/// A received add-on, after `incoming::clean` has moved its target key into our
/// perspective (upstream's `DecryptMessageAddonInput` without `bot`).
#[derive(Debug, Clone, Copy)]
pub struct Input<'a> {
    /// The add-on's own key, from our perspective.
    pub key: &'a proto::MessageKey,
    /// The key's `participantAlt` and `remoteJidAlt` (`KeyMetadata`).
    pub participant_alt: Option<&'a str>,
    pub remote_jid_alt: Option<&'a str>,
    pub message: Option<&'a proto::Message>,
    /// The add-on's timestamp in seconds, for the message-edit window.
    pub message_timestamp: Option<u64>,
}

/// The parsed `<message>` children of a `<enc type="msmsg">` Meta AI reply
/// (upstream's `BotMessageInput`).
#[derive(Debug, Clone, Copy)]
pub struct BotInput<'a> {
    /// The content of `<enc type="msmsg">`: a `MessageSecretMessage`.
    pub ciphertext: &'a [u8],
    /// The bot that wrote the reply (stanza `participant` or `from`).
    pub author: &'a str,
    /// `<meta target_id>`: our message the bot is answering.
    pub target_id: &'a str,
    /// `<meta target_sender_jid>`.
    pub target_sender_jid: Option<&'a str>,
    /// `<meta target_chat_jid>`.
    pub target_chat_jid: Option<&'a str>,
    /// `<meta target_chat_jid_lid>`: the same chat by LID (master 721f439e).
    pub target_chat_lid: Option<&'a str>,
    /// `<bot edit_target_id>`.
    pub edit_target_id: Option<&'a str>,
    /// `<bot edit>`: first, full, inner or last.
    pub edit_type: Option<&'a str>,
}

/// A decrypted add-on's content, by kind.
#[derive(Debug, Clone, PartialEq)]
pub enum Content {
    PollVote(proto::message::PollVoteMessage),
    Reaction(proto::message::ReactionMessage),
    EventResponse(proto::message::EventResponseMessage),
    /// Comments, edits, poll option additions and bot replies.
    Message(Box<proto::Message>),
}

/// The JIDs that authenticated: the parent's author and the add-on's (for a
/// bot reply: the target sender and the bot).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsedJids {
    pub original: String,
    pub addon: String,
}

/// A decrypted add-on (upstream's `{ ok: true, ... }`).
#[derive(Debug, Clone, PartialEq)]
pub struct Decrypted {
    pub kind: Kind,
    pub content: Content,
    /// The parent's key, from our perspective.
    pub target_key: proto::MessageKey,
    pub used_jids: UsedJids,
    pub plaintext: Zeroizing<Vec<u8>>,
    /// The position of `used_jids` among the candidates tried, in WA Web's
    /// order (upstream's crypto returns it; its result drops it).
    pub index: usize,
    /// Not upstream: which lookup found the parent.
    pub source: Source,
}

/// A failed add-on (upstream's `{ ok: false, ... }`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub reason: Reason,
    pub kind: Option<Kind>,
    pub target_key: Option<proto::MessageKey>,
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.kind {
            Some(kind) => write!(f, "{kind} add-on: {}", self.reason),
            None => write!(f, "add-on: {}", self.reason),
        }
    }
}
impl std::error::Error for Failure {}

fn fail(reason: Reason, kind: Option<Kind>, target_key: Option<&proto::MessageKey>) -> Failure {
    Failure {
        reason,
        kind,
        target_key: target_key.cloned(),
    }
}

fn present(value: Option<&str>) -> Option<&str> {
    value.filter(|v| !v.is_empty())
}
/// `jidNormalizedUser`: user and server, without device or agent, `c.us` as
/// `s.whatsapp.net`; empty for a string that is no JID.
fn normalized_user(jid: &str) -> String {
    let (Some(user), Some((_, server))) = (secrets::decoded_user(jid), jid.split_once('@')) else {
        return String::new();
    };
    format!(
        "{user}@{}",
        if server == "c.us" {
            "s.whatsapp.net"
        } else {
            server
        }
    )
}
/// `areJidsSameUser`.
fn same_user(a: &str, b: &str) -> bool {
    secrets::decoded_user(a) == secrets::decoded_user(b)
}
fn is_lid(jid: &str) -> bool {
    jid.ends_with("@lid")
}
fn is_pn(jid: &str) -> bool {
    jid.ends_with("@s.whatsapp.net")
}
fn is_group(jid: &str) -> bool {
    jid.ends_with("@g.us")
}

/// One user in every form known: LID, PN and the form it was given in, all
/// without device (upstream's `AddonJidForms`). Empty strings are absent.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Forms {
    pub stored: String,
    pub lid: Option<String>,
    pub pn: Option<String>,
}

/// JID pairs to try, in WA Web's order (`WAWebAddonEncryption.decryptAddOn`):
/// LID/LID, PN/PN, the forms as stored, then the mixed pairs, then the rest of
/// the cross product, without repeats or empty JIDs (upstream's
/// `buildAddonJidCandidates`).
pub fn candidates(original: &Forms, addon: &Forms) -> Vec<(String, String)> {
    let all = |f: &Forms| [f.lid.clone(), f.pn.clone(), Some(f.stored.clone())];
    let (o, a) = (all(original), all(addon));
    let mut ordered = vec![
        (o[0].clone(), a[0].clone()),
        (o[1].clone(), a[1].clone()),
        (o[2].clone(), a[2].clone()),
        (o[0].clone(), a[1].clone()),
        (o[1].clone(), a[0].clone()),
    ];
    for x in &o {
        for y in &a {
            ordered.push((x.clone(), y.clone()));
        }
    }
    let mut pairs: Vec<(String, String)> = Vec::new();
    for (x, y) in ordered {
        let (Some(x), Some(y)) = (x.filter(|s| !s.is_empty()), y.filter(|s| !s.is_empty())) else {
            continue;
        };
        if !pairs.iter().any(|(px, py)| *px == x && *py == y) {
            pairs.push((x, y));
        }
    }
    pairs
}

/// Upstream's `isSameUser`: two forms proven to be one user. Unresolvable mixed
/// forms do not count.
fn is_same_user(a: &Forms, b: &Forms) -> bool {
    a.lid.is_some() && a.lid == b.lid || a.pn.is_some() && a.pn == b.pn || a.stored == b.stored
}

/// Upstream's `JidFormResolver`: users in all their forms, from known pairs and
/// the LID mapping, with the alternates found kept for the call.
struct Resolver<'a, L: Lookups + ?Sized> {
    lookups: &'a L,
    me: Me<'a>,
    alternates: HashMap<String, String>,
}
impl<'a, L: Lookups + ?Sized> Resolver<'a, L> {
    fn new(lookups: &'a L, me: Me<'a>, known: &[(Option<&str>, Option<&str>)]) -> Self {
        let mut alternates = HashMap::new();
        for (a, b) in known {
            let (Some(a), Some(b)) = (present(*a), present(*b)) else {
                continue;
            };
            let (a, b) = (secrets::plain_jid(a), secrets::plain_jid(b));
            if !a.is_empty() && !b.is_empty() && a != b {
                alternates.insert(a.clone(), b.clone());
                alternates.insert(b, a);
            }
        }
        Self {
            lookups,
            me,
            alternates,
        }
    }
    fn me_forms(&self) -> Forms {
        let pn = secrets::plain_jid(self.me.id);
        let lid = present(self.me.lid).map(secrets::plain_jid);
        Forms {
            stored: pn.clone(),
            pn: Some(pn).filter(|s| !s.is_empty()),
            lid: lid.filter(|s| !s.is_empty()),
        }
    }
    fn is_me(&self, jid: &str) -> bool {
        same_user(jid, self.me.id) || present(self.me.lid).is_some_and(|lid| same_user(jid, lid))
    }
    /// The mapping's answer for a plain JID, not yet kept.
    fn ask(&self, plain: &str) -> Option<String> {
        if !is_lid(plain) && !is_pn(plain) {
            return None;
        }
        self.lookups
            .alternate(plain)
            .map(|found| secrets::plain_jid(&found))
            .filter(|alt| !alt.is_empty())
    }
    fn keep(&mut self, plain: &str, alt: Option<String>) -> Option<String> {
        let alt = alt?;
        self.alternates.insert(plain.to_owned(), alt.clone());
        self.alternates.insert(alt.clone(), plain.to_owned());
        Some(alt)
    }
    fn alternate(&mut self, plain: &str) -> Option<String> {
        if let Some(known) = self.alternates.get(plain) {
            return Some(known.clone());
        }
        let alt = self.ask(plain);
        self.keep(plain, alt)
    }
    /// The forms of a user other than us, with the alternate already resolved.
    fn forms_with(&self, jid: &str, alt: Option<String>) -> Forms {
        let stored = normalized_user(jid);
        let plain = secrets::plain_jid(jid);
        if is_lid(&plain) {
            Forms {
                stored,
                lid: Some(plain),
                pn: alt,
            }
        } else if is_pn(&plain) {
            Forms {
                stored,
                pn: Some(plain),
                lid: alt,
            }
        } else {
            Forms {
                stored,
                ..Forms::default()
            }
        }
    }
    fn forms(&mut self, jid: &str) -> Forms {
        self.forms_pair(jid, None).0
    }
    /// The forms of one or two users. As upstream resolves both at once, an
    /// alternate neither has yet is asked for each, even for the same user.
    fn forms_pair(&mut self, first: &str, second: Option<&str>) -> (Forms, Option<Forms>) {
        let pending = |this: &Self, jid: &str| {
            let plain = secrets::plain_jid(jid);
            let known = this.alternates.get(&plain).cloned();
            (this.is_me(jid), plain, known)
        };
        let a = pending(self, first);
        let b = second.map(|jid| pending(self, jid));
        let resolve =
            |this: &mut Self, jid: &str, (me, plain, known): (bool, String, Option<String>)| {
                if me {
                    return this.me_forms();
                }
                let alt = match known {
                    Some(known) => Some(known),
                    None => {
                        let alt = this.ask(&plain);
                        this.keep(&plain, alt)
                    }
                };
                this.forms_with(jid, alt)
            };
        let first_forms = resolve(self, first, a);
        let second_forms = second.zip(b).map(|(jid, b)| resolve(self, jid, b));
        (first_forms, second_forms)
    }
}

/// Upstream's `lookupParent`: the store, the store under the LID/PN alternate
/// key, the app, the app under the alternate key. The first with a secret
/// wins; else the app's own answer, if any.
fn lookup_parent<L: Lookups + ?Sized>(
    target: &proto::MessageKey,
    resolver: &mut Resolver<'_, L>,
) -> Option<(Parent, Source)> {
    let mut alt_key: Option<Option<proto::MessageKey>> = None;
    let mut alt = |resolver: &mut Resolver<'_, L>| -> Option<proto::MessageKey> {
        alt_key
            .get_or_insert_with(|| {
                let remote = target.remote_jid.as_deref().unwrap_or("");
                let group = is_group(remote);
                let jid = if group {
                    target.participant.as_deref()
                } else {
                    target.remote_jid.as_deref()
                };
                let plain = present(jid).map(secrets::plain_jid).unwrap_or_default();
                let alt = if plain.is_empty() {
                    None
                } else {
                    resolver.alternate(&plain)
                }?;
                let mut key = target.clone();
                if group {
                    key.participant = Some(alt);
                } else {
                    key.remote_jid = Some(alt);
                }
                Some(key)
            })
            .clone()
    };
    let lookups = resolver.lookups;
    if let Some(stored) = lookups.stored_parent(target)
        && stored.message_secret.is_some()
    {
        return Some((stored, Source::Stored));
    }
    if let Some(stored) = alt(resolver).and_then(|key| lookups.stored_parent(&key))
        && stored.message_secret.is_some()
    {
        return Some((stored, Source::StoredAlternate));
    }
    let primary = lookups.app_parent(target);
    if primary.as_ref().is_some_and(|p| p.message_secret.is_some()) {
        return primary.map(|p| (p, Source::App));
    }
    let secondary = alt(resolver).and_then(|key| lookups.app_parent(&key));
    if secondary
        .as_ref()
        .is_some_and(|p| p.message_secret.is_some())
    {
        return secondary.map(|p| (p, Source::AppAlternate));
    }
    primary
        .map(|p| (p, Source::App))
        .or(secondary.map(|p| (p, Source::AppAlternate)))
}

/// The parent's secret, checked as upstream does.
fn parent_secret<'p>(
    parent: Option<&'p (Parent, Source)>,
    kind: Kind,
    target: &proto::MessageKey,
) -> Result<&'p [u8], Failure> {
    let Some((parent, _)) = parent else {
        return Err(fail(Reason::ParentMissing, Some(kind), Some(target)));
    };
    let secret = parent.message_secret.as_deref().unwrap_or_default();
    if secret.is_empty() {
        return Err(fail(Reason::SecretMissing, Some(kind), Some(target)));
    }
    if secret.len() != 32 {
        return Err(fail(Reason::SecretBadLength, Some(kind), Some(target)));
    }
    Ok(secret)
}

fn decode(kind: Kind, plaintext: &[u8]) -> Result<Content, prost::DecodeError> {
    Ok(match kind {
        Kind::PollVote => Content::PollVote(proto::message::PollVoteMessage::decode(plaintext)?),
        Kind::EncReaction => Content::Reaction(proto::message::ReactionMessage::decode(plaintext)?),
        Kind::EventResponse => {
            Content::EventResponse(proto::message::EventResponseMessage::decode(plaintext)?)
        }
        _ => Content::Message(Box::new(proto::Message::decode(plaintext)?)),
    })
}

/// Upstream's `validateDecodedAddon`.
fn valid(kind: Kind, content: &Content, target: &proto::MessageKey) -> bool {
    match content {
        Content::PollVote(vote) => vote.selected_options.iter().all(|hash| hash.len() == 32),
        Content::Reaction(reaction) => reaction.sender_timestamp_ms.is_some(),
        Content::Message(message) if kind.is_edit() => {
            let edited = message
                .protocol_message
                .as_ref()
                .and_then(|p| p.key.as_ref())
                .and_then(|k| present(k.id.as_deref()));
            edited.is_none_or(|id| Some(id) == target.id.as_deref())
        }
        // Upstream master (199b5915, WAWebPollAddOptionDecryptedMsgDataConversion):
        // a non-empty option name of at most 2 500 UTF-16 units, the poll's
        // own key, and, when either side is a group, the same chat.
        Content::Message(message) if kind == Kind::PollAddOption => {
            let add = message.poll_add_option_message.as_deref();
            let name = add
                .and_then(|a| a.add_option.as_ref())
                .and_then(|o| present(o.option_name.as_deref()));
            let Some(name) = name else {
                return false;
            };
            if name.encode_utf16().count() > 2500 {
                return false;
            }
            let Some(poll_key) = add.and_then(|a| a.poll_creation_message_key.as_ref()) else {
                return false;
            };
            if present(poll_key.id.as_deref()).is_none_or(|id| Some(id) != target.id.as_deref()) {
                return false;
            }
            let target_chat = target.remote_jid.as_deref().unwrap_or_default();
            match present(poll_key.remote_jid.as_deref()) {
                Some(chat) if is_group(target_chat) || is_group(chat) => {
                    normalized_user(chat) == normalized_user(target_chat)
                }
                _ => true,
            }
        }
        _ => true,
    }
}

/// Decrypt an add-on that uses a message secret (upstream's
/// `decryptMessageAddon` without `bot`).
pub fn decrypt<L: Lookups + ?Sized>(
    input: &Input<'_>,
    me: Me<'_>,
    lookups: &L,
) -> Result<Decrypted, Failure> {
    let Some(envelope) = envelope(input.message) else {
        return Err(fail(Reason::NotAddon, None, None));
    };
    let kind = envelope.kind;
    let Some(target) = envelope.target_key.filter(|k| {
        present(k.id.as_deref()).is_some() && present(k.remote_jid.as_deref()).is_some()
    }) else {
        return Err(fail(Reason::InvalidEnvelope, Some(kind), None));
    };
    let invalid = || fail(Reason::InvalidEnvelope, Some(kind), Some(target));
    let iv = envelope
        .enc_iv
        .filter(|iv| iv.len() == 12)
        .ok_or_else(invalid)?;
    let payload = envelope
        .enc_payload
        .filter(|p| p.len() >= 16)
        .ok_or_else(invalid)?;
    let key = input.key;
    let mut resolver = Resolver::new(
        lookups,
        me,
        &[
            (key.participant.as_deref(), input.participant_alt),
            (key.remote_jid.as_deref(), input.remote_jid_alt),
            (Some(me.id), me.lid),
        ],
    );
    fn author<'k>(k: &'k proto::MessageKey, me: &'k str) -> Option<&'k str> {
        if k.from_me == Some(true) {
            present(Some(me))
        } else {
            present(k.participant.as_deref()).or(present(k.remote_jid.as_deref()))
        }
    }
    let (Some(addon_author), Some(original_author)) = (author(key, me.id), author(target, me.id))
    else {
        return Err(invalid());
    };
    let (addon_forms, original_forms) = resolver.forms_pair(addon_author, Some(original_author));
    let original_forms = original_forms.unwrap_or_default();
    // WAWebProcessEncryptedMessageEditMsgs rejects an editor who is not the parent's author.
    if kind.is_edit() && !is_same_user(&original_forms, &addon_forms) {
        return Err(fail(Reason::SenderMismatch, Some(kind), Some(target)));
    }
    let parent = lookup_parent(target, &mut resolver);
    let secret = parent_secret(parent.as_ref(), kind, target)?;
    let pairs = candidates(&original_forms, &addon_forms);
    let refs: Vec<_> = pairs
        .iter()
        .map(|(o, a)| secret_crypto::AddonPair {
            original_sender: o,
            addon_sender: a,
        })
        .collect();
    let use_case = kind.use_case().expect("an add-on kind");
    let stanza_id = target.id.as_deref().unwrap_or_default();
    let (plaintext, index) =
        secret_crypto::decrypt_addon(payload, iv, secret, stanza_id, &refs, use_case)
            .map_err(|_| fail(Reason::DecryptFailed, Some(kind), Some(target)))?;
    let mut content = decode(kind, &plaintext)
        .map_err(|_| fail(Reason::DecodeFailed, Some(kind), Some(target)))?;
    if !valid(kind, &content, target) {
        return Err(fail(Reason::InvalidPayload, Some(kind), Some(target)));
    }
    let parent_ts = parent
        .as_ref()
        .and_then(|(p, _)| p.timestamp_s)
        .filter(|t| *t != 0);
    if kind == Kind::MessageEdit
        && let (Some(parent_ts), Some(ts)) =
            (parent_ts, input.message_timestamp.filter(|t| *t != 0))
        && ts >= parent_ts + MESSAGE_EDIT_WINDOW_SECONDS
    {
        return Err(fail(Reason::OutsideEditWindow, Some(kind), Some(target)));
    }
    if let (Kind::EncComment, Content::Message(comment)) = (kind, &mut content) {
        // WAWebProcessCommentMsg: a comment without its own secret inherits the envelope's.
        let own = comment
            .message_context_info
            .as_ref()
            .and_then(|c| c.message_secret.as_ref());
        if own.is_none()
            && let Some(outer) = secrets::message_secret(input.message)
        {
            comment
                .message_context_info
                .get_or_insert_with(Default::default)
                .message_secret = Some(outer.to_vec());
        }
    }
    let (original, addon) = pairs
        .into_iter()
        .nth(index)
        .expect("the index of a candidate");
    Ok(Decrypted {
        kind,
        content,
        target_key: target.clone(),
        used_jids: UsedJids { original, addon },
        plaintext,
        index,
        source: parent
            .map(|(_, source)| source)
            .expect("a parent with a secret"),
    })
}

/// Decrypt a Meta AI `<enc type="msmsg">` reply (upstream's
/// `decryptBotMessageAddon`, with master's bot-author check, its normalised
/// target sender and its second chat form).
pub fn decrypt_bot<L: Lookups + ?Sized>(
    key: &proto::MessageKey,
    bot: &BotInput<'_>,
    me: Me<'_>,
    lookups: &L,
) -> Result<Decrypted, Failure> {
    let kind = Kind::BotMessage;
    let invalid =
        |target: Option<&proto::MessageKey>| fail(Reason::InvalidEnvelope, Some(kind), target);
    if !crate::jid::is_bot_jid(bot.author) {
        return Err(invalid(None));
    }
    let envelope =
        proto::MessageSecretMessage::decode(bot.ciphertext).map_err(|_| invalid(None))?;
    let chats: Vec<&str> = [bot.target_chat_lid, bot.target_chat_jid]
        .into_iter()
        .filter_map(present)
        .collect();
    let chat = chats
        .first()
        .copied()
        .or(present(key.remote_jid.as_deref()));
    let iv = envelope.enc_iv.as_deref().filter(|iv| iv.len() == 12);
    let payload = envelope.enc_payload.as_deref().filter(|p| p.len() >= 16);
    let (Some(chat), Some(iv), Some(payload), Some(target_id)) =
        (chat, iv, payload, present(Some(bot.target_id)))
    else {
        return Err(invalid(None));
    };
    let mut resolver = Resolver::new(lookups, me, &[(Some(me.id), me.lid)]);
    let target_sender = present(bot.target_sender_jid);
    // WAWebBotMessageSecret: the target defaults to us; group targets carry the sender as participant.
    let target = proto::MessageKey {
        remote_jid: Some(normalized_user(chat)),
        id: Some(target_id.to_owned()),
        from_me: Some(target_sender.is_none_or(|s| resolver.is_me(s))),
        participant: target_sender
            .filter(|_| is_group(chat))
            .map(normalized_user),
    };
    let mut parent = lookup_parent(&target, &mut resolver);
    if parent
        .as_ref()
        .is_none_or(|(p, _)| p.message_secret.is_none())
        && let Some(other) = chats.get(1)
    {
        // The prompt may be stored under the chat's other form, with no mapping between the two.
        let other_key = proto::MessageKey {
            remote_jid: Some(normalized_user(other)),
            ..target.clone()
        };
        if let Some(found) = lookup_parent(&other_key, &mut resolver) {
            parent = Some(found);
        }
    }
    let secret = parent_secret(parent.as_ref(), kind, &target)?;
    // Without <meta target_sender_jid>, fbid (@bot) bots key on our LID and the
    // rest on our PN; the other form is tried second.
    let forms = match target_sender {
        Some(sender) => resolver.forms(sender),
        None => resolver.me_forms(),
    };
    let prefer_lid = match target_sender {
        Some(sender) => is_lid(&secrets::plain_jid(sender)),
        None => bot.author.ends_with("@bot"),
    };
    let mut senders: Vec<Option<String>> = if prefer_lid {
        vec![forms.lid.clone(), forms.pn.clone()]
    } else {
        vec![forms.pn.clone(), forms.lid.clone()]
    };
    if let Some(sender) = target_sender {
        senders.push(Some(forms.stored.clone()));
        senders.push(Some(normalized_user(sender)));
    }
    let senders = distinct(senders);
    let edit_target = present(bot.edit_target_id);
    let edit_first = edit_target.is_some() && matches!(bot.edit_type, Some("inner" | "last"));
    let ids = if edit_first {
        [edit_target, present(key.id.as_deref())]
    } else {
        [present(key.id.as_deref()), edit_target]
    };
    let ids = distinct(ids.into_iter().map(|id| id.map(str::to_owned)).collect());
    let bot_jid = normalized_user(bot.author);
    if senders.is_empty() || ids.is_empty() || bot_jid.is_empty() {
        return Err(invalid(Some(&target)));
    }
    let mut list = Vec::new();
    for sender in &senders {
        for id in &ids {
            list.push(secret_crypto::BotCandidate {
                msg_id: id,
                target_sender: sender,
                bot_jid: &bot_jid,
            });
        }
    }
    let (plaintext, index) = secret_crypto::decrypt_bot_message(payload, iv, secret, &list)
        .map_err(|_| fail(Reason::DecryptFailed, Some(kind), Some(&target)))?;
    // msmsg plaintext carries no PKCS7 padding (WAWebHandleMsgProcess).
    let message = proto::Message::decode(plaintext.as_slice())
        .map_err(|_| fail(Reason::DecodeFailed, Some(kind), Some(&target)))?;
    let used = list[index];
    let used_jids = UsedJids {
        original: used.target_sender.to_owned(),
        addon: used.bot_jid.to_owned(),
    };
    Ok(Decrypted {
        kind,
        content: Content::Message(Box::new(message)),
        target_key: target,
        used_jids,
        plaintext,
        index,
        source: parent
            .map(|(_, source)| source)
            .expect("a parent with a secret"),
    })
}

/// The present, non-empty values, first occurrence kept.
fn distinct(values: Vec<Option<String>>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for value in values.into_iter().flatten() {
        if !value.is_empty() && !out.contains(&value) {
            out.push(value);
        }
    }
    out
}

/// What a decrypted add-on emits: upstream 7.3.1's `processMessageAddon`
/// switch, with master's 91aa7e8d (a vote's `senderTimestampMs` stays unset
/// when the envelope has none). See [`emission`].
#[derive(Debug, Clone, PartialEq)]
pub enum Emission {
    /// `messages.update`: a poll vote, an event response or an edit.
    Update(Box<super::own::Update>),
    /// `messages.reaction`: an encrypted reaction.
    Reaction(Box<super::own::ReactionUpdate>),
    /// A second `messages.upsert`: the decrypted comment with its
    /// `commentMetadata`, under the envelope's key. Its secret is to be
    /// remembered before it is emitted.
    Comment(Box<proto::WebMessageInfo>),
    /// A secret-encrypted edit without an edited message (upstream warns).
    EditWithoutMessage,
    /// A poll option addition, which 7.3.1 does not emit (upstream logs it
    /// at debug).
    Unmapped,
}

/// A message key as upstream's runtime key: the protobuf fields and the
/// receive properties.
fn runtime_key(
    key: &proto::MessageKey,
    metadata: Option<&super::KeyMetadata>,
) -> serde_json::Value {
    use crate::proto_json::JsonField;
    let mut value =
        crate::proto_json::with_upstream_json(|| crate::proto_json::plain(|| key.to_value()));
    if let Some(metadata) = metadata {
        metadata.apply(&mut value);
    }
    value
}
/// An int64 that upstream takes from a decoded protobufjs message as is: a
/// `Long`, which `JSON.stringify` writes as its two words.
fn long_words(value: i64) -> serde_json::Value {
    serde_json::json!({"low": value as i32, "high": (value >> 32) as i32, "unsigned": false})
}

/// The event of a decrypted add-on (upstream's `processMessageAddon`), given
/// the received message it came in, as `incoming::clean_with_addons` left it,
/// and its key's receive properties.
///
/// A vote's and an event response's entry are also given as upstream JSON in
/// the update's `runtime_fields`, since upstream's entries hold the voter's
/// runtime key and protobufjs values that `WebMessageInfo` cannot carry. A
/// vote is also in `info.poll_updates`.
pub fn emission(
    message: &proto::WebMessageInfo,
    key_metadata: Option<&super::KeyMetadata>,
    decrypted: Decrypted,
) -> Emission {
    use super::own;
    use crate::proto_json::{self, JsonField};
    let key = message.key.clone().unwrap_or_default();
    let Decrypted {
        kind,
        content,
        target_key,
        ..
    } = decrypted;
    let update = |info: proto::WebMessageInfo, runtime_fields| {
        Emission::Update(Box::new(own::Update {
            key: target_key.clone(),
            key_metadata: None,
            info,
            runtime_fields,
        }))
    };
    match (kind, content) {
        (Kind::PollVote, Content::PollVote(vote)) => {
            let sender_timestamp_ms = crate::relay::normalize(message.message.as_ref())
                .and_then(|m| m.poll_update_message.as_ref())
                // Upstream master #3275: unset only when the vote has no time;
                // an explicit 0 is a truthy protobufjs Long and is kept.
                .and_then(|p| p.sender_timestamp_ms);
            let mut entry = serde_json::json!({
                "pollUpdateMessageKey": runtime_key(&key, key_metadata),
                "vote": proto_json::with_upstream_json(|| vote.to_value()),
            });
            if let Some(ms) = sender_timestamp_ms {
                entry["senderTimestampMs"] = serde_json::json!(ms);
            }
            let info = proto::WebMessageInfo {
                poll_updates: vec![proto::PollUpdate {
                    poll_update_message_key: Some(key),
                    vote: Some(vote),
                    sender_timestamp_ms,
                    ..Default::default()
                }],
                ..Default::default()
            };
            let mut runtime = serde_json::Map::new();
            runtime.insert("pollUpdates".into(), serde_json::json!([entry]));
            update(info, runtime)
        }
        (Kind::EventResponse, Content::EventResponse(response)) => {
            // "The same shape this event has always carried": the response's
            // own time as the decoded Long, or null.
            let entry = serde_json::json!({
                "eventResponseMessageKey": runtime_key(&key, key_metadata),
                "senderTimestampMs": response.timestamp_ms.map_or(serde_json::Value::Null, long_words),
                "response": proto_json::with_upstream_json(|| response.to_value()),
            });
            let mut runtime = serde_json::Map::new();
            runtime.insert("eventResponses".into(), serde_json::json!([entry]));
            update(proto::WebMessageInfo::default(), runtime)
        }
        (Kind::EncReaction, Content::Reaction(reaction)) => {
            Emission::Reaction(Box::new(own::ReactionUpdate {
                key: Some(target_key),
                reaction: proto::Reaction {
                    key: Some(key),
                    text: reaction.text,
                    grouping_key: reaction.grouping_key,
                    sender_timestamp_ms: reaction.sender_timestamp_ms,
                    unread: None,
                },
                key_metadata: key_metadata.cloned(),
            }))
        }
        (Kind::EventEdit | Kind::MessageEdit | Kind::PollEdit, Content::Message(edit)) => {
            let Some(protocol) = edit.protocol_message.filter(|p| p.edited_message.is_some())
            else {
                return Emission::EditWithoutMessage;
            };
            let mut target = key;
            target.id = target_key.id;
            // An explicit zero is a truthy protobufjs Long; an absent time
            // falls back to the envelope's.
            let message_timestamp = protocol
                .timestamp_ms
                .map(|ms| ms.div_euclid(1000) as u64)
                .or(message.message_timestamp);
            Emission::Update(Box::new(own::Update {
                key: target,
                // Upstream #3615: the edited message may come from another
                // device, so the update's key has no `device`.
                key_metadata: key_metadata.map(super::KeyMetadata::without_device),
                info: proto::WebMessageInfo {
                    message: Some(proto::Message {
                        edited_message: Some(Box::new(proto::message::FutureProofMessage {
                            message: protocol.edited_message,
                        })),
                        ..Default::default()
                    }),
                    message_timestamp,
                    ..Default::default()
                },
                // Upstream master 3398j (process-message.ts:570): the edit's
                // own time in milliseconds, whenever it carries one.
                runtime_fields: protocol
                    .timestamp_ms
                    .map(|ms| serde_json::Map::from_iter([("editTimestampMs".into(), ms.into())]))
                    .unwrap_or_default(),
            }))
        }
        (Kind::EncComment, Content::Message(comment)) => {
            let mut info = message.clone();
            info.message = Some(*comment);
            info.comment_metadata = Some(proto::CommentMetadata {
                comment_parent_key: Some(target_key),
                reply_count: None,
            });
            Emission::Comment(Box::new(info))
        }
        _ => Emission::Unmapped,
    }
}

#[cfg(test)]
mod key_device_tests {
    use super::*;

    fn decrypted(kind: Kind, content: Content) -> Decrypted {
        Decrypted {
            kind,
            content,
            target_key: proto::MessageKey {
                remote_jid: Some("200@s.whatsapp.net".into()),
                from_me: Some(true),
                id: Some("PARENT".into()),
                participant: None,
            },
            used_jids: UsedJids {
                original: String::new(),
                addon: String::new(),
            },
            plaintext: Default::default(),
            index: 0,
            source: Source::Stored,
        }
    }
    fn received() -> proto::WebMessageInfo {
        proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                remote_jid: Some("200@s.whatsapp.net".into()),
                from_me: Some(false),
                id: Some("ADDON".into()),
                participant: None,
            }),
            message_timestamp: Some(1_700_000_000),
            ..Default::default()
        }
    }

    /// Upstream #3615: a decrypted edit's update key leaves out the device;
    /// a vote's own key keeps it.
    #[test]
    fn an_edit_leaves_out_the_device_and_a_vote_keeps_it() {
        let metadata = super::super::KeyMetadata {
            addressing_mode: "pn".into(),
            device: Some(7),
            ..Default::default()
        };
        let edit = proto::Message {
            protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                edited_message: Some(Box::new(proto::Message {
                    conversation: Some("edited".into()),
                    ..Default::default()
                })),
                ..Default::default()
            })),
            ..Default::default()
        };
        let Emission::Update(update) = emission(
            &received(),
            Some(&metadata),
            decrypted(Kind::MessageEdit, Content::Message(Box::new(edit))),
        ) else {
            panic!("edit")
        };
        let key_metadata = update.key_metadata.expect("metadata");
        assert_eq!(key_metadata.device, None);
        assert_eq!(key_metadata.addressing_mode, "pn");

        let Emission::Update(update) = emission(
            &received(),
            Some(&metadata),
            decrypted(Kind::PollVote, Content::PollVote(Default::default())),
        ) else {
            panic!("vote")
        };
        assert_eq!(
            update.runtime_fields["pollUpdates"][0]["pollUpdateMessageKey"]["device"],
            7
        );
    }
}
