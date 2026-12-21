//! WhatsApp usernames (upstream 7.2.4, `Utils/username.ts`, #3183, #3185).

use indexmap::IndexMap;

use crate::jid::Jid;

// Rules from WAWebUsernameValidationUtils.validateUsernameLocally. The length
// bounds are the defaults of the username_min_length and username_max_length
// AB props.
const MIN_LENGTH: usize = 3;
const MAX_LENGTH: usize = 35;
const DOMAIN_SUFFIXES: [&str; 12] = [
    ".com", ".org", ".net", ".int", ".edu", ".gov", ".mil", ".arpa", ".html", ".htm", ".txt",
    ".xml",
];
const RESERVED_WORDS: [&str; 4] = ["whatsapp", "instagram", "facebook", "oculus"];

/// The first rule a username breaks, as WhatsApp Web checks before sending it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ValidationError {
    InvalidCharacter,
    InvalidLength,
    InvalidNoLetters,
    InvalidPeriods,
    InvalidDomainSuffix,
    InvalidWwwPrefix,
    InvalidWord,
}
impl ValidationError {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidCharacter => "INVALID_CHARACTER",
            Self::InvalidLength => "INVALID_LENGTH",
            Self::InvalidNoLetters => "INVALID_NO_LETTERS",
            Self::InvalidPeriods => "INVALID_PERIODS",
            Self::InvalidDomainSuffix => "INVALID_DOMAIN_SUFFIX",
            Self::InvalidWwwPrefix => "INVALID_WWW_PREFIX",
            Self::InvalidWord => "INVALID_WORD",
        }
    }
}

/// Username requests refused before or after they reach WhatsApp; all are
/// upstream's Boom 400. WhatsApp's own refusals (`40601` taken, `40602` set
/// too often, `40603` change blocked, `42901`/`42902` key rate limits) come
/// back as [`crate::newsletters::Error::Server`] with that code.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Invalid username: {}", .0.as_str())]
    Invalid(ValidationError),
    #[error("Invalid username key, expected 4 digits or 6 uppercase letters and digits")]
    InvalidKey,
    #[error("Failed to set username")]
    SetFailed(serde_json::Value),
    #[error("Failed to set username key")]
    KeySetFailed(serde_json::Value),
}

/// WhatsApp's codes for a refused username or username key request
/// (upstream's `UsernameErrorCode`).
pub mod error_code {
    pub const NOT_AVAILABLE: u16 = 40601;
    pub const SET_OVER_LIMIT: u16 = 40602;
    pub const CHANGE_BLOCKED: u16 = 40603;
    pub const KEY_REQUESTOR_RATE_LIMITED: u16 = 42901;
    pub const KEY_REQUESTEE_RATE_LIMITED: u16 = 42902;
}

/// `state` of your own username: `RESERVED` ones are held for the account but
/// not yet active.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum State {
    Active,
    Reserved,
}

/// Your own username (upstream's `UsernameInfo`).
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct Info {
    pub username: Option<String>,
    pub state: Option<State>,
    /// The username key (PIN) people need to start a chat with you by username.
    pub key: Option<String>,
}

/// Whether a username can be taken (upstream's `UsernameAvailability`).
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct Availability {
    pub available: bool,
    pub suggestions: Vec<String>,
}

/// The account behind a username (upstream's `ResolvedUsername`, `null` being
/// `None` around it).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(untagged)]
pub enum Resolved {
    Found {
        lid: String,
        username: String,
    },
    /// The account has a username key and none or a wrong one was given.
    KeyRequired {
        #[serde(rename = "keyRequired")]
        key_required: bool,
    },
}

/// MEX query ids (WhatsApp Web's persisted queries).
pub mod query_id {
    pub const GET: &str = "25347099718279209";
    pub const SET: &str = "25757341163897635";
    pub const CHECK: &str = "26122779627399568";
    pub const KEY_SET: &str = "9749436995157074";
}

/// A random version 4 UUID, as `crypto.randomUUID()`.
pub fn session_id() -> String {
    let mut b = [0u8; 16];
    getrandom::fill(&mut b).expect("system random source");
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h: String = b.iter().map(|x| format!("{x:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    )
}

/// The USync IQ that finds the account behind a username (upstream's
/// `resolveUsername`, WAWebQueryExistsJob).
pub fn resolve_query(username: &str, key: Option<&str>, sid: &str) -> crate::binary::BinaryNode {
    use crate::binary::{BinaryNode, NodeContent};
    let mut contact = BinaryNode::new("contact").attr("username", username);
    if let Some(key) = key.filter(|k| !k.is_empty()) {
        contact = contact.attr("pin", key);
    }
    let children = |c: Vec<BinaryNode>| NodeContent::Children(c);
    BinaryNode::new("iq")
        .attr("to", "s.whatsapp.net")
        .attr("type", "get")
        .attr("xmlns", "usync")
        .with_content(children(vec![
            BinaryNode::new("usync")
                .attr("context", "interactive")
                .attr("mode", "query")
                .attr("sid", sid)
                .attr("last", "true")
                .attr("index", "0")
                .with_content(children(vec![
                    BinaryNode::new("query").with_content(children(vec![
                        BinaryNode::new("contact").attr("addressing_mode", "lid"),
                    ])),
                    BinaryNode::new("list").with_content(children(vec![
                        BinaryNode::new("user").with_content(children(vec![contact])),
                    ])),
                ])),
        ]))
}

/// The answer to [`resolve_query`]: `None` when no account has the username.
pub fn parse_resolved(
    result: &crate::binary::BinaryNode,
    username: &str,
) -> Result<Option<Resolved>, crate::binary::Error> {
    let list: Vec<_> = result
        .child("usync")
        .and_then(|u| u.child("list"))
        .map(|l| l.children("user").collect())
        .unwrap_or_default();
    let Some(contact) = list.first().and_then(|u| u.child("contact")) else {
        return Ok(None);
    };
    if list.len() != 1 {
        return Ok(None);
    }
    contact.assert_error_free()?;
    if contact.attrs.get("type").is_some_and(|t| t == "out") {
        return Ok(None);
    }
    // The server leaves out the jid when the username key is missing or wrong.
    let Some(jid) = list[0].attrs.get("jid").filter(|j| !j.is_empty()) else {
        return Ok(Some(Resolved::KeyRequired { key_required: true }));
    };
    let username = contact
        .attrs
        .get("username")
        .filter(|u| !u.is_empty())
        .map_or(username, |u| normalize(u));
    Ok(Some(Resolved::Found {
        lid: crate::jid::normalized_user(jid),
        username: username.to_owned(),
    }))
}

/// Upstream's `validateUsername`: `None` when the username may be sent.
pub fn validate(username: &str) -> Option<ValidationError> {
    let lower = username.to_lowercase();
    if !username
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
    {
        return Some(ValidationError::InvalidCharacter);
    }
    // Only ASCII is left, so bytes are UTF-16 code units as in JavaScript.
    if username.len() < MIN_LENGTH || username.len() > MAX_LENGTH {
        return Some(ValidationError::InvalidLength);
    }
    if !username.chars().any(|c| c.is_ascii_alphabetic()) {
        return Some(ValidationError::InvalidNoLetters);
    }
    if username.starts_with('.') || username.ends_with('.') || username.contains("..") {
        return Some(ValidationError::InvalidPeriods);
    }
    if lower.starts_with("www.") {
        return Some(ValidationError::InvalidWwwPrefix);
    }
    if DOMAIN_SUFFIXES.iter().any(|s| lower.ends_with(s)) {
        return Some(ValidationError::InvalidDomainSuffix);
    }
    if RESERVED_WORDS.iter().any(|w| lower.contains(w)) {
        return Some(ValidationError::InvalidWord);
    }
    None
}

/// Whether a string has the shape of a username key, the optional PIN others
/// need to find an account by username: 4 digits or 6 uppercase letters and
/// digits (default of the username_key_regex AB prop).
pub fn is_username_key(key: &str) -> bool {
    (key.len() == 4 && key.bytes().all(|b| b.is_ascii_digit()))
        || (key.len() == 6
            && key
                .bytes()
                .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase()))
}

/// Usernames are shown as `@name` but sent and received without the `@`.
pub fn normalize(username: &str) -> &str {
    username.strip_prefix('@').unwrap_or(username)
}

/// A username learned for a user. Upstream's `UsernameUpdate`: `username`
/// `None` (or an empty one) means nothing to learn, `Some(None)` that the user
/// removed it; an `id` that is missing or empty means nothing to learn.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Update {
    pub id: Option<String>,
    pub username: Option<Option<String>>,
}
impl Update {
    pub fn new(id: Option<&str>, username: Option<&str>) -> Self {
        Self {
            id: id.map(str::to_owned),
            username: username.map(|u| Some(u.to_owned())),
        }
    }
    pub fn removed(id: Option<&str>) -> Self {
        Self {
            id: id.map(str::to_owned),
            username: Some(None),
        }
    }
}

fn prefer_lid<'a>(jid: Option<&'a str>, alt: Option<&'a str>) -> Option<&'a str> {
    if alt.and_then(Jid::parse).is_some_and(|j| j.is_lid_user()) {
        alt
    } else {
        jid
    }
}

/// Usernames a message key carries, keyed by the LID when the key has one
/// (upstream's `getMessageKeyUsernames`).
pub fn message_key_usernames(
    key: &crate::proto::MessageKey,
    metadata: &crate::messages::KeyMetadata,
) -> [Update; 2] {
    [
        Update::new(
            prefer_lid(
                key.remote_jid.as_deref(),
                metadata.remote_jid_alt.as_deref(),
            ),
            metadata.remote_jid_username.as_deref(),
        ),
        Update::new(
            prefer_lid(
                key.participant.as_deref(),
                metadata.participant_alt.as_deref(),
            ),
            metadata.participant_username.as_deref(),
        ),
    ]
}

/// Usernames in group metadata: creator, subject and description owners, and
/// participants (upstream's `getGroupMetadataUsernames`).
pub fn group_metadata_usernames(metadata: &crate::groups::Metadata) -> Vec<Update> {
    let mut updates = vec![
        Update::new(
            metadata.owner.as_deref(),
            metadata.owner_username.as_deref(),
        ),
        Update::new(
            metadata.subject_owner.as_deref(),
            metadata.subject_owner_username.as_deref(),
        ),
        Update::new(
            metadata.desc_owner.as_deref(),
            metadata.desc_owner_username.as_deref(),
        ),
    ];
    updates.extend(metadata.participants.iter().map(|p| {
        Update::new(
            prefer_lid(p.id.as_deref(), p.lid.as_deref()),
            p.username.as_deref(),
        )
    }));
    updates
}

/// The last username emitted per user, so one repeated on every message is
/// emitted once: upstream's per-socket `LRUCache` of 5000 (a read counts as
/// a use). `""` stands for a removed username.
#[derive(Debug)]
pub struct Known {
    entries: IndexMap<String, String>,
    max: usize,
}
impl Default for Known {
    fn default() -> Self {
        Self::with_capacity(5_000)
    }
}
impl Known {
    pub fn with_capacity(max: usize) -> Self {
        Self {
            entries: IndexMap::new(),
            max,
        }
    }
    pub fn get(&mut self, id: &str) -> Option<&str> {
        let (key, value) = self.entries.shift_remove_entry(id)?;
        self.entries.insert(key, value);
        self.entries.get(id).map(String::as_str)
    }
    pub fn set(&mut self, id: &str, username: &str) {
        self.entries.shift_remove(id);
        self.entries.insert(id.to_owned(), username.to_owned());
        while self.entries.len() > self.max {
            self.entries.shift_remove_index(0);
        }
    }
    /// Upstream's `learnUsernames` without the emit: the contacts to put in
    /// one `contacts.update`, in order, each with `username` set or removed
    /// (`Some(None)`).
    pub fn learn(
        &mut self,
        updates: impl IntoIterator<Item = Update>,
        ignore: impl Fn(&str) -> bool,
    ) -> Vec<crate::auth::Contact> {
        let mut contacts = vec![];
        for update in updates {
            let Some(id) = update.id.filter(|id| !id.is_empty()) else {
                continue;
            };
            let username = match update.username {
                None => continue,
                Some(Some(u)) if u.is_empty() => continue,
                Some(username) => username.map(|u| normalize(&u).to_owned()),
            };
            let id = crate::jid::normalized_user(&id);
            let stored = username.clone().unwrap_or_default();
            if id.is_empty() || ignore(&id) || self.get(&id) == Some(stored.as_str()) {
                continue;
            }
            self.set(&id, &stored);
            contacts.push(crate::auth::Contact {
                id,
                username: Some(username),
                ..Default::default()
            });
        }
        contacts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_usernames_evict_the_least_recently_used() {
        let mut known = Known::with_capacity(2);
        known.set("a", "1");
        known.set("b", "2");
        assert_eq!(known.get("a"), Some("1"));
        known.set("c", "3");
        assert_eq!(known.get("b"), None);
        assert_eq!(known.get("a"), Some("1"));
        assert_eq!(known.get("c"), Some("3"));
    }
}
