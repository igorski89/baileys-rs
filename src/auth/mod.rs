//! Authentication credentials and persistent typed Signal key storage.
mod encryption;
mod store;
use crate::{
    crypto::{self, KeyPair, SignedKeyPair},
    proto,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
pub use store::*;
use zeroize::Zeroize;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Crypto(#[from] crypto::Error),
    #[error("socket is not authenticated (creds.me.id is missing)")]
    Unauthenticated,
    #[error("auth database operation failed: {0}")]
    Database(#[from] rusqlite::Error),
    #[error("invalid auth serialization: {0}")]
    Json(#[from] serde_json::Error),
    #[error("auth file operation failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("auth store lock is poisoned")]
    Poisoned,
    #[error("key value does not match its category")]
    CategoryMismatch,
    #[error("invalid credential state: {0}")]
    InvalidCredentials(&'static str),
    #[error("invalid prekey range")]
    PreKeyRange,
    #[error("unsupported auth database schema version")]
    SchemaVersion,
    #[error("auth import filename is ambiguous or unsafe")]
    FileName,
    /// An encrypted store opened without its key; nothing was changed.
    #[error("the auth store is encrypted: open it with its key")]
    Encrypted,
    /// An encrypted store opened with another key; nothing was changed.
    #[error("the key does not open this encrypted auth store")]
    WrongKey,
    /// An encrypted record can't be used: altered, moved to another row, or not
    /// encrypted at all.
    #[error("encrypted auth store: {0}")]
    Sealed(&'static str),
}
impl Error {
    pub fn status_code(&self) -> Option<u16> {
        if matches!(self, Self::Unauthenticated) {
            Some(401)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Contact {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phone_number: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<String>,
    /// `Some(None)` (JSON `null`) in `contacts.update`: the contact removed its
    /// username (upstream 7.2.4 sends an explicit `undefined`, which JSON drops).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nullable_string"
    )]
    pub username: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_name: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nullable_string"
    )]
    pub img_url: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}
fn nullable_string<'de, D: serde::Deserializer<'de>>(
    de: D,
) -> Result<Option<Option<String>>, D::Error> {
    Option::<String>::deserialize(de).map(Some)
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProtocolAddress {
    pub name: String,
    pub device_id: u32,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalIdentity {
    pub identifier: ProtocolAddress,
    #[serde(with = "crate::serialization::bytes")]
    pub identifier_key: Vec<u8>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DisappearingMode {
    pub ephemeral_expiration: Option<u32>,
    #[serde(default, with = "crate::serialization::optional_i64")]
    pub ephemeral_setting_timestamp: Option<i64>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountSettings {
    pub unarchive_chats: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_disappearing_mode: Option<DisappearingMode>,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MinimalMessage {
    pub key: Option<proto::MessageKey>,
    #[serde(default, with = "crate::serialization::optional_u64")]
    pub message_timestamp: Option<u64>,
}
/// Upstream master #3604's `PendingHistoryMessage`: the notification of a
/// history chunk that isn't finished, with what is needed to process the
/// chunk again after the next login.
/// The server settings Baileys uses, as WhatsApp last sent them (upstream
/// master #3646's `serverProps`). WhatsApp sends them again only when they
/// change, so a reconnect that sends their hash takes them from here.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedServerProps {
    /// The hash they came with.
    pub hash: String,
    /// The value of each setting by its number, or `None` (JSON `null`) if
    /// the server didn't send it.
    pub values: BTreeMap<String, Option<String>>,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingHistoryMessage {
    pub key: Option<proto::MessageKey>,
    #[serde(default, with = "crate::serialization::optional_u64")]
    pub message_timestamp: Option<u64>,
    /// The encoded `HistorySyncNotification`.
    #[serde(with = "crate::serialization::bytes")]
    pub notification: Vec<u8>,
    /// How many times the chunk was started.
    pub starts: u32,
}
impl PendingHistoryMessage {
    pub fn id(&self) -> Option<&str> {
        self.key.as_ref().and_then(|k| k.id.as_deref())
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Credentials {
    pub noise_key: KeyPair,
    pub pairing_ephemeral_key_pair: KeyPair,
    pub signed_identity_key: KeyPair,
    pub signed_pre_key: SignedKeyPair,
    pub registration_id: u16,
    pub adv_secret_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub me: Option<Contact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<proto::AdvSignedDeviceIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal_identities: Option<Vec<SignalIdentity>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub my_app_state_key_id: Option<String>,
    pub first_unuploaded_pre_key_id: u32,
    pub next_pre_key_id: u32,
    /// Upstream master #3450's `pendingPreKeyUpload`: set while an upload of
    /// one-time keys isn't confirmed. Upstream writes `false` once confirmed;
    /// that and a missing field both read as `None`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::prekeys::pending_serde"
    )]
    pub pending_pre_key_upload: Option<crate::prekeys::PendingPreKeyUpload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_account_sync_timestamp: Option<u64>,
    /// Upstream master #3397: when this device's keys on the server were last
    /// replaced because they didn't match, in Unix seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_pre_key_repair_timestamp: Option<u64>,
    /// Upstream master's `lastPreKeyMatch`, kept as it is read. Ours never
    /// writes one (every check reads all listed keys); an allocation removes
    /// it, as upstream's upload does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_pre_key_match: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
    pub processed_history_messages: Vec<MinimalMessage>,
    /// Upstream master #3604: the history chunks that aren't finished; the
    /// next login goes on with them. Absent until a chunk is kept, `[]` once
    /// the list was emptied by a logout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_history_messages: Option<Vec<PendingHistoryMessage>>,
    pub account_sync_counter: u32,
    pub account_settings: AccountSettings,
    pub registered: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pairing_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_prop_hash: Option<String>,
    /// Upstream master #3646: the server settings that came with a hash;
    /// used only while `hash` equals `last_prop_hash` and every setting is
    /// in it ([`crate::socket::startup::saved_server_props`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_props: Option<SavedServerProps>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::serialization::optional_bytes"
    )]
    pub routing_info: Option<Vec<u8>>,
    /// Upstream master #2438's `nctSalt`: the account's salt for `<cstoken>`,
    /// learned from the `nct_salt_sync` app-state action and from history
    /// sync. Key material: never printed (`Debug` leaves it out).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::serialization::optional_bytes"
    )]
    pub nct_salt: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub additional_data: Option<serde_json::Value>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}
impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("registered", &self.registered)
            .field("next_pre_key_id", &self.next_pre_key_id)
            .finish_non_exhaustive()
    }
}
impl Drop for Credentials {
    fn drop(&mut self) {
        self.adv_secret_key.zeroize();
        if let Some(code) = &mut self.pairing_code {
            code.zeroize();
        }
        if let Some(salt) = &mut self.nct_salt {
            salt.zeroize();
        }
    }
}
/// Upstream master #2438's `nctSalt` as it arrives from app state or history
/// sync. Key material: `Debug` prints no bytes.
#[derive(Clone, PartialEq, Eq)]
pub struct NctSalt(pub Vec<u8>);
impl std::fmt::Debug for NctSalt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NctSalt(..)")
    }
}
impl Drop for NctSalt {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}
/// 32 random bytes, as the pairing QR and code carry them.
pub(crate) fn new_adv_secret_key() -> Result<String, Error> {
    let mut secret = zeroize::Zeroizing::new([0; 32]);
    getrandom::fill(secret.as_mut()).map_err(|_| crypto::Error::Random)?;
    Ok(STANDARD.encode(secret.as_slice()))
}
/// WA Web picks a registration id uniformly from 1..=16380 and never uses 0.
const REGISTRATION_ID_MAX: u16 = 16380;

/// Maps two random bytes to a registration id, or `None` when they fall outside
/// 1..=16380 and must be redrawn, which keeps the choice uniform.
fn registration_id_from(bytes: [u8; 2]) -> Option<u16> {
    let id = u16::from_be_bytes(bytes) & 0x3fff;
    (1..=REGISTRATION_ID_MAX).contains(&id).then_some(id)
}

fn new_registration_id() -> Result<u16, Error> {
    loop {
        let mut bytes = [0; 2];
        getrandom::fill(&mut bytes).map_err(|_| crypto::Error::Random)?;
        if let Some(id) = registration_id_from(bytes) {
            return Ok(id);
        }
    }
}

impl Credentials {
    pub fn generate() -> Result<Self, Error> {
        let signed_identity_key = KeyPair::generate()?;
        Ok(Self {
            noise_key: KeyPair::generate()?,
            pairing_ephemeral_key_pair: KeyPair::generate()?,
            signed_pre_key: crypto::signed_key_pair(&signed_identity_key, 1)?,
            signed_identity_key,
            registration_id: new_registration_id()?,
            adv_secret_key: new_adv_secret_key()?,
            me: None,
            account: None,
            signal_identities: None,
            my_app_state_key_id: None,
            first_unuploaded_pre_key_id: 1,
            next_pre_key_id: 1,
            pending_pre_key_upload: None,
            last_account_sync_timestamp: None,
            last_pre_key_repair_timestamp: None,
            last_pre_key_match: None,
            platform: None,
            processed_history_messages: Vec::new(),
            pending_history_messages: None,
            account_sync_counter: 0,
            account_settings: AccountSettings::default(),
            registered: false,
            pairing_code: None,
            last_prop_hash: None,
            server_props: None,
            routing_info: None,
            nct_salt: None,
            additional_data: None,
            extra: BTreeMap::new(),
        })
    }
    pub fn me_id(&self) -> Result<&str, Error> {
        self.me
            .as_ref()
            .map(|me| me.id.as_str())
            .filter(|id| !id.is_empty())
            .ok_or(Error::Unauthenticated)
    }
    pub fn validate(&self) -> Result<(), Error> {
        if self.registration_id > 16383 {
            return Err(Error::InvalidCredentials("registration ID"));
        }
        if STANDARD
            .decode(&self.adv_secret_key)
            .map_or(true, |v| v.len() != 32)
        {
            return Err(Error::InvalidCredentials("ADV secret"));
        }
        for pair in [
            &self.noise_key,
            &self.pairing_ephemeral_key_pair,
            &self.signed_identity_key,
            &self.signed_pre_key.key_pair,
        ] {
            if KeyPair::from_private(pair.private).public != pair.public {
                return Err(Error::InvalidCredentials("key pair mismatch"));
            }
        }
        if !crypto::verify_signature(
            &self.signed_identity_key.public,
            &crypto::signal_public_key(&self.signed_pre_key.key_pair.public)?,
            &self.signed_pre_key.signature,
        ) {
            return Err(Error::InvalidCredentials("signed prekey signature"));
        }
        if self.first_unuploaded_pre_key_id > self.next_pre_key_id {
            return Err(Error::InvalidCredentials("prekey counters"));
        }
        Ok(())
    }
    pub fn generate_or_get_prekeys(&self, count: u32) -> Result<PreKeyBatch, Error> {
        let available = self
            .next_pre_key_id
            .checked_sub(self.first_unuploaded_pre_key_id)
            .ok_or(Error::PreKeyRange)?;
        let last = self
            .first_unuploaded_pre_key_id
            .checked_add(count)
            .and_then(|n| n.checked_sub(1))
            .ok_or(Error::PreKeyRange)?;
        if count == 0 || last > 0xffffff {
            return Err(Error::PreKeyRange);
        }
        let mut new_pre_keys = BTreeMap::new();
        if count > available {
            for id in self.next_pre_key_id..=last {
                new_pre_keys.insert(id, KeyPair::generate()?);
            }
        }
        Ok(PreKeyBatch {
            new_pre_keys,
            last_pre_key_id: last,
            first_pre_key_id: self.first_unuploaded_pre_key_id,
            count,
        })
    }
}
#[derive(Debug)]
pub struct PreKeyBatch {
    pub new_pre_keys: BTreeMap<u32, KeyPair>,
    pub last_pre_key_id: u32,
    pub first_pre_key_id: u32,
    pub count: u32,
}

#[cfg(test)]
mod registration_id_tests {
    use super::registration_id_from;

    #[test]
    fn registration_ids_stay_in_wa_webs_range() {
        assert_eq!(registration_id_from([0, 0]), None);
        assert_eq!(registration_id_from([0x40, 0]), None);
        assert_eq!(registration_id_from([0, 1]), Some(1));
        assert_eq!(registration_id_from([0x3f, 0xfc]), Some(16380));
        assert_eq!(registration_id_from([0xff, 0xfc]), Some(16380));
        for low in 0xfd..=0xff {
            assert_eq!(registration_id_from([0x3f, low]), None);
        }
        assert_eq!(registration_id_from([0x01, 0x02]), Some(258));
    }
}
