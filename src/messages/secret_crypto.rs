//! Message-secret ("add-on") crypto, ported from upstream 7.3.1's
//! `Utils/message-secret-crypto.ts` (`nodeMessageSecretCrypto`): HKDF-SHA256
//! key derivation and AES-256-GCM for every `WAUseCaseSecret` add-on and for
//! Meta AI bot replies. Checked against upstream's known-answer vectors in
//! `tests/fixtures/message_secret_kat.json`.
use crate::crypto;
use zeroize::Zeroizing;

const GCM_IV_LENGTH: usize = 12;
const GCM_TAG_LENGTH: usize = 16;
const MESSAGE_SECRET_LENGTH: usize = 32;
const BOT_MESSAGE_INFO: &str = "Bot Message";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid messageSecret size: expected 32, got {0}")]
    SecretLength(usize),
    #[error("invalid IV size: expected 12, got {0}")]
    IvLength(usize),
    #[error("encrypted payload too short: need at least 16 bytes, got {0}")]
    PayloadTooShort(usize),
    #[error("no JID candidates supplied")]
    NoCandidates,
    #[error("GCM tag verification failed")]
    Authentication,
    #[error(transparent)]
    Crypto(#[from] crypto::Error),
}

/// The literal WA Web feeds into the HKDF info for each add-on kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UseCase {
    PollVote,
    EncReaction,
    EncComment,
    EventResponse,
    EventEdit,
    PollEdit,
    PollAddOption,
    MessageEdit,
}
impl UseCase {
    pub const ALL: [Self; 8] = [
        Self::PollVote,
        Self::EncReaction,
        Self::EncComment,
        Self::EventResponse,
        Self::EventEdit,
        Self::PollEdit,
        Self::PollAddOption,
        Self::MessageEdit,
    ];
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PollVote => "Poll Vote",
            Self::EncReaction => "Enc Reaction",
            Self::EncComment => "Enc Comment",
            Self::EventResponse => "Event Response",
            Self::EventEdit => "Event Edit",
            Self::PollEdit => "Poll Edit",
            Self::PollAddOption => "Poll Add Option",
            Self::MessageEdit => "Message Edit",
        }
    }
    /// The use case with this HKDF literal, if any.
    pub fn from_label(label: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|u| u.as_str() == label)
    }
    /// Only these two bind `stanzaId \0 addonSender` as AAD (WAWebAddonEncryption).
    const fn binds_aad(self) -> bool {
        matches!(self, Self::PollVote | Self::EventResponse)
    }
}
impl std::fmt::Display for UseCase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The parent's author and the add-on's author, as bare user JIDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AddonPair<'a> {
    pub original_sender: &'a str,
    pub addon_sender: &'a str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BotCandidate<'a> {
    pub msg_id: &'a str,
    pub target_sender: &'a str,
    pub bot_jid: &'a str,
}

fn check_secret(secret: &[u8]) -> Result<(), Error> {
    if secret.len() != MESSAGE_SECRET_LENGTH {
        return Err(Error::SecretLength(secret.len()));
    }
    Ok(())
}
fn check_iv(iv: &[u8]) -> Result<(), Error> {
    if iv.len() != GCM_IV_LENGTH {
        return Err(Error::IvLength(iv.len()));
    }
    Ok(())
}
fn check_envelope(iv: &[u8], payload: &[u8]) -> Result<(), Error> {
    check_iv(iv)?;
    if payload.len() < GCM_TAG_LENGTH {
        return Err(Error::PayloadTooShort(payload.len()));
    }
    Ok(())
}
fn hkdf32(ikm: &[u8], info: &[u8]) -> Result<Zeroizing<[u8; 32]>, Error> {
    let bytes = Zeroizing::new(crypto::hkdf(ikm, 32, Some(&[0; 32]), info)?);
    let mut key = Zeroizing::new([0; 32]);
    key.copy_from_slice(&bytes);
    Ok(key)
}
fn joined(parts: &[&str], separator: Option<u8>) -> Vec<u8> {
    let mut out = Vec::new();
    for (i, part) in parts.iter().enumerate() {
        if i > 0
            && let Some(separator) = separator
        {
            out.push(separator);
        }
        out.extend_from_slice(part.as_bytes());
    }
    out
}

/// HKDF-SHA256 (zero salt) of the secret over
/// `stanzaId + originalSender + addonSender + useCase`.
pub fn derive_addon_key(
    secret: &[u8],
    stanza_id: &str,
    original_sender: &str,
    addon_sender: &str,
    use_case: UseCase,
) -> Result<Zeroizing<[u8; 32]>, Error> {
    check_secret(secret)?;
    hkdf32(
        secret,
        &joined(
            &[stanza_id, original_sender, addon_sender, use_case.as_str()],
            None,
        ),
    )
}

/// `stanzaId \0 addonSender` for Poll Vote and Event Response, empty otherwise.
pub fn addon_aad(use_case: UseCase, stanza_id: &str, addon_sender: &str) -> Vec<u8> {
    if use_case.binds_aad() {
        joined(&[stanza_id, addon_sender], Some(0))
    } else {
        Vec::new()
    }
}

/// The payload followed by its 16-byte GCM tag.
pub fn encrypt_addon(
    plaintext: &[u8],
    secret: &[u8],
    iv: &[u8],
    stanza_id: &str,
    pair: AddonPair<'_>,
    use_case: UseCase,
) -> Result<Vec<u8>, Error> {
    check_iv(iv)?;
    let key = derive_addon_key(
        secret,
        stanza_id,
        pair.original_sender,
        pair.addon_sender,
        use_case,
    )?;
    let aad = addon_aad(use_case, stanza_id, pair.addon_sender);
    Ok(crypto::aes_encrypt_gcm(plaintext, key.as_ref(), iv, &aad)?)
}

/// Tries each pair in order and returns the plaintext and index of the first
/// that authenticates.
pub fn decrypt_addon(
    payload: &[u8],
    iv: &[u8],
    secret: &[u8],
    stanza_id: &str,
    candidates: &[AddonPair<'_>],
    use_case: UseCase,
) -> Result<(Zeroizing<Vec<u8>>, usize), Error> {
    check_envelope(iv, payload)?;
    check_secret(secret)?;
    if candidates.is_empty() {
        return Err(Error::NoCandidates);
    }
    for (index, pair) in candidates.iter().enumerate() {
        let key = derive_addon_key(
            secret,
            stanza_id,
            pair.original_sender,
            pair.addon_sender,
            use_case,
        )?;
        let aad = addon_aad(use_case, stanza_id, pair.addon_sender);
        // A wrong JID pair for this payload: try the next one.
        if let Ok(plaintext) = crypto::aes_decrypt_gcm(payload, key.as_ref(), iv, &aad) {
            return Ok((Zeroizing::new(plaintext), index));
        }
    }
    Err(Error::Authentication)
}

/// `hkdf32(secret, "Bot Message")`, the first step of the bot key.
pub fn derive_bot_secret(secret: &[u8]) -> Result<Zeroizing<[u8; 32]>, Error> {
    check_secret(secret)?;
    hkdf32(secret, BOT_MESSAGE_INFO.as_bytes())
}

/// `hkdf32(hkdf32(secret, "Bot Message"), msgId + targetSender + botJid)`.
pub fn derive_bot_message_key(
    secret: &[u8],
    candidate: BotCandidate<'_>,
) -> Result<Zeroizing<[u8; 32]>, Error> {
    let bot_secret = derive_bot_secret(secret)?;
    hkdf32(
        bot_secret.as_ref(),
        &joined(
            &[candidate.msg_id, candidate.target_sender, candidate.bot_jid],
            None,
        ),
    )
}

/// `msgId \0 botJid`.
pub fn bot_aad(candidate: BotCandidate<'_>) -> Vec<u8> {
    joined(&[candidate.msg_id, candidate.bot_jid], Some(0))
}

pub fn encrypt_bot_message(
    plaintext: &[u8],
    secret: &[u8],
    iv: &[u8],
    candidate: BotCandidate<'_>,
) -> Result<Vec<u8>, Error> {
    check_iv(iv)?;
    let key = derive_bot_message_key(secret, candidate)?;
    Ok(crypto::aes_encrypt_gcm(
        plaintext,
        key.as_ref(),
        iv,
        &bot_aad(candidate),
    )?)
}

/// Tries each candidate in order and returns the plaintext and index of the
/// first that authenticates.
pub fn decrypt_bot_message(
    payload: &[u8],
    iv: &[u8],
    secret: &[u8],
    candidates: &[BotCandidate<'_>],
) -> Result<(Zeroizing<Vec<u8>>, usize), Error> {
    check_envelope(iv, payload)?;
    check_secret(secret)?;
    if candidates.is_empty() {
        return Err(Error::NoCandidates);
    }
    for (index, candidate) in candidates.iter().enumerate() {
        let key = derive_bot_message_key(secret, *candidate)?;
        // A wrong id or JID for this payload: try the next one.
        if let Ok(plaintext) =
            crypto::aes_decrypt_gcm(payload, key.as_ref(), iv, &bot_aad(*candidate))
        {
            return Ok((Zeroizing::new(plaintext), index));
        }
    }
    Err(Error::Authentication)
}
