//! Encryption at rest for `SqliteAuthStore` (a baileys-rs addition, not in
//! upstream Baileys): the `data` column of `credentials` and `signal_keys` is
//! sealed with AES-256-GCM, and key ids are replaced by an HMAC of them.
use super::Error;
use aes_gcm::{
    Aes256Gcm, KeyInit, Nonce,
    aead::{Aead, Payload},
};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use zeroize::Zeroizing;

/// Starts every sealed value. The zero byte makes older versions of this crate,
/// which read `data` as JSON, fail on an encrypted store instead of using it.
const SEALED: &[u8] = b"\0brs-enc-v1";
const NONCE_LEN: usize = 12;
/// The `store_meta` row that marks a store as encrypted and checks its key:
/// the scheme, the store's own salt, and a value derived from key and salt.
pub(super) const META_NAME: &str = "encryption";
/// The `store_meta` row present while the file may still hold plaintext pages.
pub(super) const SCRUB_NAME: &str = "scrub pending";
const META_SCHEME: &[u8] = b"aes-256-gcm+hmac-sha256/v1\0";
const SALT_LEN: usize = 16;

/// Keys derived from the application's key; the application's key itself is
/// not kept. Wiped when dropped; never printed.
pub(super) struct StoreCipher {
    salt: [u8; SALT_LEN],
    rows: Zeroizing<[u8; 32]>,
    ids: Zeroizing<[u8; 32]>,
    check: Zeroizing<[u8; 32]>,
}
impl std::fmt::Debug for StoreCipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StoreCipher(..)")
    }
}
impl StoreCipher {
    /// For a store being encrypted now: a fresh salt, so two stores under one
    /// key share neither stored ids nor records.
    pub(super) fn fresh(key: &[u8; 32]) -> Result<Self, Error> {
        let mut salt = [0u8; SALT_LEN];
        getrandom::fill(&mut salt).map_err(|_| Error::Sealed("no randomness for a salt"))?;
        Ok(Self::with_salt(key, salt))
    }
    /// For an encrypted store: its salt from the marker, if this key opens it.
    pub(super) fn for_marker(key: &[u8; 32], marker: &[u8]) -> Option<Self> {
        let rest = marker.strip_prefix(META_SCHEME)?;
        if rest.len() != SALT_LEN + 32 {
            return None;
        }
        let cipher = Self::with_salt(key, rest[..SALT_LEN].try_into().ok()?);
        use subtle::ConstantTimeEq;
        bool::from(rest[SALT_LEN..].ct_eq(cipher.check.as_slice())).then_some(cipher)
    }
    fn with_salt(key: &[u8; 32], salt: [u8; SALT_LEN]) -> Self {
        let hkdf = hkdf::Hkdf::<Sha256>::new(Some(&salt), key);
        let derive = |info: &[u8]| {
            let mut out = Zeroizing::new([0u8; 32]);
            hkdf.expand(info, out.as_mut())
                .expect("32 bytes is a valid HKDF-SHA256 length");
            out
        };
        Self {
            salt,
            rows: derive(b"baileys-rs auth store v1 rows"),
            ids: derive(b"baileys-rs auth store v1 ids"),
            check: derive(b"baileys-rs auth store v1 key check"),
        }
    }
    /// The `store_meta` value for this key and salt.
    pub(super) fn marker(&self) -> Vec<u8> {
        [META_SCHEME, &self.salt, self.check.as_slice()].concat()
    }
    /// The id a key is stored under: HMAC-SHA256 of its category and id, in hex.
    pub(super) fn stored_id(&self, category: &str, id: &str) -> String {
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(self.ids.as_slice())
            .expect("HMAC takes any key length");
        mac.update(category.as_bytes());
        mac.update(&[0]);
        mac.update(id.as_bytes());
        mac.finalize()
            .into_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }
    /// Seal a value; `aad` binds it to its row (table, category, stored id), so
    /// it can't be moved to another row.
    pub(super) fn seal(&self, aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>, Error> {
        let mut nonce = [0u8; NONCE_LEN];
        getrandom::fill(&mut nonce).map_err(|_| Error::Sealed("no randomness for a nonce"))?;
        let cipher = Aes256Gcm::new_from_slice(self.rows.as_slice())
            .map_err(|_| Error::Sealed("invalid row key"))?;
        let sealed = cipher
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: plaintext,
                    aad,
                },
            )
            .map_err(|_| Error::Sealed("encryption failed"))?;
        Ok([SEALED, &nonce, &sealed].concat())
    }
    /// Open a value sealed for this row; anything else fails.
    pub(super) fn open(&self, aad: &[u8], data: &[u8]) -> Result<Zeroizing<Vec<u8>>, Error> {
        let rest = data
            .strip_prefix(SEALED)
            .filter(|rest| rest.len() > NONCE_LEN)
            .ok_or(Error::Sealed("a record is not encrypted"))?;
        let (nonce, sealed) = rest.split_at(NONCE_LEN);
        let cipher = Aes256Gcm::new_from_slice(self.rows.as_slice())
            .map_err(|_| Error::Sealed("invalid row key"))?;
        cipher
            .decrypt(Nonce::from_slice(nonce), Payload { msg: sealed, aad })
            .map(Zeroizing::new)
            .map_err(|_| Error::Sealed("a record failed authentication"))
    }
}
/// What a sealed value is bound to.
pub(super) fn aad(table: &str, category: &str, stored_id: &str) -> Vec<u8> {
    [
        b"baileys-rs/auth-store/v1\0".as_slice(),
        table.as_bytes(),
        &[0],
        category.as_bytes(),
        &[0],
        stored_id.as_bytes(),
    ]
    .concat()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_record_opens_only_under_its_own_rows_binding() {
        let cipher = StoreCipher::fresh(&[1; 32]).unwrap();
        let first = aad("signal_keys", "session", &cipher.stored_id("session", "a"));
        let second = aad("signal_keys", "session", &cipher.stored_id("session", "b"));
        assert_ne!(first, second);
        let sealed = cipher.seal(&first, b"record").unwrap();
        assert_eq!(cipher.open(&first, &sealed).unwrap().as_slice(), b"record");
        assert!(cipher.open(&second, &sealed).is_err());
        assert!(
            cipher
                .open(
                    &aad("signal_keys", "pre-key", &cipher.stored_id("session", "a")),
                    &sealed
                )
                .is_err()
        );
        assert!(
            cipher
                .open(
                    &aad("credentials", "session", &cipher.stored_id("session", "a")),
                    &sealed
                )
                .is_err()
        );
    }
    #[test]
    fn a_key_opens_only_its_own_stores_and_salts_differ() {
        let one = StoreCipher::fresh(&[1; 32]).unwrap();
        let two = StoreCipher::fresh(&[1; 32]).unwrap();
        assert_ne!(one.salt, two.salt);
        assert_ne!(one.stored_id("session", "a"), two.stored_id("session", "a"));
        assert!(StoreCipher::for_marker(&[1; 32], &one.marker()).is_some());
        assert!(StoreCipher::for_marker(&[2; 32], &one.marker()).is_none());
        let reopened = StoreCipher::for_marker(&[1; 32], &one.marker()).unwrap();
        assert_eq!(
            reopened.stored_id("session", "a"),
            one.stored_id("session", "a")
        );
        let sealed = one.seal(b"aad", b"record").unwrap();
        assert!(two.open(b"aad", &sealed).is_err());
        assert_eq!(
            reopened.open(b"aad", &sealed).unwrap().as_slice(),
            b"record"
        );
    }
}
