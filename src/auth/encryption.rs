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
/// The `store_meta` row that marks a store as encrypted and checks its key.
pub(super) const META_NAME: &str = "encryption";
const META_SCHEME: &[u8] = b"aes-256-gcm+hmac-sha256/v1\0";

/// Keys derived from the application's key; the application's key itself is
/// not kept. Wiped when dropped; never printed.
pub(super) struct StoreCipher {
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
    pub(super) fn new(key: &[u8; 32]) -> Self {
        let hkdf = hkdf::Hkdf::<Sha256>::new(Some(b"baileys-rs auth store v1"), key);
        let derive = |info: &[u8]| {
            let mut out = Zeroizing::new([0u8; 32]);
            hkdf.expand(info, out.as_mut())
                .expect("32 bytes is a valid HKDF-SHA256 length");
            out
        };
        Self {
            rows: derive(b"rows"),
            ids: derive(b"ids"),
            check: derive(b"key check"),
        }
    }
    /// The `store_meta` value for this key.
    pub(super) fn marker(&self) -> Vec<u8> {
        [META_SCHEME, self.check.as_slice()].concat()
    }
    /// Whether a `store_meta` value was written with this key. Compared in
    /// constant time.
    pub(super) fn opens(&self, marker: &[u8]) -> bool {
        use subtle::ConstantTimeEq;
        marker.len() == META_SCHEME.len() + 32
            && marker.starts_with(META_SCHEME)
            && bool::from(marker[META_SCHEME.len()..].ct_eq(self.check.as_slice()))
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
