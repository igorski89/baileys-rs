//! Status-scoped Signal sessions (upstream 7.3.1, #2904): a second pairwise
//! ratchet with a peer, used for status publications marked
//! `session_scope="status"`. Upstream keeps such a row beside the chat row,
//! as the `session` key `<address>_status`; here the rows live in their own
//! table, so an older build of this crate never reads them and a rollback
//! stays safe. Export and import keep upstream's `session-<address>_status.json`
//! files. Ids are session addresses (`user.device`), values the session
//! record's JSON, as `KeyValue::Session` holds it. An encrypted store seals
//! the rows as it seals keys: the stored id is an HMAC, the real id travels
//! inside the sealed value.
use super::{AuthTransaction, Error, encryption};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

pub(super) const SCHEMA: &str =
    "CREATE TABLE IF NOT EXISTS status_sessions (id TEXT PRIMARY KEY, data BLOB NOT NULL);";
const TABLE: &str = "status_sessions";
/// The suffix upstream gives a status session's `session` key id.
pub(super) const ID_SUFFIX: &str = "_status";
// The HMAC domain of the id column of an encrypted store.
const ID_DOMAIN: &str = "status-session";

#[derive(Serialize)]
struct SealedRef<'a> {
    id: &'a str,
    value: &'a serde_json::Value,
}
#[derive(Deserialize)]
struct Sealed {
    id: String,
    value: serde_json::Value,
}

fn stored_id(cipher: Option<&encryption::StoreCipher>, id: &str) -> String {
    match cipher {
        Some(cipher) => cipher.stored_id(ID_DOMAIN, id),
        None => id.to_owned(),
    }
}
fn open(
    cipher: Option<&encryption::StoreCipher>,
    stored: &str,
    data: Vec<u8>,
) -> Result<(String, serde_json::Value), Error> {
    let data = Zeroizing::new(data);
    let Some(cipher) = cipher else {
        return Ok((stored.to_owned(), serde_json::from_slice(&data)?));
    };
    let json = cipher.open(&encryption::aad(TABLE, "", stored), &data)?;
    let sealed: Sealed = serde_json::from_slice(&json)?;
    if cipher.stored_id(ID_DOMAIN, &sealed.id) != stored {
        return Err(Error::Sealed("a record's id does not match its row"));
    }
    Ok((sealed.id, sealed.value))
}
pub(super) fn write(
    connection: &rusqlite::Connection,
    cipher: Option<&encryption::StoreCipher>,
    id: &str,
    value: &serde_json::Value,
) -> Result<(), Error> {
    let stored = stored_id(cipher, id);
    let data = Zeroizing::new(match cipher {
        Some(cipher) => {
            let json = Zeroizing::new(serde_json::to_vec(&SealedRef { id, value })?);
            cipher.seal(&encryption::aad(TABLE, "", &stored), &json)?
        }
        None => serde_json::to_vec(value)?,
    });
    connection.execute(
        "INSERT INTO status_sessions (id,data) VALUES (?1,?2) ON CONFLICT(id) DO UPDATE SET data=excluded.data",
        params![stored, data.as_slice()],
    )?;
    Ok(())
}
fn read(
    connection: &rusqlite::Connection,
    cipher: Option<&encryption::StoreCipher>,
    id: &str,
) -> Result<Option<serde_json::Value>, Error> {
    let stored = stored_id(cipher, id);
    let data: Option<Vec<u8>> = connection
        .query_row(
            "SELECT data FROM status_sessions WHERE id=?1",
            [&stored],
            |r| r.get(0),
        )
        .optional()?;
    data.map(|data| open(cipher, &stored, data).map(|(_, value)| value))
        .transpose()
}
fn delete(
    connection: &rusqlite::Connection,
    cipher: Option<&encryption::StoreCipher>,
    id: &str,
) -> Result<usize, Error> {
    Ok(connection.execute(
        "DELETE FROM status_sessions WHERE id=?1",
        [stored_id(cipher, id)],
    )?)
}
/// Every row, by real id.
pub(super) fn read_all(
    connection: &rusqlite::Connection,
    cipher: Option<&encryption::StoreCipher>,
) -> Result<Vec<(String, serde_json::Value)>, Error> {
    let rows = {
        let mut statement = connection.prepare("SELECT id,data FROM status_sessions")?;
        let rows = statement.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?))
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };
    rows.into_iter()
        .map(|(stored, data)| open(cipher, &stored, data))
        .collect()
}
/// Seal the rows of a plaintext store being encrypted in place.
pub(super) fn encrypt_rows(
    connection: &rusqlite::Connection,
    cipher: &encryption::StoreCipher,
) -> Result<(), Error> {
    let rows = read_all(connection, None)?;
    connection.execute("DELETE FROM status_sessions", [])?;
    for (id, value) in rows {
        write(connection, Some(cipher), &id, &value)?;
    }
    Ok(())
}

/// Status sessions inside a store transaction. They are not cached, so a
/// savepoint that rolls back leaves nothing stale behind.
impl AuthTransaction<'_> {
    /// The status session stored for a session address, as its record JSON.
    pub fn status_session(&self, id: &str) -> Result<Option<serde_json::Value>, Error> {
        read(&self.sql, self.cipher.as_deref(), id)
    }
    /// Store (`Some`) or delete (`None`) the status session of an address.
    pub fn set_status_session(
        &mut self,
        id: &str,
        value: Option<&serde_json::Value>,
    ) -> Result<(), Error> {
        match value {
            Some(value) => write(&self.sql, self.cipher.as_deref(), id, value),
            None => delete(&self.sql, self.cipher.as_deref(), id).map(drop),
        }
    }
    /// The addresses that have a status session, sorted.
    pub fn status_session_ids(&self) -> Result<Vec<String>, Error> {
        let mut ids: Vec<String> = read_all(&self.sql, self.cipher.as_deref())?
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        ids.sort();
        Ok(ids)
    }
}
