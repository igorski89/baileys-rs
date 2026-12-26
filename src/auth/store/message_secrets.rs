//! The secrets of messages, upstream's `message-secret` key type (7.2.0 and
//! later), kept in their own table rather than among the keys: an older
//! build of this crate ignores the table, and a chat's records are found
//! through an index even when the store is encrypted. Ids are upstream's
//! (`chat_sender_msgid`, see `messages::secrets::key_id`), so export and
//! import keep upstream's `message-secret-<id>.json` files.
//!
//! Recent records are also kept in memory (upstream's `RECENT_SECRETS_SIZE`),
//! filled before the write, so a record stays readable even if its write
//! failed; every handle cloned from one store shares them.
use super::{Error, SqliteAuthStore, encryption};
use indexmap::IndexMap;
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS message_secrets (id TEXT PRIMARY KEY, chat TEXT NOT NULL, msg TEXT NOT NULL, data BLOB NOT NULL); CREATE INDEX IF NOT EXISTS message_secrets_chat ON message_secrets (chat); CREATE INDEX IF NOT EXISTS message_secrets_msg ON message_secrets (msg);";
const TABLE: &str = "message_secrets";
/// The file name prefix of upstream's `message-secret` key type.
pub(super) const FILE_PREFIX: &str = "message-secret-";
/// Records kept in memory, upstream's `RECENT_SECRETS_SIZE`.
const RECENT: usize = 1024;
// The HMAC domains of the three id columns of an encrypted store.
const ID_DOMAIN: &str = "message-secret";
const CHAT_DOMAIN: &str = "message-secret chat";
const MSG_DOMAIN: &str = "message-secret msg";

/// Upstream's `MessageSecretRecord`: a message's `messageSecret`, with its
/// send time and when WhatsApp would delete it, both in unix seconds.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageSecretRecord {
    #[serde(with = "crate::serialization::bytes")]
    pub secret: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp_s: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_s: Option<u64>,
}
impl std::fmt::Debug for MessageSecretRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MessageSecretRecord")
            .field("secret", &format_args!("[{} bytes]", self.secret.len()))
            .field("timestamp_s", &self.timestamp_s)
            .field("expires_at_s", &self.expires_at_s)
            .finish()
    }
}
impl Drop for MessageSecretRecord {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.secret);
    }
}

/// A record as an encrypted store seals it: the real id travels with it.
#[derive(Serialize)]
struct SealedRef<'a> {
    id: &'a str,
    value: &'a MessageSecretRecord,
}
#[derive(Deserialize)]
struct Sealed {
    id: String,
    value: MessageSecretRecord,
}

/// The chat part of an id and its chat-and-message-id key; upstream's ids
/// hold exactly two `_`, because every part escapes its own.
pub(super) fn parts(id: &str) -> Result<(&str, String), Error> {
    let mut split = id.split('_');
    match (split.next(), split.next(), split.next(), split.next()) {
        (Some(chat), Some(_), Some(msg), None) if !chat.is_empty() && !msg.is_empty() => {
            Ok((chat, format!("{chat}_{msg}")))
        }
        _ => Err(Error::FileName),
    }
}
fn hashed(cipher: Option<&encryption::StoreCipher>, domain: &str, value: &str) -> String {
    match cipher {
        Some(cipher) => cipher.stored_id(domain, value),
        None => value.to_owned(),
    }
}
fn seal(
    cipher: Option<&encryption::StoreCipher>,
    id: &str,
    stored: &str,
    record: &MessageSecretRecord,
) -> Result<Zeroizing<Vec<u8>>, Error> {
    Ok(Zeroizing::new(match cipher {
        Some(cipher) => {
            let json = Zeroizing::new(serde_json::to_vec(&SealedRef { id, value: record })?);
            cipher.seal(&encryption::aad(TABLE, "", stored), &json)?
        }
        None => serde_json::to_vec(record)?,
    }))
}
/// A row's real id and record.
fn open(
    cipher: Option<&encryption::StoreCipher>,
    stored: &str,
    data: Vec<u8>,
) -> Result<(String, MessageSecretRecord), Error> {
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
    record: &MessageSecretRecord,
) -> Result<(), Error> {
    let (chat, msg) = parts(id)?;
    let stored = hashed(cipher, ID_DOMAIN, id);
    let data = seal(cipher, id, &stored, record)?;
    connection.execute(
        "INSERT INTO message_secrets (id,chat,msg,data) VALUES (?1,?2,?3,?4) ON CONFLICT(id) DO UPDATE SET chat=excluded.chat,msg=excluded.msg,data=excluded.data",
        params![
            stored,
            hashed(cipher, CHAT_DOMAIN, chat),
            hashed(cipher, MSG_DOMAIN, &msg),
            data.as_slice()
        ],
    )?;
    Ok(())
}
/// Every record, by real id.
pub(super) fn read_all(
    connection: &rusqlite::Connection,
    cipher: Option<&encryption::StoreCipher>,
) -> Result<Vec<(String, MessageSecretRecord)>, Error> {
    select(
        connection,
        cipher,
        "SELECT id,data FROM message_secrets",
        [],
    )
}
fn select(
    connection: &rusqlite::Connection,
    cipher: Option<&encryption::StoreCipher>,
    sql: &str,
    params: impl rusqlite::Params,
) -> Result<Vec<(String, MessageSecretRecord)>, Error> {
    let rows = {
        let mut statement = connection.prepare(sql)?;
        let rows = statement.query_map(params, |r| {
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
    connection.execute("DELETE FROM message_secrets", [])?;
    for (id, record) in rows {
        write(connection, Some(cipher), &id, &record)?;
    }
    Ok(())
}

/// The records kept in memory, least recently used first.
#[derive(Default)]
pub(super) struct Recent(IndexMap<String, MessageSecretRecord>);
impl Recent {
    fn get(&mut self, id: &str) -> Option<MessageSecretRecord> {
        let record = self.0.shift_remove(id)?;
        self.0.insert(id.to_owned(), record.clone());
        Some(record)
    }
    fn insert(&mut self, id: &str, record: MessageSecretRecord) {
        self.0.shift_remove(id);
        self.0.insert(id.to_owned(), record);
        while self.0.len() > RECENT {
            self.0.shift_remove_index(0);
        }
    }
    pub(super) fn clear(&mut self) {
        self.0.clear();
    }
}

/// Rust-only access to the message-secret table. Ids are upstream's
/// `chat_sender_msgid` (`messages::secrets::key_id`); an id without exactly
/// two `_` is refused with [`Error::FileName`]. `messages::secrets::Store`
/// builds the ids and applies upstream's rules on top of these.
impl SqliteAuthStore {
    fn secrets<T>(
        &self,
        work: impl FnOnce(&mut Recent, &mut rusqlite::Connection) -> Result<T, Error>,
    ) -> Result<T, Error> {
        // Always this order: memory, then the database.
        let mut recent = self.recent_secrets.lock().map_err(|_| Error::Poisoned)?;
        let mut connection = self.connection.lock().map_err(|_| Error::Poisoned)?;
        work(&mut recent, &mut connection)
    }
    /// Store records, all in one transaction. They are readable from memory
    /// at once, even if the write then fails.
    pub fn put_message_secrets(
        &self,
        records: &[(String, MessageSecretRecord)],
    ) -> Result<(), Error> {
        for (id, _) in records {
            parts(id)?;
        }
        let cipher = self.cipher.as_deref();
        self.secrets(|recent, connection| {
            for (id, record) in records {
                recent.insert(id, record.clone());
            }
            let tx = connection.transaction()?;
            for (id, record) in records {
                write(&tx, cipher, id, record)?;
            }
            tx.commit()?;
            Ok(())
        })
    }
    /// The record kept in memory under an id, without reading the table.
    pub(crate) fn message_secret_in_memory(&self, id: &str) -> Option<MessageSecretRecord> {
        self.recent_secrets.lock().ok()?.get(id)
    }
    /// The record stored under an id.
    pub fn message_secret(&self, id: &str) -> Result<Option<MessageSecretRecord>, Error> {
        let cipher = self.cipher.as_deref();
        self.secrets(|recent, connection| {
            if let Some(record) = recent.get(id) {
                return Ok(Some(record));
            }
            let stored = hashed(cipher, ID_DOMAIN, id);
            let data: Option<Vec<u8>> = connection
                .query_row(
                    "SELECT data FROM message_secrets WHERE id=?1",
                    [&stored],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(data) = data else {
                return Ok(None);
            };
            let (_, record) = open(cipher, &stored, data)?;
            recent.insert(id, record.clone());
            Ok(Some(record))
        })
    }
    /// Delete records; returns how many rows went.
    pub fn delete_message_secrets(&self, ids: &[String]) -> Result<usize, Error> {
        let cipher = self.cipher.as_deref();
        self.secrets(|recent, connection| {
            for id in ids {
                recent.0.shift_remove(id);
            }
            let tx = connection.transaction()?;
            let mut removed = 0;
            for id in ids {
                removed += tx.execute(
                    "DELETE FROM message_secrets WHERE id=?1",
                    [hashed(cipher, ID_DOMAIN, id)],
                )?;
            }
            tx.commit()?;
            Ok(removed)
        })
    }
    /// The ids of the records of one message in a chat, whoever sent it.
    /// `chat` and `msg_id` are the parts as escaped in the ids.
    pub fn message_secret_ids_of_message(
        &self,
        chat: &str,
        msg_id: &str,
    ) -> Result<Vec<String>, Error> {
        let cipher = self.cipher.as_deref();
        let msg = format!("{chat}_{msg_id}");
        self.secrets(|recent, connection| {
            let mut ids: Vec<String> = select(
                connection,
                cipher,
                "SELECT id,data FROM message_secrets WHERE msg=?1",
                [hashed(cipher, MSG_DOMAIN, &msg)],
            )?
            .into_iter()
            .map(|(id, _)| id)
            .collect();
            for id in recent.0.keys() {
                if parts(id).is_ok_and(|(_, m)| m == msg) && !ids.contains(id) {
                    ids.push(id.clone());
                }
            }
            ids.sort();
            Ok(ids)
        })
    }
    /// Delete the records of a chat (`chat` as escaped in the ids). With
    /// `until`, records sent after it are kept; records without a send time
    /// go too. Returns how many records went.
    pub fn delete_chat_message_secrets(
        &self,
        chat: &str,
        until: Option<u64>,
    ) -> Result<usize, Error> {
        let cipher = self.cipher.as_deref();
        let covered = |record: &MessageSecretRecord| {
            until.is_none_or(|until| record.timestamp_s.is_none_or(|ts| ts <= until))
        };
        self.secrets(|recent, connection| {
            let mut gone: Vec<String> = recent
                .0
                .iter()
                .filter(|(id, record)| parts(id).is_ok_and(|(c, _)| c == chat) && covered(record))
                .map(|(id, _)| id.clone())
                .collect();
            for id in &gone {
                recent.0.shift_remove(id);
            }
            let tx = connection.transaction()?;
            let rows = select(
                &tx,
                cipher,
                "SELECT id,data FROM message_secrets WHERE chat=?1",
                [hashed(cipher, CHAT_DOMAIN, chat)],
            )?;
            for (id, record) in rows {
                if !covered(&record) {
                    continue;
                }
                recent.0.shift_remove(&id);
                tx.execute(
                    "DELETE FROM message_secrets WHERE id=?1",
                    [hashed(cipher, ID_DOMAIN, &id)],
                )?;
                if !gone.contains(&id) {
                    gone.push(id);
                }
            }
            tx.commit()?;
            Ok(gone.len())
        })
    }
    /// The ids of every stored record, sorted.
    pub fn message_secret_ids(&self) -> Result<Vec<String>, Error> {
        let cipher = self.cipher.as_deref();
        self.secrets(|_, connection| {
            let mut ids: Vec<String> = read_all(connection, cipher)?
                .into_iter()
                .map(|(id, _)| id)
                .collect();
            ids.sort();
            Ok(ids)
        })
    }
}
