//! Rust-only: the durable inbox (DURABLE_INBOX.md). A received message is kept
//! here, in the transaction that used its keys, until the caller confirms it
//! is stored safely; after a crash it is delivered again.
use super::{AuthTransaction, Error, SqliteAuthStore, encryption};
use rusqlite::{OptionalExtension, params};
use zeroize::Zeroizing;

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS inbox (seq INTEGER PRIMARY KEY AUTOINCREMENT, key_id TEXT NOT NULL, stored_at INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, data BLOB NOT NULL); CREATE INDEX IF NOT EXISTS inbox_key ON inbox (key_id);";
const TABLE: &str = "inbox";

/// One kept message.
pub(crate) struct InboxRow {
    pub(crate) seq: i64,
    pub(crate) attempts: u32,
    pub(crate) data: Zeroizing<Vec<u8>>,
}

fn stored_key(cipher: Option<&encryption::StoreCipher>, key_id: &str) -> String {
    match cipher {
        Some(cipher) => cipher.stored_id(TABLE, key_id),
        None => key_id.to_owned(),
    }
}
fn seal(
    cipher: Option<&encryption::StoreCipher>,
    stored: &str,
    data: &[u8],
) -> Result<Zeroizing<Vec<u8>>, Error> {
    Ok(Zeroizing::new(match cipher {
        Some(cipher) => cipher.seal(&encryption::aad(TABLE, "", stored), data)?,
        None => data.to_vec(),
    }))
}
fn open(
    cipher: Option<&encryption::StoreCipher>,
    stored: &str,
    data: Vec<u8>,
) -> Result<Zeroizing<Vec<u8>>, Error> {
    let data = Zeroizing::new(data);
    match cipher {
        Some(cipher) => cipher.open(&encryption::aad(TABLE, "", stored), &data),
        None => Ok(data),
    }
}

/// Seal the rows of a plaintext store being encrypted in place.
pub(super) fn encrypt_rows(
    connection: &rusqlite::Connection,
    cipher: &encryption::StoreCipher,
) -> Result<(), Error> {
    let rows = {
        let mut statement = connection.prepare("SELECT seq,key_id,data FROM inbox")?;
        let rows = statement.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Vec<u8>>(2)?,
            ))
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };
    for (seq, key_id, data) in rows {
        let data = Zeroizing::new(data);
        let stored = cipher.stored_id(TABLE, &key_id);
        let sealed = seal(Some(cipher), &stored, &data)?;
        connection.execute(
            "UPDATE inbox SET key_id=?1, data=?2 WHERE seq=?3",
            params![stored, sealed.as_slice(), seq],
        )?;
    }
    Ok(())
}

impl AuthTransaction<'_> {
    /// Keep a message in this transaction; returns its row.
    pub(crate) fn inbox_put(&mut self, key_id: &str, data: &[u8], now: u64) -> Result<i64, Error> {
        let stored = stored_key(self.cipher.as_deref(), key_id);
        let sealed = seal(self.cipher.as_deref(), &stored, data)?;
        self.sql.execute(
            "INSERT INTO inbox (key_id,stored_at,data) VALUES (?1,?2,?3)",
            params![stored, now as i64, sealed.as_slice()],
        )?;
        Ok(self.sql.last_insert_rowid())
    }
}

impl SqliteAuthStore {
    fn with_connection<T>(
        &self,
        work: impl FnOnce(&rusqlite::Connection) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let connection = self.connection.lock().map_err(|_| Error::Poisoned)?;
        work(&connection)
    }
    /// Forget a kept message by its row.
    pub(crate) fn inbox_delete(&self, seq: i64) -> Result<(), Error> {
        self.with_connection(|c| {
            c.execute("DELETE FROM inbox WHERE seq=?1", [seq])?;
            Ok(())
        })?;
        if let Ok(mut delivered) = self.delivered.lock() {
            delivered.remove(&seq);
        }
        Ok(())
    }
    /// Forget kept messages whose receipts were let go; returns how many
    /// rows went.
    pub(crate) fn inbox_forget(&self, seqs: &[i64]) -> Result<usize, Error> {
        let removed = self.with_connection(|c| {
            let mut statement = c.prepare("DELETE FROM inbox WHERE seq=?1")?;
            let mut removed = 0;
            for seq in seqs {
                removed += statement.execute([seq])?;
            }
            Ok(removed)
        })?;
        if let Ok(mut delivered) = self.delivered.lock() {
            for seq in seqs {
                delivered.remove(seq);
            }
        }
        Ok(removed)
    }
    /// This process no longer counts a row as delivered.
    pub(crate) fn inbox_mark_undelivered(&self, seq: i64) -> Result<(), Error> {
        self.delivered
            .lock()
            .map_err(|_| Error::Poisoned)?
            .remove(&seq);
        Ok(())
    }
    /// Whether a row is still kept and this process hasn't delivered it.
    pub(crate) fn inbox_pending(&self, seq: i64) -> Result<bool, Error> {
        if self
            .delivered
            .lock()
            .map_err(|_| Error::Poisoned)?
            .contains(&seq)
        {
            return Ok(false);
        }
        self.with_connection(|c| {
            Ok(
                c.query_row("SELECT 1 FROM inbox WHERE seq=?1", [seq], |_| Ok(()))
                    .optional()?
                    .is_some(),
            )
        })
    }
    /// The rows this process has delivered, for a receipt that takes its row
    /// out when its event is dropped untaken (early 7.4.0 E1).
    pub(crate) fn inbox_delivered_rows(&self) -> super::DeliveredRows {
        self.delivered.clone()
    }
    /// Note that this process has delivered a row, so a reconnect on this
    /// store doesn't deliver it again.
    pub(crate) fn inbox_mark_delivered(&self, seq: i64) -> Result<(), Error> {
        if let Ok(mut delivered) = self.delivered.lock() {
            delivered.insert(seq);
        }
        Ok(())
    }
    /// A delivery that worked is no failed attempt.
    pub(crate) fn inbox_reset_attempts(&self, seq: i64) -> Result<(), Error> {
        self.with_connection(|c| {
            c.execute("UPDATE inbox SET attempts=0 WHERE seq=?1", [seq])?;
            Ok(())
        })
    }
    /// The kept messages this process hasn't delivered, oldest first.
    pub(crate) fn inbox_undelivered(&self) -> Result<Vec<InboxRow>, Error> {
        let delivered = self.delivered.lock().map_err(|_| Error::Poisoned)?.clone();
        let cipher = self.cipher.as_deref();
        self.with_connection(|c| {
            let mut statement =
                c.prepare("SELECT seq,key_id,attempts,data FROM inbox ORDER BY seq")?;
            let rows = statement.query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, u32>(2)?,
                    r.get::<_, Vec<u8>>(3)?,
                ))
            })?;
            let mut out = Vec::new();
            for row in rows {
                let (seq, key_id, attempts, data) = row?;
                if delivered.contains(&seq) {
                    continue;
                }
                out.push(InboxRow {
                    seq,
                    attempts,
                    data: open(cipher, &key_id, data)?,
                });
            }
            Ok(out)
        })
    }
    /// Count a delivery attempt before it starts.
    pub(crate) fn inbox_attempt(&self, seq: i64) -> Result<(), Error> {
        self.with_connection(|c| {
            c.execute("UPDATE inbox SET attempts=attempts+1 WHERE seq=?1", [seq])?;
            Ok(())
        })
    }
    /// Drop rows kept since before `cutoff` (unix seconds); returns how many.
    pub(crate) fn inbox_prune(&self, cutoff: u64) -> Result<usize, Error> {
        self.with_connection(|c| {
            Ok(c.execute("DELETE FROM inbox WHERE stored_at<?1", [cutoff as i64])?)
        })
    }
    /// How many messages are kept.
    pub(crate) fn inbox_len(&self) -> Result<usize, Error> {
        self.with_connection(|c| {
            Ok(c.query_row("SELECT count(*) FROM inbox", [], |r| r.get::<_, i64>(0))? as usize)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::SqliteAuthStore;

    /// A relink keeps the rows and this process's record of what it already
    /// delivered, so a reconnect after it doesn't publish them again.
    #[test]
    fn forgetting_the_pairing_keeps_the_inbox_and_what_was_delivered() {
        let store = SqliteAuthStore::in_memory().unwrap();
        let (delivered, waiting) = store
            .transaction(|tx| Ok((tx.inbox_put("A", b"one", 1)?, tx.inbox_put("B", b"two", 1)?)))
            .unwrap();
        store.inbox_mark_delivered(delivered).unwrap();
        store.forget_pairing(None).unwrap();
        assert_eq!(store.inbox_len().unwrap(), 2);
        assert!(!store.inbox_pending(delivered).unwrap());
        assert!(store.inbox_pending(waiting).unwrap());
        let rows = store.inbox_undelivered().unwrap();
        assert_eq!(rows.iter().map(|r| r.seq).collect::<Vec<_>>(), [waiting]);
        assert_eq!(rows[0].data.as_slice(), b"two");
    }
}
