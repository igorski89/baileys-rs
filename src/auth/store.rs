mod inbox;
mod message_secrets;
mod status_sessions;
use super::{
    Credentials, Error,
    encryption::{self, StoreCipher},
};
use crate::{crypto::KeyPair, proto};
pub use message_secrets::MessageSecretRecord;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use zeroize::Zeroizing;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum KeyCategory {
    PreKey,
    Session,
    SenderKey,
    SenderKeyMemory,
    AppStateSyncKey,
    AppStateSyncVersion,
    LidMapping,
    DeviceList,
    Tctoken,
    IdentityKey,
}
impl KeyCategory {
    pub const ALL: [Self; 10] = [
        Self::PreKey,
        Self::Session,
        Self::SenderKey,
        Self::SenderKeyMemory,
        Self::AppStateSyncKey,
        Self::AppStateSyncVersion,
        Self::LidMapping,
        Self::DeviceList,
        Self::Tctoken,
        Self::IdentityKey,
    ];
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PreKey => "pre-key",
            Self::Session => "session",
            Self::SenderKey => "sender-key",
            Self::SenderKeyMemory => "sender-key-memory",
            Self::AppStateSyncKey => "app-state-sync-key",
            Self::AppStateSyncVersion => "app-state-sync-version",
            Self::LidMapping => "lid-mapping",
            Self::DeviceList => "device-list",
            Self::Tctoken => "tctoken",
            Self::IdentityKey => "identity-key",
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum TokenTimestamp {
    Text(String),
    Number(serde_json::Number),
}
impl From<String> for TokenTimestamp {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}
impl From<&str> for TokenTimestamp {
    fn from(value: &str) -> Self {
        Self::Text(value.into())
    }
}
impl From<u64> for TokenTimestamp {
    fn from(value: u64) -> Self {
        Self::Number(value.into())
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LtHashState {
    pub version: u64,
    #[serde(with = "crate::serialization::bytes")]
    pub hash: Vec<u8>,
    pub index_value_map: BTreeMap<String, ValueMac>,
    /// WhatsApp Business chat assignments, kept with `regular` only (upstream
    /// 7.2.2+, #3110). Stores written before it lack it and rebuild it on the
    /// first lookup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_assignments: Option<ChatAssignments>,
}
/// The business agents and chat assignments synced in `regular`, as upstream's
/// `LTHashState.chatAssignments`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatAssignments {
    /// Built from a snapshot or a blank collection, so it lists every
    /// assignment; a store that synced before it existed is not.
    #[serde(default)]
    pub complete: bool,
    #[serde(default)]
    pub agents: Vec<StoredAgent>,
    /// Chat JID to agent ID, in the order written: when a chat is stored under
    /// both its addresses, the later entry is current. An empty agent ID keeps
    /// a clear until the other address is known.
    #[serde(default)]
    pub chats: indexmap::IndexMap<String, String>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredAgent {
    pub id: String,
    pub name: String,
    /// Zero is the primary device; -1 means unknown.
    pub device_id: i64,
    pub deleted: bool,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValueMac {
    #[serde(with = "crate::serialization::bytes")]
    pub value_mac: Vec<u8>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TcToken {
    #[serde(with = "crate::serialization::bytes")]
    pub token: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<TokenTimestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_timestamp: Option<u64>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "category", content = "value", rename_all = "kebab-case")]
pub enum KeyValue {
    PreKey(KeyPair),
    // libsignal-node actually serializes SessionRecord to a JSON object, despite
    // the upstream public type declaring Uint8Array. Preserve its opaque shape.
    Session(serde_json::Value),
    SenderKey(#[serde(with = "crate::serialization::bytes")] Vec<u8>),
    SenderKeyMemory(BTreeMap<String, bool>),
    AppStateSyncKey(proto::message::AppStateSyncKeyData),
    AppStateSyncVersion(LtHashState),
    LidMapping(String),
    DeviceList(Vec<String>),
    Tctoken(TcToken),
    IdentityKey(#[serde(with = "crate::serialization::bytes")] Vec<u8>),
}
impl std::fmt::Debug for KeyValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyValue")
            .field("category", &self.category())
            .finish_non_exhaustive()
    }
}
impl KeyValue {
    pub fn category(&self) -> KeyCategory {
        match self {
            Self::PreKey(_) => KeyCategory::PreKey,
            Self::Session(_) => KeyCategory::Session,
            Self::SenderKey(_) => KeyCategory::SenderKey,
            Self::SenderKeyMemory(_) => KeyCategory::SenderKeyMemory,
            Self::AppStateSyncKey(_) => KeyCategory::AppStateSyncKey,
            Self::AppStateSyncVersion(_) => KeyCategory::AppStateSyncVersion,
            Self::LidMapping(_) => KeyCategory::LidMapping,
            Self::DeviceList(_) => KeyCategory::DeviceList,
            Self::Tctoken(_) => KeyCategory::Tctoken,
            Self::IdentityKey(_) => KeyCategory::IdentityKey,
        }
    }
    pub fn from_baileys_json(
        category: KeyCategory,
        value: serde_json::Value,
    ) -> Result<Self, Error> {
        // Baileys 6.17 wrote a sender key as its record's JSON array rather than
        // as a Buffer of that JSON; 7.1 reads both. Keep the JSON text as the bytes.
        let value = match (category, value) {
            (KeyCategory::SenderKey, value @ serde_json::Value::Array(_)) => {
                serde_json::json!({"type":"Buffer","data":base64::Engine::encode(&base64::engine::general_purpose::STANDARD, serde_json::to_vec(&value)?)})
            }
            (_, value) => value,
        };
        let tagged = serde_json::json!({"category":category.as_str(),"value":value});
        Ok(serde_json::from_value(tagged)?)
    }
    pub fn to_baileys_json(&self) -> Result<serde_json::Value, Error> {
        Ok(serde_json::to_value(self)?["value"].take())
    }
}
#[derive(Clone, Debug)]
pub struct KeyMutation {
    pub category: KeyCategory,
    pub id: String,
    pub value: Option<KeyValue>,
}
impl KeyMutation {
    pub fn put(id: impl Into<String>, value: KeyValue) -> Self {
        Self {
            category: value.category(),
            id: id.into(),
            value: Some(value),
        }
    }
    pub fn delete(category: KeyCategory, id: impl Into<String>) -> Self {
        Self {
            category,
            id: id.into(),
            value: None,
        }
    }
}
/// Synchronous storage contract; async clients can run database work on a blocking
/// executor. Missing keys are omitted and an entire mutation batch must be atomic.
pub trait KeyStore: Send + Sync {
    fn get(
        &self,
        category: KeyCategory,
        ids: &[String],
    ) -> Result<BTreeMap<String, KeyValue>, Error>;
    fn set(&self, mutations: &[KeyMutation]) -> Result<(), Error>;
    fn clear(&self) -> Result<(), Error>;
}

/// Durable-inbox rows this process has delivered, shared by a store's clones.
pub(crate) type DeliveredRows = Arc<Mutex<std::collections::HashSet<i64>>>;
/// Told of each LID-PN pair the mapping store saved (upstream master #3282's
/// `onMappingUpdate`). A store's clones share it, as every `mapping::Store`
/// built on them saves into the same rows.
pub(crate) type MappingListener = Arc<dyn Fn(&[crate::signal::mapping::Mapping]) + Send + Sync>;
type MappingListenerSlot = Arc<Mutex<Option<(u64, MappingListener)>>>;
#[derive(Clone)]
pub struct SqliteAuthStore {
    connection: Arc<Mutex<Connection>>,
    path: Option<PathBuf>,
    /// Set for a store opened with a key (`open_file_with_key`).
    cipher: Option<Arc<StoreCipher>>,
    /// Durable-inbox rows this process has delivered (see `inbox`).
    delivered: DeliveredRows,
    /// Recently used message secrets (see `message_secrets`).
    recent_secrets: Arc<Mutex<message_secrets::Recent>>,
    /// The socket told of saved LID-PN pairs, with the id it was set under.
    mapping_listener: MappingListenerSlot,
    /// Held by every `mapping::Store` built on this store's clones while it
    /// saves pairs (read, write, cache and event) or fills its cache from the
    /// rows, so overlapping saves can't leave a cache or the event order out of
    /// step with the rows (upstream master #3578).
    mapping_saves: Arc<Mutex<()>>,
    /// Upstream master #3604's history session: shared by every socket on
    /// this store's clones, so a replacement socket never starts a chunk the
    /// previous one is still processing.
    history_session: Arc<Mutex<crate::history::Session>>,
}
impl SqliteAuthStore {
    /// Create auth.sqlite3 under a private directory, or resume existing state.
    /// A corrupt credential record is an error, never an implicit identity reset.
    pub fn open(folder: impl AsRef<Path>) -> Result<Self, Error> {
        Self::open_file(folder.as_ref().join("auth.sqlite3"))
    }
    /// Create or resume the database at `path`, creating a missing parent
    /// directory privately as `open` does.
    pub fn open_file(path: impl AsRef<Path>) -> Result<Self, Error> {
        Self::open_path(path.as_ref(), None)
    }
    /// `open_file` for a store encrypted at rest with `key` (a baileys-rs
    /// addition): the `data` of credentials and keys is sealed with AES-256-GCM,
    /// each record bound to its table, category and id, and key ids are stored
    /// as an HMAC of themselves. Other tables in the file are left alone.
    ///
    /// A store that isn't encrypted yet is encrypted in place, in one
    /// transaction. An encrypted store opened without its key (`open_file`) or
    /// with another key fails with [`Error::Encrypted`] or [`Error::WrongKey`]
    /// before anything is written. Older versions of this crate fail on an
    /// encrypted store too, without changing it.
    pub fn open_file_with_key(path: impl AsRef<Path>, key: &[u8; 32]) -> Result<Self, Error> {
        Self::open_path(path.as_ref(), Some(key))
    }
    fn open_path(path: &Path, key: Option<&[u8; 32]>) -> Result<Self, Error> {
        if let Some(folder) = path.parent().filter(|f| !f.as_os_str().is_empty())
            && !folder.exists()
        {
            let mut builder = fs::DirBuilder::new();
            builder.recursive(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(folder)?;
        }
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(path) {
            Ok(file) => drop(file),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if !fs::symlink_metadata(path)?.file_type().is_file() {
                    return Err(Error::FileName);
                }
            }
            Err(e) => return Err(e.into()),
        }
        Self::initialize(Connection::open(path)?, Some(path.to_owned()), key)
    }
    pub fn in_memory() -> Result<Self, Error> {
        Self::initialize(Connection::open_in_memory()?, None, None)
    }
    fn initialize(
        mut connection: Connection,
        path: Option<PathBuf>,
        key: Option<&[u8; 32]>,
    ) -> Result<Self, Error> {
        connection.busy_timeout(Duration::from_secs(30))?;
        // Whether the store is encrypted, and with this key, is read before
        // anything is written, so a missing or wrong key changes nothing.
        let marker = read_marker(&connection)?;
        let cipher = match (&marker, key) {
            (Some(_), None) => return Err(Error::Encrypted),
            (Some(marker), Some(key)) => {
                Some(StoreCipher::for_marker(key, marker).ok_or(Error::WrongKey)?)
            }
            (None, Some(key)) => Some(StoreCipher::fresh(key)?),
            (None, None) => None,
        };
        let migrate = cipher.is_some() && marker.is_none();
        if cipher.is_some() {
            // Freed pages are zeroed, so encrypting in place leaves no plaintext.
            connection.pragma_update(None, "secure_delete", "ON")?;
        }
        // Write-ahead logging lets readers and the writer (and other
        // connections to the file) proceed together; with full
        // synchronization a committed write still survives a power loss.
        // In-memory databases keep their own journal.
        enable_wal(&connection)?;
        connection.pragma_update(None, "synchronous", "FULL")?;
        let version: u32 = connection.pragma_query_value(None, "user_version", |r| r.get(0))?;
        if version > 1 {
            return Err(Error::SchemaVersion);
        }
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS credentials (id INTEGER PRIMARY KEY CHECK(id=1), data BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS signal_keys (category TEXT NOT NULL,id TEXT NOT NULL,data BLOB NOT NULL,PRIMARY KEY(category,id)); PRAGMA user_version=1;")?;
        tx.execute_batch(inbox::SCHEMA)?;
        tx.execute_batch(message_secrets::SCHEMA)?;
        tx.execute_batch(status_sessions::SCHEMA)?;
        let existing: Option<Vec<u8>> = tx
            .query_row("SELECT data FROM credentials WHERE id=1", [], |r| r.get(0))
            .optional()?;
        if let Some(data) = existing {
            if migrate {
                // A plaintext store opened with a key: encrypt every record.
                let credentials = open_credentials(None, data)?;
                encrypt_store(
                    &tx,
                    cipher.as_ref().expect("migrating with a key"),
                    &credentials,
                )?;
            } else {
                open_credentials(cipher.as_ref(), data)?;
            }
        } else {
            let data = seal_credentials(cipher.as_ref(), &Credentials::generate()?)?;
            tx.execute(
                "INSERT INTO credentials (id,data) VALUES (1,?1)",
                [data.as_slice()],
            )?;
        }
        if let Some(cipher) = cipher.as_ref().filter(|_| migrate) {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS store_meta (name TEXT PRIMARY KEY, value BLOB NOT NULL)",
            )?;
            tx.execute(
                "INSERT INTO store_meta (name,value) VALUES (?1,?2),(?3,x'01')",
                params![
                    encryption::META_NAME,
                    cipher.marker(),
                    encryption::SCRUB_NAME
                ],
            )?;
        }
        tx.commit()?;
        if cipher.is_some() && scrub_pending(&connection)? {
            scrub(&connection);
        }
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            path,
            cipher: cipher.map(Arc::new),
            delivered: Default::default(),
            recent_secrets: Default::default(),
            mapping_listener: Default::default(),
            mapping_saves: Default::default(),
            history_session: Default::default(),
        })
    }
    /// Tell `listener` of every pair the mapping store saves from now on,
    /// replacing an earlier listener. The id clears it again.
    pub(crate) fn set_mapping_listener(&self, listener: MappingListener) -> u64 {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Ok(mut slot) = self.mapping_listener.lock() {
            *slot = Some((id, listener));
        }
        id
    }
    /// Remove the listener set under `id`, if a later one hasn't replaced it.
    pub(crate) fn clear_mapping_listener(&self, id: u64) {
        if let Ok(mut slot) = self.mapping_listener.lock()
            && slot.as_ref().is_some_and(|(current, _)| *current == id)
        {
            *slot = None;
        }
    }
    /// See `history_session`.
    pub(crate) fn history_session(&self) -> std::sync::MutexGuard<'_, crate::history::Session> {
        self.history_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// See `mapping_saves`. Never take it inside a transaction of this store:
    /// a save opens one while holding it.
    pub(crate) fn lock_mapping_saves(&self) -> Result<std::sync::MutexGuard<'_, ()>, Error> {
        self.mapping_saves.lock().map_err(|_| Error::Poisoned)
    }
    pub(crate) fn mappings_saved(&self, pairs: &[crate::signal::mapping::Mapping]) {
        let listener = self
            .mapping_listener
            .lock()
            .ok()
            .and_then(|slot| slot.as_ref().map(|(_, listener)| listener.clone()));
        if let Some(listener) = listener {
            // The pairs are saved, so a failing listener must not fail the caller.
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| listener(pairs))).is_err() {
                tracing::error!("LID mapping listener failed");
            }
        }
    }
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }
    /// Whether two handles are clones of one opened store, for state kept
    /// per store in memory (upstream keys such state on the creds object).
    pub(crate) fn same_store(&self, other: &std::sync::Weak<Mutex<Connection>>) -> bool {
        std::sync::Weak::ptr_eq(&Arc::downgrade(&self.connection), other)
    }
    pub(crate) fn downgrade(&self) -> std::sync::Weak<Mutex<Connection>> {
        Arc::downgrade(&self.connection)
    }
    pub fn load_credentials(&self) -> Result<Credentials, Error> {
        let connection = self.connection.lock().map_err(|_| Error::Poisoned)?;
        read_credentials(&connection, self.cipher.as_deref())
    }
    pub fn save_credentials(&self, credentials: &Credentials) -> Result<(), Error> {
        self.transaction(|tx| tx.save_credentials(credentials))
    }
    /// Rust-only: forget the pairing after a logout, so the next connection
    /// links a new device, as upstream does with a new auth folder. The
    /// credentials are replaced with fresh ones (`Credentials::generate`) and
    /// every key goes: sessions (status sessions too), pre-keys, sender keys,
    /// app-state keys, privacy tokens, LID mappings and message secrets, in one
    /// transaction. The
    /// durable inbox is kept, with the rows this process already delivered
    /// (they hold finished envelopes, which need no keys), and so are other
    /// tables in the file and an encrypted store's key: it stays encrypted
    /// with the same key.
    ///
    /// With `backup`, the old database is first copied there (`VACUUM INTO`,
    /// encrypted as the store is), replacing a previous backup only once the
    /// copy is complete; if the copy fails, nothing is reset.
    ///
    /// Call it only once the connection using this store has closed: a
    /// `Socket` still running could write its old keys back.
    pub fn forget_pairing(&self, backup: Option<&Path>) -> Result<(), Error> {
        let fresh = Credentials::generate()?;
        let mut connection = self.connection.lock().map_err(|_| Error::Poisoned)?;
        if let Some(backup) = backup {
            backup_into(&connection, backup)?;
        }
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let data = seal_credentials(self.cipher.as_deref(), &fresh)?;
        tx.execute(
            "INSERT OR REPLACE INTO credentials (id,data) VALUES (1,?1)",
            [data.as_slice()],
        )?;
        tx.execute("DELETE FROM signal_keys", [])?;
        tx.execute("DELETE FROM message_secrets", [])?;
        tx.execute("DELETE FROM status_sessions", [])?;
        tx.commit()?;
        drop(connection);
        if let Ok(mut recent) = self.recent_secrets.lock() {
            recent.clear();
        }
        Ok(())
    }
    pub fn transaction<T>(
        &self,
        work: impl FnOnce(&mut AuthTransaction<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.transaction_with_error(work)
    }
    /// Run application work atomically while preserving its own typed errors.
    pub fn transaction_with_error<T, E: From<Error> + std::fmt::Debug>(
        &self,
        work: impl FnOnce(&mut AuthTransaction<'_>) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| E::from(Error::Poisoned))?;
        let sql = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(Error::from)?;
        let mut tx = AuthTransaction {
            sql,
            cache: BTreeMap::new(),
            cipher: self.cipher.clone(),
        };
        let result = work(&mut tx)
            .and_then(|result| {
                tx.sql.commit().map_err(Error::from)?;
                Ok(result)
            })
            .inspect_err(|error| tracing::error!(?error, "transaction failed, rolling back"))?;
        Ok(result)
    }
    /// Import a snapshot from the TypeScript multi-file adapter. IDs containing
    /// slash/colon cannot be recovered from its lossy filenames; an explicit map
    /// resolves those names. All imported records and credentials commit together.
    pub fn import_baileys_folder(
        &self,
        folder: impl AsRef<Path>,
        id_map: &BTreeMap<String, String>,
    ) -> Result<(), Error> {
        let folder = folder.as_ref();
        let data = Zeroizing::new(fs::read(folder.join("creds.json"))?);
        let credentials: Credentials = serde_json::from_slice(&data)?;
        credentials.validate()?;
        let mut mutations = Vec::new();
        let mut secrets = Vec::new();
        let mut status_sessions = Vec::new();
        for entry in fs::read_dir(folder)? {
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| Error::FileName)?;
            if name == "creds.json" || !name.ends_with(".json") {
                continue;
            }
            if !entry.file_type()?.is_file() {
                return Err(Error::FileName);
            }
            // Upstream's ids of message secrets escape every character its
            // file names rewrite, so a file name is the id (`-` included).
            if let Some(id) = name
                .strip_prefix(message_secrets::FILE_PREFIX)
                .and_then(|n| n.strip_suffix(".json"))
            {
                let id = id_map.get(&name).map_or(id, String::as_str);
                message_secrets::parts(id)?;
                let data = Zeroizing::new(fs::read(entry.path())?);
                let record: MessageSecretRecord = serde_json::from_slice(&data)?;
                secrets.push((id.to_owned(), record));
                continue;
            }
            // Upstream 7.3.1's status sessions: `session` keys `<address>_status`,
            // kept here in their own table.
            if let Some(id) = name
                .strip_prefix("session-")
                .and_then(|n| n.strip_suffix(".json"))
                .filter(|id| id.ends_with(status_sessions::ID_SUFFIX))
            {
                let id = match id_map.get(&name) {
                    Some(mapped) => mapped.as_str(),
                    None if id.contains("__") || id.contains('-') => return Err(Error::FileName),
                    None => id,
                };
                let address = id
                    .strip_suffix(status_sessions::ID_SUFFIX)
                    .filter(|a| !a.is_empty())
                    .ok_or(Error::FileName)?;
                let data = Zeroizing::new(fs::read(entry.path())?);
                let value = KeyValue::from_baileys_json(
                    KeyCategory::Session,
                    serde_json::from_slice(&data)?,
                )?;
                let KeyValue::Session(value) = value else {
                    return Err(Error::CategoryMismatch);
                };
                status_sessions.push((address.to_owned(), value));
                continue;
            }
            // Other JSON files, such as an application's own caches, are not
            // keys; the multi-file adapter never reads them either.
            let Some(category) = KeyCategory::ALL
                .into_iter()
                .filter(|c| name.starts_with(&format!("{}-", c.as_str())))
                .max_by_key(|c| c.as_str().len())
            else {
                tracing::debug!(file = name, "skipping a file that holds no keys");
                continue;
            };
            let id = &name[category.as_str().len() + 1..name.len() - 5];
            let id = if let Some(mapped) = id_map.get(&name) {
                mapped.as_str()
            } else if category == KeyCategory::Tctoken && id == crate::privacy::INDEX_KEY {
                // The token index's own id, not an escaped slash.
                id
            } else {
                if id.contains("__") || id.contains('-') {
                    return Err(Error::FileName);
                }
                id
            };
            let data = Zeroizing::new(fs::read(entry.path())?);
            let value = KeyValue::from_baileys_json(category, serde_json::from_slice(&data)?)?;
            mutations.push(KeyMutation::put(id, value));
        }
        self.transaction(|tx| {
            tx.sql.execute("DELETE FROM signal_keys", [])?;
            // The import replaces the session, its message secrets and status
            // sessions included.
            tx.sql.execute("DELETE FROM message_secrets", [])?;
            tx.sql.execute("DELETE FROM status_sessions", [])?;
            tx.set(&mutations)?;
            for (id, record) in &secrets {
                message_secrets::write(&tx.sql, tx.cipher.as_deref(), id, record)?;
            }
            for (id, value) in &status_sessions {
                status_sessions::write(&tx.sql, tx.cipher.as_deref(), id, value)?;
            }
            tx.save_credentials(&credentials)
        })?;
        if let Ok(mut recent) = self.recent_secrets.lock() {
            recent.clear();
        }
        Ok(())
    }
    /// Export into a new directory. Existing destinations are rejected to avoid
    /// mixing snapshots; a filename collision is detected before creating it.
    pub fn export_baileys_folder(
        &self,
        folder: impl AsRef<Path>,
    ) -> Result<BTreeMap<String, String>, Error> {
        let (credentials, keys, secrets, status) = self.transaction(|tx| {
            let credentials = Zeroizing::new(serde_json::to_vec(&tx.load_credentials()?)?);
            let mut stmt = tx
                .sql
                .prepare("SELECT category,id,data FROM signal_keys ORDER BY category,id")?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Vec<u8>>(2)?,
                ))
            })?;
            let mut keys = Vec::new();
            for row in rows {
                let (category, id, data) = row?;
                let (id, value) = open_key(tx.cipher.as_deref(), &category, &id, data)?;
                if value.category().as_str() != category {
                    return Err(Error::CategoryMismatch);
                }
                keys.push((category, id, value));
            }
            // Stored ids of an encrypted store are HMACs: order by the real ones.
            keys.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
            let mut secrets = message_secrets::read_all(&tx.sql, tx.cipher.as_deref())?;
            secrets.sort_by(|a, b| a.0.cmp(&b.0));
            let mut status = status_sessions::read_all(&tx.sql, tx.cipher.as_deref())?;
            status.sort_by(|a, b| a.0.cmp(&b.0));
            Ok((credentials, keys, secrets, status))
        })?;
        let mut id_map = BTreeMap::new();
        let mut files = Vec::new();
        for (category, id, value) in keys {
            let name = format!("{category}-{id}.json")
                .replace('/', "__")
                .replace(':', "-");
            if name.contains('\\') || id_map.insert(name.clone(), id).is_some() {
                return Err(Error::FileName);
            }
            files.push((
                name,
                Zeroizing::new(serde_json::to_vec(&value.to_baileys_json()?)?),
            ));
        }
        // Upstream's `message-secret` records, under their ids as file names.
        for (id, record) in secrets {
            let name = format!("{}{id}.json", message_secrets::FILE_PREFIX)
                .replace('/', "__")
                .replace(':', "-");
            if name.contains('\\') || id_map.insert(name.clone(), id).is_some() {
                return Err(Error::FileName);
            }
            files.push((name, Zeroizing::new(serde_json::to_vec(&record)?)));
        }
        // Upstream's status sessions: `session` keys `<address>_status`.
        for (address, value) in status {
            let id = format!("{address}{}", status_sessions::ID_SUFFIX);
            let name = format!("session-{id}.json")
                .replace('/', "__")
                .replace(':', "-");
            if name.contains('\\') || id_map.insert(name.clone(), id).is_some() {
                return Err(Error::FileName);
            }
            files.push((
                name,
                Zeroizing::new(serde_json::to_vec(
                    &KeyValue::Session(value).to_baileys_json()?,
                )?),
            ));
        }
        let folder = folder.as_ref();
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(folder)?;
        private_write(&folder.join("creds.json"), &credentials)?;
        for (name, data) in files {
            private_write(&folder.join(name), &data)?;
        }
        Ok(id_map)
    }
}
fn private_write(path: &Path, data: &[u8]) -> Result<(), Error> {
    use std::io::Write;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(data)?;
    file.sync_all()?;
    Ok(())
}
/// Copy the database to `backup` through a private file beside it, renamed
/// over `backup` once complete, so a failed copy keeps the previous backup.
fn backup_into(connection: &Connection, backup: &Path) -> Result<(), Error> {
    let mut partial = backup.as_os_str().to_owned();
    partial.push(".partial");
    let partial = PathBuf::from(partial);
    match fs::remove_file(&partial) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    // `VACUUM INTO` accepts an empty file, which keeps the mode set here.
    private_write(&partial, &[])?;
    let copied = (|| -> Result<(), Error> {
        let target = partial.to_str().ok_or(Error::FileName)?;
        connection.execute("VACUUM INTO ?1", [target])?;
        fs::rename(&partial, backup)?;
        Ok(())
    })();
    if copied.is_err() {
        let _ = fs::remove_file(&partial);
    }
    copied
}
/// Whether a store encrypted in place may still hold plaintext pages.
fn scrub_pending(connection: &Connection) -> Result<bool, Error> {
    Ok(connection
        .query_row(
            "SELECT 1 FROM store_meta WHERE name=?1",
            [encryption::SCRUB_NAME],
            |_| Ok(()),
        )
        .optional()?
        .is_some())
}
/// Rewrite the file from its live records and empty the write-ahead log, so
/// plaintext from before the encryption (deleted rows, old versions of
/// records, free pages) is gone. Tried again on the next keyed open until it
/// succeeds; the store is usable meanwhile.
fn scrub(connection: &Connection) {
    let result = (|| -> Result<bool, Error> {
        connection.execute_batch("VACUUM")?;
        // (busy, log frames, checkpointed frames): busy means a reader kept
        // the log from being emptied. Not worth holding up the open for long:
        // the next keyed open tries again.
        connection.busy_timeout(Duration::from_secs(1))?;
        let busy = connection.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            r.get::<_, i64>(0)
        });
        connection.busy_timeout(Duration::from_secs(30))?;
        let busy = busy?;
        if busy != 0 {
            return Ok(false);
        }
        connection.execute(
            "DELETE FROM store_meta WHERE name=?1",
            [encryption::SCRUB_NAME],
        )?;
        Ok(true)
    })();
    match result {
        Ok(true) => {}
        Ok(false) => tracing::warn!(
            "encrypted auth store: another connection kept old pages in the write-ahead log; retrying on the next open"
        ),
        Err(error) => tracing::warn!(
            ?error,
            "encrypted auth store: removing old plaintext pages failed; retrying on the next open"
        ),
    }
}
/// The `store_meta` marker of an encrypted store, read without writing.
fn read_marker(connection: &Connection) -> Result<Option<Vec<u8>>, Error> {
    let table: Option<i64> = connection
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='store_meta'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if table.is_none() {
        return Ok(None);
    }
    Ok(connection
        .query_row(
            "SELECT value FROM store_meta WHERE name=?1",
            [encryption::META_NAME],
            |r| r.get(0),
        )
        .optional()?)
}
const CREDENTIALS_AAD: (&str, &str, &str) = ("credentials", "", "1");
fn seal_credentials(
    cipher: Option<&StoreCipher>,
    credentials: &Credentials,
) -> Result<Zeroizing<Vec<u8>>, Error> {
    let json = Zeroizing::new(serde_json::to_vec(credentials)?);
    let Some(cipher) = cipher else {
        return Ok(json);
    };
    let (table, category, id) = CREDENTIALS_AAD;
    Ok(Zeroizing::new(
        cipher.seal(&encryption::aad(table, category, id), &json)?,
    ))
}
fn open_credentials(cipher: Option<&StoreCipher>, data: Vec<u8>) -> Result<Credentials, Error> {
    let data = Zeroizing::new(data);
    let json = match cipher {
        Some(cipher) => {
            let (table, category, id) = CREDENTIALS_AAD;
            cipher.open(&encryption::aad(table, category, id), &data)?
        }
        None => data,
    };
    let credentials: Credentials = serde_json::from_slice(&json)?;
    credentials.validate()?;
    Ok(credentials)
}
fn read_credentials(
    connection: &Connection,
    cipher: Option<&StoreCipher>,
) -> Result<Credentials, Error> {
    let data: Vec<u8> =
        connection.query_row("SELECT data FROM credentials WHERE id=1", [], |r| r.get(0))?;
    open_credentials(cipher, data)
}
/// A key as an encrypted store seals it: the real id travels with the value.
#[derive(Serialize)]
struct SealedKeyRef<'a> {
    id: &'a str,
    value: &'a KeyValue,
}
#[derive(Deserialize)]
struct SealedKey {
    id: String,
    value: KeyValue,
}
/// A row's real id and value; for an encrypted store, `stored_id` is the HMAC.
fn open_key(
    cipher: Option<&StoreCipher>,
    category: &str,
    stored_id: &str,
    data: Vec<u8>,
) -> Result<(String, KeyValue), Error> {
    let data = Zeroizing::new(data);
    let Some(cipher) = cipher else {
        return Ok((stored_id.to_owned(), serde_json::from_slice(&data)?));
    };
    let json = cipher.open(&encryption::aad("signal_keys", category, stored_id), &data)?;
    let sealed: SealedKey = serde_json::from_slice(&json)?;
    if cipher.stored_id(category, &sealed.id) != stored_id {
        return Err(Error::Sealed("a record's id does not match its row"));
    }
    Ok((sealed.id, sealed.value))
}
fn stored_id(cipher: Option<&StoreCipher>, category: KeyCategory, id: &str) -> String {
    match cipher {
        Some(cipher) => cipher.stored_id(category.as_str(), id),
        None => id.to_owned(),
    }
}
fn read_key(
    connection: &Connection,
    cipher: Option<&StoreCipher>,
    category: KeyCategory,
    id: &str,
) -> Result<Option<KeyValue>, Error> {
    let stored = stored_id(cipher, category, id);
    let data: Option<Vec<u8>> = connection
        .query_row(
            "SELECT data FROM signal_keys WHERE category=?1 AND id=?2",
            params![category.as_str(), stored],
            |r| r.get(0),
        )
        .optional()?;
    data.map(|data| {
        let (_, value) = open_key(cipher, category.as_str(), &stored, data)?;
        if value.category() != category {
            return Err(Error::CategoryMismatch);
        }
        Ok(value)
    })
    .transpose()
}
fn write_key(
    connection: &Connection,
    cipher: Option<&StoreCipher>,
    mutation: &KeyMutation,
) -> Result<(), Error> {
    let stored = stored_id(cipher, mutation.category, &mutation.id);
    if let Some(value) = &mutation.value {
        if value.category() != mutation.category {
            return Err(Error::CategoryMismatch);
        }
        let data = match cipher {
            Some(cipher) => {
                let json = Zeroizing::new(serde_json::to_vec(&SealedKeyRef {
                    id: &mutation.id,
                    value,
                })?);
                Zeroizing::new(cipher.seal(
                    &encryption::aad("signal_keys", mutation.category.as_str(), &stored),
                    &json,
                )?)
            }
            None => Zeroizing::new(serde_json::to_vec(value)?),
        };
        connection.execute("INSERT INTO signal_keys (category,id,data) VALUES (?1,?2,?3) ON CONFLICT(category,id) DO UPDATE SET data=excluded.data",params![mutation.category.as_str(),stored,data.as_slice()])?;
    } else {
        connection.execute(
            "DELETE FROM signal_keys WHERE category=?1 AND id=?2",
            params![mutation.category.as_str(), stored],
        )?;
    }
    Ok(())
}
/// Encrypt a plaintext store's records in place, inside the opening transaction.
fn encrypt_store(
    connection: &Connection,
    cipher: &StoreCipher,
    credentials: &Credentials,
) -> Result<(), Error> {
    let rows = {
        let mut statement = connection.prepare("SELECT category,id,data FROM signal_keys")?;
        let rows = statement.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Vec<u8>>(2)?,
            ))
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };
    connection.execute("DELETE FROM signal_keys", [])?;
    inbox::encrypt_rows(connection, cipher)?;
    message_secrets::encrypt_rows(connection, cipher)?;
    status_sessions::encrypt_rows(connection, cipher)?;
    for (category, id, data) in rows {
        let value: KeyValue = serde_json::from_slice(&Zeroizing::new(data))?;
        if value.category().as_str() != category {
            return Err(Error::CategoryMismatch);
        }
        write_key(connection, Some(cipher), &KeyMutation::put(id, value))?;
    }
    let data = seal_credentials(Some(cipher), credentials)?;
    connection.execute(
        "UPDATE credentials SET data=?1 WHERE id=1",
        [data.as_slice()],
    )?;
    Ok(())
}

pub struct AuthTransaction<'a> {
    sql: rusqlite::Transaction<'a>,
    cache: BTreeMap<(KeyCategory, String), Option<KeyValue>>,
    cipher: Option<Arc<StoreCipher>>,
}
impl AuthTransaction<'_> {
    pub fn load_credentials(&self) -> Result<Credentials, Error> {
        read_credentials(&self.sql, self.cipher.as_deref())
    }
    pub fn save_credentials(&mut self, credentials: &Credentials) -> Result<(), Error> {
        credentials.validate()?;
        let data = seal_credentials(self.cipher.as_deref(), credentials)?;
        self.sql.execute(
            "UPDATE credentials SET data=?1 WHERE id=1",
            [data.as_slice()],
        )?;
        Ok(())
    }
    pub fn get(
        &mut self,
        category: KeyCategory,
        ids: &[String],
    ) -> Result<BTreeMap<String, KeyValue>, Error> {
        let mut values = BTreeMap::new();
        for id in ids {
            let address = (category, id.clone());
            if !self.cache.contains_key(&address) {
                self.cache.insert(
                    address.clone(),
                    read_key(&self.sql, self.cipher.as_deref(), category, id)?,
                );
            }
            if let Some(Some(value)) = self.cache.get(&address) {
                values.insert(id.clone(), value.clone());
            }
        }
        Ok(values)
    }
    pub fn set(&mut self, mutations: &[KeyMutation]) -> Result<(), Error> {
        for mutation in mutations {
            let address = (mutation.category, mutation.id.clone());
            if mutation.category == KeyCategory::PreKey
                && mutation.value.is_none()
                && !matches!(self.cache.get(&address), Some(Some(_)))
            {
                tracing::warn!("Skipping deletion of non-existent pre-key: {}", mutation.id);
                continue;
            }
            write_key(&self.sql, self.cipher.as_deref(), mutation)?;
            self.cache.insert(address, mutation.value.clone());
        }
        Ok(())
    }
    /// The ids of every stored key of one category, sorted: upstream's
    /// `listIds`. An encrypted store keeps HMACs as row ids, so each row is
    /// opened for its real id, as an export does.
    pub fn key_ids(&self, category: KeyCategory) -> Result<Vec<String>, Error> {
        let mut statement = self
            .sql
            .prepare("SELECT id,data FROM signal_keys WHERE category=?1")?;
        let rows = statement.query_map([category.as_str()], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?))
        })?;
        let mut ids = Vec::new();
        for row in rows {
            let (stored, data) = row?;
            let id = match self.cipher.as_deref() {
                None => stored,
                cipher => open_key(cipher, category.as_str(), &stored, data)?.0,
            };
            ids.push(id);
        }
        ids.sort();
        Ok(ids)
    }
    /// Runs `work` under a savepoint. If it fails, its writes are undone (as a
    /// failed transaction would be) and the rest of this transaction goes on.
    pub fn savepoint<T, E: From<Error> + std::fmt::Debug>(
        &mut self,
        work: impl FnOnce(&mut Self) -> Result<T, E>,
    ) -> Result<T, E> {
        self.sql
            .execute_batch("SAVEPOINT part")
            .map_err(|e| E::from(e.into()))?;
        let cache = self.cache.clone();
        match work(self) {
            Ok(value) => {
                self.sql
                    .execute_batch("RELEASE part")
                    .map_err(|e| E::from(e.into()))?;
                Ok(value)
            }
            Err(error) => {
                tracing::error!(?error, "transaction failed, rolling back");
                self.sql
                    .execute_batch("ROLLBACK TO part; RELEASE part")
                    .map_err(|e| E::from(e.into()))?;
                self.cache = cache;
                Err(error)
            }
        }
    }
    /// Nested work shares this transaction, matching upstream's reused context.
    pub fn transaction<T>(
        &mut self,
        work: impl FnOnce(&mut Self) -> Result<T, Error>,
    ) -> Result<T, Error> {
        work(self)
    }
    /// Advance the upload cursor only after the server acknowledges the batch.
    pub fn mark_prekeys_uploaded(&mut self, last_id: u32) -> Result<(), Error> {
        let mut credentials = self.load_credentials()?;
        let next = last_id.checked_add(1).ok_or(Error::PreKeyRange)?;
        if next > credentials.next_pre_key_id {
            return Err(Error::PreKeyRange);
        }
        credentials.first_unuploaded_pre_key_id = credentials.first_unuploaded_pre_key_id.max(next);
        self.save_credentials(&credentials)
    }
    /// Persist newly allocated prekeys and advance their allocation counter together.
    /// [`Self::allocate_prekeys`] past every key generated so far, so none of
    /// them, which may be in an upload, gets a second reader (upstream master
    /// #3397's retry-receipt key).
    pub fn allocate_fresh_prekeys(&mut self, count: u32) -> Result<super::PreKeyBatch, Error> {
        let mut credentials = self.load_credentials()?;
        credentials.first_unuploaded_pre_key_id = credentials.next_pre_key_id;
        self.save_credentials(&credentials)?;
        self.allocate_prekeys(count)
    }
    /// Upstream master's `startPreKeyUpload` up to the send (#3450, #3397,
    /// 6c0ced8b), in one transaction: an upload is remembered as pending, a
    /// repair leaves IDs behind that the server may know with other keys,
    /// and the keys count as uploaded before they are sent, so an upload
    /// without an answer is followed by one with new keys.
    pub fn prepare_pre_key_upload(
        &mut self,
        count: u32,
        repair: bool,
        now: u64,
        random: impl FnOnce(u32, u32) -> u32,
    ) -> Result<PreparedUpload, Error> {
        let mut credentials = self.load_credentials()?;
        // Keys that an earlier release left unconfirmed count as uploaded,
        // as in WAWebUploadPreKeysJob.
        if credentials.pending_pre_key_upload.is_none() {
            credentials.pending_pre_key_upload = Some(Default::default());
            credentials.first_unuploaded_pre_key_id = credentials.next_pre_key_id;
            self.save_credentials(&credentials)?;
        }
        if repair {
            let first = credentials.first_unuploaded_pre_key_id;
            let next = credentials.next_pre_key_id;
            // A whole waiting batch is sent again; one with a missing key
            // can't be, so the repair starts at a random ID like the others.
            let whole = next.saturating_sub(first) >= count && {
                let ids: Vec<_> = (first..first.saturating_add(count))
                    .map(|id| id.to_string())
                    .collect();
                self.get(KeyCategory::PreKey, &ids)?.len() == ids.len()
            };
            let first = if whole { first } else { next };
            credentials.first_unuploaded_pre_key_id = first;
            if let Some(id) = crate::prekeys::reserve_repair_id(next, first, count, random) {
                credentials.next_pre_key_id = id;
                credentials.first_unuploaded_pre_key_id = id;
            }
            self.save_credentials(&credentials)?;
        }
        let batch = self.allocate_prekeys(count)?;
        let ids: Vec<_> = (batch.first_pre_key_id..=batch.last_pre_key_id)
            .map(|n| n.to_string())
            .collect();
        let keys = self.get(KeyCategory::PreKey, &ids)?;
        let mut credentials = self.load_credentials()?;
        let first_before = credentials.first_unuploaded_pre_key_id;
        let pending_before = credentials.pending_pre_key_upload;
        credentials.first_unuploaded_pre_key_id = first_before.max(
            batch
                .last_pre_key_id
                .checked_add(1)
                .ok_or(Error::PreKeyRange)?,
        );
        credentials.pending_pre_key_upload = Some(crate::prekeys::PendingPreKeyUpload {
            since: pending_before
                .and_then(|p| p.since)
                .filter(|s| *s > 0)
                .or(Some(now)),
            sent_at: Some(now),
        });
        self.save_credentials(&credentials)?;
        Ok(PreparedUpload {
            first_sent: credentials.first_unuploaded_pre_key_id,
            batch,
            keys,
            credentials,
            first_before,
            pending_before,
        })
    }
    /// The server was too busy to look at the keys, so they stay for the
    /// next try: the cursor goes back, unless something moved it since the
    /// send (a retry receipt's key), as that key must never be sent again.
    pub fn revert_pre_key_upload(&mut self, upload: &UploadRevert) -> Result<bool, Error> {
        let mut credentials = self.load_credentials()?;
        if credentials.first_unuploaded_pre_key_id != upload.first_sent {
            return Ok(false);
        }
        credentials.first_unuploaded_pre_key_id = upload.first_before;
        credentials.pending_pre_key_upload = upload.pending_before;
        self.save_credentials(&credentials)?;
        Ok(true)
    }
    /// The server confirmed an upload: nothing is pending any more, and a
    /// repair of the keys that are current now is done.
    pub fn confirm_pre_key_upload(
        &mut self,
        repaired_signed_key: Option<u32>,
        now: u64,
    ) -> Result<(), Error> {
        let mut credentials = self.load_credentials()?;
        credentials.pending_pre_key_upload = None;
        if repaired_signed_key == Some(credentials.signed_pre_key.key_id) {
            credentials.last_pre_key_repair_timestamp = Some(now);
        }
        self.save_credentials(&credentials)
    }
    pub fn allocate_prekeys(&mut self, count: u32) -> Result<super::PreKeyBatch, Error> {
        let mut credentials = self.load_credentials()?;
        // Upstream master #3413: a key of the unconfirmed range that is gone
        // was either never saved or sent, used and its upload's answer lost.
        // Both look the same here, and an ID that was sent must not get
        // another key, so the whole range is left behind.
        let reused_end = credentials.next_pre_key_id.min(
            credentials
                .first_unuploaded_pre_key_id
                .saturating_add(count),
        );
        if credentials.first_unuploaded_pre_key_id < reused_end {
            let ids: Vec<_> = (credentials.first_unuploaded_pre_key_id..reused_end)
                .map(|id| id.to_string())
                .collect();
            if self.get(KeyCategory::PreKey, &ids)?.len() != ids.len() {
                credentials.first_unuploaded_pre_key_id = credentials.next_pre_key_id;
            }
        }
        let mut batch = credentials.generate_or_get_prekeys(count)?;
        // Upstream master 7f8398f0 and 80b14e4c: a saved key is never
        // replaced, as a session may have started with it. If new IDs are
        // taken, these credentials are older than the keys, so the batch
        // continues after every saved key, a whole batch of reads at a time.
        let new_ids: Vec<_> = batch.new_pre_keys.keys().map(u32::to_string).collect();
        let taken = self.get(KeyCategory::PreKey, &new_ids)?;
        if let Some(newest) = taken.keys().filter_map(|id| id.parse::<u32>().ok()).max() {
            let mut next = newest.checked_add(1).ok_or(Error::PreKeyRange)?;
            loop {
                let ids: Vec<_> = (next..next
                    .saturating_add(crate::defaults::INITIAL_PREKEY_COUNT))
                    .map(|id| id.to_string())
                    .collect();
                let saved = self.get(KeyCategory::PreKey, &ids)?;
                match saved.keys().filter_map(|id| id.parse::<u32>().ok()).max() {
                    Some(newest) => next = newest.checked_add(1).ok_or(Error::PreKeyRange)?,
                    None => break,
                }
            }
            credentials.next_pre_key_id = next;
            credentials.first_unuploaded_pre_key_id = next;
            batch = credentials.generate_or_get_prekeys(count)?;
        }
        // New keys on the server have to be compared with the saved ones again.
        credentials.last_pre_key_match = None;
        let mutations: Vec<_> = batch
            .new_pre_keys
            .iter()
            .map(|(id, pair)| KeyMutation::put(id.to_string(), KeyValue::PreKey(pair.clone())))
            .collect();
        self.set(&mutations)?;
        credentials.next_pre_key_id = credentials.next_pre_key_id.max(
            batch
                .last_pre_key_id
                .checked_add(1)
                .ok_or(Error::PreKeyRange)?,
        );
        self.save_credentials(&credentials)?;
        Ok(batch)
    }
}
impl KeyStore for SqliteAuthStore {
    fn get(
        &self,
        category: KeyCategory,
        ids: &[String],
    ) -> Result<BTreeMap<String, KeyValue>, Error> {
        let connection = self.connection.lock().map_err(|_| Error::Poisoned)?;
        let mut result = BTreeMap::new();
        for id in ids {
            if let Some(value) = read_key(&connection, self.cipher.as_deref(), category, id)? {
                result.insert(id.clone(), value);
            }
        }
        Ok(result)
    }
    fn set(&self, mutations: &[KeyMutation]) -> Result<(), Error> {
        self.transaction(|tx| {
            let ids: Vec<_> = mutations
                .iter()
                .filter(|m| m.category == KeyCategory::PreKey && m.value.is_none())
                .map(|m| m.id.clone())
                .collect();
            tx.get(KeyCategory::PreKey, &ids)?;
            tx.set(mutations)
        })
    }
    fn clear(&self) -> Result<(), Error> {
        self.transaction(|tx| {
            tx.sql.execute("DELETE FROM signal_keys", [])?;
            tx.sql.execute("DELETE FROM inbox", [])?;
            tx.sql.execute("DELETE FROM message_secrets", [])?;
            tx.sql.execute("DELETE FROM status_sessions", [])?;
            Ok(())
        })?;
        if let Ok(mut delivered) = self.delivered.lock() {
            delivered.clear();
        }
        if let Ok(mut recent) = self.recent_secrets.lock() {
            recent.clear();
        }
        Ok(())
    }
}

struct CacheEntry {
    value: Option<KeyValue>,
    expires: Instant,
}
/// Bounded TTL cache for an exclusively-owned key store. External writers require
/// explicit invalidation; backend failures never publish uncommitted cache data.
pub struct CachedKeyStore<S> {
    store: S,
    cache: Mutex<BTreeMap<(KeyCategory, String), CacheEntry>>,
    ttl: Duration,
    capacity: usize,
}
impl<S: KeyStore> CachedKeyStore<S> {
    pub fn new(store: S, ttl: Duration, capacity: usize) -> Self {
        Self {
            store,
            cache: Mutex::new(BTreeMap::new()),
            ttl,
            capacity,
        }
    }
    pub fn invalidate(&self) -> Result<(), Error> {
        self.cache.lock().map_err(|_| Error::Poisoned)?.clear();
        Ok(())
    }
    fn trim(&self, cache: &mut BTreeMap<(KeyCategory, String), CacheEntry>) {
        cache.retain(|_, entry| entry.expires > Instant::now());
        while cache.len() > self.capacity {
            let key = cache
                .iter()
                .min_by_key(|(_, e)| e.expires)
                .map(|(key, _)| key.clone());
            if let Some(key) = key {
                cache.remove(&key);
            }
        }
    }
}
impl<S: KeyStore> KeyStore for CachedKeyStore<S> {
    fn get(
        &self,
        category: KeyCategory,
        ids: &[String],
    ) -> Result<BTreeMap<String, KeyValue>, Error> {
        let mut cache = self.cache.lock().map_err(|_| Error::Poisoned)?;
        self.trim(&mut cache);
        let missing: Vec<_> = ids
            .iter()
            .filter(|id| !cache.contains_key(&(category, (*id).clone())))
            .cloned()
            .collect();
        let fetched = self.store.get(category, &missing)?;
        let mut result = BTreeMap::new();
        for id in ids {
            let value = cache
                .get(&(category, id.clone()))
                .map(|e| e.value.clone())
                .unwrap_or_else(|| fetched.get(id).cloned());
            if let Some(value) = &value {
                result.insert(id.clone(), value.clone());
            }
            cache.entry((category, id.clone())).or_insert(CacheEntry {
                value,
                expires: Instant::now() + self.ttl,
            });
        }
        self.trim(&mut cache);
        Ok(result)
    }
    fn set(&self, mutations: &[KeyMutation]) -> Result<(), Error> {
        let mut cache = self.cache.lock().map_err(|_| Error::Poisoned)?;
        self.store.set(mutations)?;
        for m in mutations {
            cache.insert(
                (m.category, m.id.clone()),
                CacheEntry {
                    value: m.value.clone(),
                    expires: Instant::now() + self.ttl,
                },
            );
        }
        self.trim(&mut cache);
        Ok(())
    }
    fn clear(&self) -> Result<(), Error> {
        let mut cache = self.cache.lock().map_err(|_| Error::Poisoned)?;
        self.store.clear()?;
        cache.clear();
        Ok(())
    }
}

/// An upload made by [`AuthTransaction::prepare_pre_key_upload`].
#[derive(Debug)]
pub struct PreparedUpload {
    pub batch: super::PreKeyBatch,
    pub keys: BTreeMap<String, KeyValue>,
    pub credentials: super::Credentials,
    pub first_before: u32,
    pub pending_before: Option<crate::prekeys::PendingPreKeyUpload>,
    pub first_sent: u32,
}
impl PreparedUpload {
    pub fn revert(&self) -> UploadRevert {
        UploadRevert {
            first_before: self.first_before,
            pending_before: self.pending_before,
            first_sent: self.first_sent,
        }
    }
}
/// What a busy server's answer puts back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UploadRevert {
    pub first_before: u32,
    pub pending_before: Option<crate::prekeys::PendingPreKeyUpload>,
    pub first_sent: u32,
}
/// Switches the file to WAL. While another process or connection does the same
/// to a new file, SQLite reports it as locked at once, without waiting for
/// `busy_timeout`, so the switch is retried for a while (upstream master #3427,
/// `enableWal`: every 20 ms for up to 5 s).
fn enable_wal(connection: &Connection) -> Result<(), rusqlite::Error> {
    const RETRY: Duration = Duration::from_millis(20);
    const MAX_WAIT: Duration = Duration::from_secs(5);
    let deadline = std::time::Instant::now() + MAX_WAIT;
    loop {
        match connection.pragma_update(None, "journal_mode", "WAL") {
            Err(rusqlite::Error::SqliteFailure(e, _))
                if matches!(
                    e.code,
                    rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                ) && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(RETRY);
            }
            other => return other,
        }
    }
}
