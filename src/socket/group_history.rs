//! Received group history bundles (upstream 7.3.1's `importGroupHistoryBundle`
//! and `maybeAutoImportGroupHistory` in `Socket/messages-recv.ts`, #3033):
//! download, decode and emit a bundle's messages as `messaging-history.set`,
//! on demand or, with `Config::auto_import_group_history`, after the bundle's
//! own `messages.upsert`.
use super::{Error, Event, Socket};
use crate::{group_history as gh, history, media, proto};
use sha2::Digest as _;
use tokio::io::AsyncReadExt as _;

/// Bundles being imported or imported automatically by this socket, so a
/// redelivered bundle is not imported twice (upstream's LRU of 256). Each
/// attempt has its own marker, so a failing attempt never unmarks a newer one.
#[derive(Default)]
pub(super) struct Imports {
    attempts: indexmap::IndexMap<String, u64>,
    next: u64,
}
const IMPORTS_MAX: usize = 256;
impl Imports {
    /// Mark `key` unless it is marked; the attempt's marker when it was not.
    fn start(&mut self, key: &str) -> Option<u64> {
        if self.attempts.contains_key(key) {
            return None;
        }
        self.next += 1;
        self.attempts.insert(key.to_owned(), self.next);
        while self.attempts.len() > IMPORTS_MAX {
            self.attempts.shift_remove_index(0);
        }
        Some(self.next)
    }
    /// Unmark `key` if `attempt` still holds it, so a redelivery can retry.
    fn fail(&mut self, key: &str, attempt: u64) {
        if self.attempts.get(key) == Some(&attempt) {
            self.attempts.shift_remove(key);
        }
    }
}

fn bundle_of(message: &proto::WebMessageInfo) -> Option<&proto::message::MessageHistoryBundle> {
    crate::relay::normalize(message.message.as_ref())?
        .message_history_bundle
        .as_deref()
}
fn now_s() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

impl Socket {
    /// Download a received group history bundle, decode it and emit its
    /// messages as `messaging-history.set` (`{chats: [], contacts: [],
    /// messages}`; nothing when it holds none), each with
    /// `groupHistoryIndividualMessageInfo.bundleMessageKey` set to the
    /// bundle's key; returns them. Upstream's `importGroupHistoryBundle`
    /// (WAWebGroupHistoryUtils.isValidHistoryBundleToProcess): the bundle must
    /// come from someone else in a group (400), list us among its receivers
    /// (403) and be at most 14 days old (410); an invalid bundle is a 400, one
    /// past the size limits a 413. Their secrets are kept, since imported
    /// messages skip the receive path. Works whatever the config says.
    pub async fn import_group_history_bundle(
        &self,
        message: &proto::WebMessageInfo,
    ) -> Result<Vec<proto::WebMessageInfo>, Error> {
        let bundle = bundle_of(message)
            .ok_or_else(|| gh::Error::Invalid("message is not a group history bundle".into()))?;
        let key = message.key.clone().unwrap_or_default();
        let group = key
            .remote_jid
            .clone()
            .filter(|jid| jid.ends_with("@g.us") && key.from_me != Some(true))
            .ok_or_else(|| {
                gh::Error::Invalid(
                    "only bundles received from others in a group can be imported".into(),
                )
            })?;
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let me = credentials.me_id()?.to_owned();
        let lid = credentials.me.as_ref().and_then(|me| me.lid.clone());
        if !gh::is_receiver(
            bundle.message_history_metadata.as_ref(),
            &[Some(&me), lid.as_deref()],
        ) {
            return Err(gh::Error::Forbidden("this bundle is not addressed to me").into());
        }
        // WAWebGroupHistoryUtils.isGroupHistoryBundleExpired: a bundle without
        // a time counts as expired.
        let now = now_s();
        let sent_at = message.message_timestamp.unwrap_or(0);
        if sent_at == 0 || sent_at.saturating_add(gh::BUNDLE_TIME_LIMIT_SECONDS) < now {
            return Err(gh::Error::Expired("group history bundle expired").into());
        }
        let history = self.download_group_history(bundle).await?;
        let participant = message.participant.clone();
        let messages = tokio::task::spawn_blocking(move || {
            gh::process(
                &key,
                participant.as_deref(),
                history,
                &me,
                lid.as_deref(),
                now,
            )
        })
        .await
        .map_err(|_| Error::Task)??;
        self.remember_secrets(&messages).await;
        tracing::info!(
            bundle = ?message.key.as_ref().and_then(|k| k.id.as_deref()),
            group,
            count = messages.len(),
            "imported group history bundle"
        );
        if !messages.is_empty() {
            let _ = self
                .inner
                .events
                .send(Event::MessagingHistorySet(history::Set {
                    data: history::Processed {
                        chats: vec![],
                        contacts: vec![],
                        messages: messages.clone(),
                        message_metadata: vec![],
                        message_runtime_fields: vec![],
                        lid_pn_mappings: vec![],
                        past_participants: vec![],
                        sync_type: 0,
                        progress: None,
                        nct_salt: None,
                    },
                    is_latest: None,
                    chunk_order: None,
                    peer_data_request_session_id: None,
                    buffered: false,
                    group_history: true,
                }));
        }
        Ok(messages)
    }
    /// Upstream's `downloadGroupHistoryBundle`: validate, download the
    /// `group-history` media (at most 16 MiB), check its SHA-256, inflate and
    /// decode.
    async fn download_group_history(
        &self,
        bundle: &proto::message::MessageHistoryBundle,
    ) -> Result<gh::GroupHistory, Error> {
        gh::validate_bundle(bundle)?;
        let client = self
            .inner
            .media_http
            .get_or_try_init(|| async { media::HttpClient::new() })
            .await?
            .clone();
        let host = (self.media_host_source())();
        let url = media::download_url(bundle.direct_path.as_deref(), None, host.as_deref())?;
        let keys = media::Keys::derive(
            bundle.media_key.as_deref().unwrap_or_default(),
            media::MediaType::GroupHistory,
        )?;
        let (output, mut input) = tokio::io::duplex(64 * 1024);
        let download =
            client.download_to(&url, keys, Default::default(), Default::default(), output);
        let read = async move {
            let mut compressed = vec![];
            let mut chunk = vec![0; 64 * 1024];
            loop {
                let n = input.read(&mut chunk).await.map_err(media::Error::from)?;
                if n == 0 {
                    return Ok::<_, Error>(compressed);
                }
                if (compressed.len() + n) as u64 > gh::MAX_DOWNLOAD_BYTES {
                    return Err(gh::Error::TooLarge(
                        "group history bundle exceeds the download size limit",
                    )
                    .into());
                }
                compressed.extend_from_slice(&chunk[..n]);
            }
        };
        let (_, compressed) =
            tokio::try_join!(async { download.await.map_err(Error::from) }, read)?;
        if bundle.file_sha256.as_deref() != Some(sha2::Sha256::digest(&compressed).as_slice()) {
            return Err(
                gh::Error::Invalid("group history bundle fileSha256 mismatch".into()).into(),
            );
        }
        Ok(tokio::task::spawn_blocking(move || {
            gh::decompress(&compressed, gh::MAX_INFLATED_BYTES).and_then(|b| gh::decode(&b))
        })
        .await
        .map_err(|_| Error::Task)??)
    }
    /// Upstream's `maybeAutoImportGroupHistory`, after a received message's
    /// upsert: with `Config::auto_import_group_history`, a bundle from someone
    /// else that lists us is imported on its own task, once per chat and id;
    /// a failed import is logged and may be retried by a redelivery.
    pub(super) fn maybe_auto_import_group_history(
        &self,
        message: &proto::WebMessageInfo,
        me: &str,
        lid: Option<&str>,
    ) {
        if !self.inner.auto_import_group_history {
            return;
        }
        let Some(bundle) = bundle_of(message) else {
            return;
        };
        let key = message.key.as_ref();
        let id = key
            .and_then(|k| k.id.as_deref())
            .filter(|id| !id.is_empty());
        let (Some(id), false) = (id, key.and_then(|k| k.from_me) == Some(true)) else {
            return;
        };
        if !gh::is_receiver(bundle.message_history_metadata.as_ref(), &[Some(me), lid]) {
            return;
        }
        let remote = key.and_then(|k| k.remote_jid.as_deref()).unwrap_or("");
        let dedupe = format!("{remote}:{id}");
        let Some(attempt) = self
            .inner
            .group_history_imports
            .lock()
            .expect("group history imports mutex")
            .start(&dedupe)
        else {
            return;
        };
        let socket = self.clone();
        let message = message.clone();
        let id = id.to_owned();
        super::supervisor::detach("group history import", async move {
            if let Err(error) = socket.import_group_history_bundle(&message).await {
                socket
                    .inner
                    .group_history_imports
                    .lock()
                    .expect("group history imports mutex")
                    .fail(&dedupe, attempt);
                tracing::error!(
                    op = "autoImportGroupHistory",
                    msg_id = id,
                    ?error,
                    "runDetached: detached work rejected"
                );
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn imports_are_marked_once_bounded_and_unmarked_only_by_their_attempt() {
        let mut imports = Imports::default();
        let first = imports.start("g:A").unwrap();
        assert_eq!(imports.start("g:A"), None);
        imports.fail("g:A", first + 1);
        assert_eq!(imports.start("g:A"), None);
        imports.fail("g:A", first);
        let second = imports.start("g:A").unwrap();
        assert_ne!(first, second);
        for i in 0..IMPORTS_MAX {
            imports.start(&format!("g:{i}")).unwrap();
        }
        assert_eq!(imports.attempts.len(), IMPORTS_MAX);
        // the oldest went first
        assert!(imports.start("g:A").is_some());
        assert_eq!(imports.start("g:255"), None);
    }
}
