//! Received add-ons that use a parent's message secret, decrypted and
//! emitted as upstream 7.3.1's `processMessageAddon` does
//! (`Config::decrypt_addons`).
//!
//! The decryption ([`addon::decrypt`]) is synchronous and runs on a blocking
//! thread, since its store and LID/PN lookups block. Its lookups of the app's
//! parent go back to this task: the blocking thread sends the key and waits
//! for the answer, while this task awaits `get_message` itself. So the app is
//! asked lazily and in upstream's order (never when the store has the
//! parent), its future runs on the caller's runtime as every other
//! `get_message` call does, and no runtime thread ever blocks on it, which a
//! `Handle::block_on` on a current-thread runtime could not promise. A side
//! that goes away reads as a miss on the other.
use super::{Error, Event, Socket};
use crate::{
    auth::Credentials,
    messages::{
        EnvelopeMetadata,
        addon::{self, Emission},
        own, secrets,
    },
    proto,
};
use std::{future::Future, pin::Pin};
use tokio::sync::{mpsc, oneshot};

type AppRequest = (proto::MessageKey, oneshot::Sender<Option<proto::Message>>);

/// The socket's lookups, on the blocking thread.
struct Lookups {
    store: secrets::Store,
    mapping: crate::signal::mapping::Store,
    me: Option<String>,
    now_s: u64,
    app: mpsc::Sender<AppRequest>,
}
impl addon::Lookups for Lookups {
    fn stored_parent(&self, key: &proto::MessageKey) -> Option<addon::Parent> {
        self.store
            .get(key, self.me.as_deref(), self.now_s)
            .map(addon::Parent::from)
    }
    fn app_parent(&self, key: &proto::MessageKey) -> Option<addon::Parent> {
        let (reply, answer) = oneshot::channel();
        self.app.blocking_send((key.clone(), reply)).ok()?;
        answer
            .blocking_recv()
            .ok()
            .flatten()
            .map(|message| addon::Parent::from_message(&message))
    }
    fn alternate(&self, plain: &str) -> Option<String> {
        super::message_secrets::stored_alternate(&self.mapping, plain)
    }
}

impl addon::Emission {
    /// The socket event of an emission (`None` for the two that emit
    /// nothing). A comment is upserted as `kind`, with the envelope's receive
    /// properties and no durable-inbox receipt: the envelope's upsert has it.
    pub fn into_event(
        self,
        kind: own::UpsertKind,
        metadata: Option<&EnvelopeMetadata>,
    ) -> Option<Event> {
        Some(match self {
            Emission::Update(update) => Event::MessageUpdates(vec![*update]),
            Emission::Reaction(reaction) => Event::MessageReactions(vec![*reaction]),
            Emission::Comment(comment) => Event::MessagesUpserted(own::Upsert {
                messages: vec![*comment],
                kind,
                request_id: None,
                metadata: metadata
                    .cloned()
                    .map(|mut m| {
                        // The decrypted comment is a protobufjs message.
                        m.plain_context_info = false;
                        m
                    })
                    .into_iter()
                    .collect(),
                metadata_indices: vec![],
                runtime_fields: vec![],
                receipt: Default::default(),
            }),
            Emission::EditWithoutMessage | Emission::Unmapped => return None,
        })
    }
}

/// What the blocking thread needs, owned.
struct Work {
    message: proto::WebMessageInfo,
    participant_alt: Option<String>,
    remote_jid_alt: Option<String>,
    me: String,
    lid: Option<String>,
}
#[inline(never)]
fn work(
    message: &proto::WebMessageInfo,
    metadata: Option<&EnvelopeMetadata>,
    credentials: &Credentials,
) -> Result<Box<Work>, Error> {
    let key_metadata = metadata.map(|m| &m.key_metadata);
    Ok(Box::new(Work {
        message: message.clone(),
        participant_alt: key_metadata.and_then(|m| m.participant_alt.clone()),
        remote_jid_alt: key_metadata.and_then(|m| m.remote_jid_alt.clone()),
        me: credentials.me_id()?.to_owned(),
        lid: credentials
            .me
            .as_ref()
            .and_then(|m| m.lid.clone())
            .filter(|l| !l.is_empty()),
    }))
}

impl Socket {
    /// Upstream's `processMessageAddon`, for a message that takes the add-on
    /// branch. Failures are logged (at debug when the parent or its secret is
    /// missing, else at warn) and emit nothing.
    pub(super) fn process_message_addon<'a>(
        &'a self,
        message: &'a proto::WebMessageInfo,
        metadata: Option<&'a EnvelopeMetadata>,
        credentials: &'a Credentials,
        kind: own::UpsertKind,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let work = work(message, metadata, credentials)?;
            let result = self.decrypt_addon(work).await;
            let key = message.key.as_ref();
            let decrypted = match result {
                Ok(decrypted) => decrypted,
                Err(failure) => {
                    if failure.reason.is_expected() {
                        tracing::debug!(?key, kind = ?failure.kind.map(addon::Kind::as_str), reason = failure.reason.as_str(), target_key = ?failure.target_key, "could not decrypt message addon");
                    } else {
                        tracing::warn!(?key, kind = ?failure.kind.map(addon::Kind::as_str), reason = failure.reason.as_str(), target_key = ?failure.target_key, "could not decrypt message addon");
                    }
                    return Ok(());
                }
            };
            let addon_kind = decrypted.kind;
            let emission = addon::emission(message, metadata.map(|m| &m.key_metadata), decrypted);
            match &emission {
                Emission::EditWithoutMessage => {
                    tracing::warn!(
                        ?key,
                        kind = addon_kind.as_str(),
                        "decrypted edit carries no edited message"
                    );
                }
                Emission::Unmapped => {
                    tracing::debug!(
                        ?key,
                        kind = addon_kind.as_str(),
                        "decrypted message addon has no event mapping"
                    );
                }
                // A comment's own secret is inside the encrypted payload, so
                // the envelope did not carry it.
                Emission::Comment(comment) => self.remember_secret(comment).await,
                Emission::Update(_) | Emission::Reaction(_) => {}
            }
            if let Some(event) = emission.into_event(kind, metadata) {
                self.inner.events.send(event)?;
            }
            Ok(())
        })
    }

    /// Run the decryption on a blocking thread, answering its app lookups
    /// here (see the module docs).
    async fn decrypt_addon(&self, work: Box<Work>) -> Result<addon::Decrypted, addon::Failure> {
        let (app, mut requests) = mpsc::channel::<AppRequest>(1);
        let lookups = Lookups {
            store: secrets::Store::new(self.inner.store.clone()),
            mapping: self.inner.decryptor.direct.lid_mapping().clone(),
            me: Some(work.me.clone()),
            now_s: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
            app,
        };
        let mut task = tokio::task::spawn_blocking(move || {
            let key = work.message.key.clone().unwrap_or_default();
            let input = addon::Input {
                key: &key,
                participant_alt: work.participant_alt.as_deref(),
                remote_jid_alt: work.remote_jid_alt.as_deref(),
                message: work.message.message.as_ref(),
                message_timestamp: work.message.message_timestamp,
            };
            let me = addon::Me {
                id: &work.me,
                lid: work.lid.as_deref(),
            };
            addon::decrypt(&input, me, &lookups)
        });
        let failed = || addon::Failure {
            reason: addon::Reason::NotAddon,
            kind: None,
            target_key: None,
        };
        loop {
            tokio::select! {
                result = &mut task => return result.map_err(|_| {
                    tracing::warn!("message addon: the decryption task failed");
                    failed()
                })?,
                Some((key, reply)) = requests.recv() => {
                    let found = match self.inner.get_message.get(key.clone()).await {
                        Ok(found) => found,
                        Err(error) => {
                            // Upstream's makeAddonParentLookup: a failing lookup is a miss.
                            tracing::warn!(?error, ?key, "addon: parent lookup failed");
                            None
                        }
                    };
                    let _ = reply.send(found);
                }
            }
        }
    }
}
