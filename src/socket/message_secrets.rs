//! The message-secret store on the socket (upstream's `messageSecretStore`,
//! always on): secrets of messages we send, receive and sync are kept, and
//! dropped when a message is revoked or deleted, or its chat cleared. Nothing
//! is emitted. Every call runs on a blocking thread, is awaited, and never
//! fails: the store logs its own errors.
use super::Socket;
use crate::{app_state::ChatMutation, messages::secrets, proto};

/// Store work, given our PN user id, our LID and the LID/PN alternates.
type Work =
    Box<dyn FnOnce(&secrets::Store, Option<&str>, Option<&str>, secrets::Alternate<'_>) + Send>;

/// Store work running on a blocking thread, to be awaited. Plain functions
/// hand it out rather than async ones, so the send and receive paths, whose
/// futures are large and nest deep, gain no poll frames of their own.
#[must_use]
pub(super) struct Pending(Option<tokio::task::JoinHandle<()>>);
impl std::future::Future for Pending {
    type Output = ();
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        let Some(handle) = self.0.as_mut() else {
            return std::task::Poll::Ready(());
        };
        std::pin::Pin::new(handle).poll(cx).map(|result| {
            if result.is_err() {
                tracing::warn!("message secrets: the store task failed");
            }
        })
    }
}

impl Socket {
    /// Run store work on a blocking thread, with our ids from the stored
    /// credentials and the LID/PN alternates the mapping has stored. Unlike
    /// upstream's `getLIDForPN`, which may ask USync, only stored mappings
    /// are used, so no store call waits on the network.
    fn with_secrets(&self, work: Option<Work>) -> Pending {
        let Some(work) = work else {
            return Pending(None);
        };
        let auth = self.inner.store.clone();
        let mapping = self.inner.decryptor.direct.lid_mapping().clone();
        Pending(Some(tokio::task::spawn_blocking(move || {
            let (me, lid) = match auth.load_credentials() {
                Ok(credentials) => credentials
                    .me
                    .as_ref()
                    .map(|me| {
                        (
                            Some(me.id.clone()),
                            me.lid.clone().filter(|l| !l.is_empty()),
                        )
                    })
                    .unwrap_or_default(),
                Err(error) => {
                    tracing::warn!(?error, "message secrets: could not read the credentials");
                    (None, None)
                }
            };
            let alternate = |jid: &str| stored_alternate(&mapping, jid);
            work(
                &secrets::Store::new(auth),
                me.as_deref(),
                lid.as_deref(),
                &alternate,
            );
        })))
    }
    /// Keep the secret of a received, synced or revealed message.
    pub(super) fn remember_secret(&self, message: &proto::WebMessageInfo) -> Pending {
        self.with_secrets(Some(remember_work(message)))
    }
    /// Keep the secrets of imported group history messages.
    pub(super) fn remember_secrets(&self, messages: &[proto::WebMessageInfo]) -> Pending {
        let messages = messages.to_vec();
        self.with_secrets(Some(Box::new(move |store, me, _, _| {
            store.remember_messages(&messages, me)
        })))
    }
    /// Keep the secret of a message we are about to send.
    pub(super) fn remember_sent_secret(
        &self,
        destination: &str,
        id: &str,
        message: &proto::Message,
    ) -> Pending {
        self.with_secrets(Some(sent_work(destination, id, message)))
    }
    /// Drop the secret of a message we revoked (the key from our side).
    pub(super) fn forget_secret(&self, key: proto::MessageKey) -> Pending {
        self.with_secrets(Some(Box::new(move |store, me, _, alternate| {
            store.forget(&[key], me, alternate)
        })))
    }
    /// A received REVOKE or MESSAGE_UNSCHEDULE drops the target's secret,
    /// keyed from our side (an admin revoke names the target's sender).
    pub(super) fn forget_revoked_secret(&self, message: &proto::WebMessageInfo) -> Pending {
        self.with_secrets(revoked_work(message))
    }
    /// App-state mutations that delete messages drop their secrets; others,
    /// and REMOVEs, are not sent to the blocking thread at all.
    pub(super) fn apply_secret_sync_actions(&self, mutations: &[&ChatMutation]) -> Pending {
        self.with_secrets(sync_work(mutations))
    }
}

/// The PN of a plain `@lid` user or the LID of a plain `@s.whatsapp.net`
/// one, as the mapping has stored it.
pub(super) fn stored_alternate(
    mapping: &crate::signal::mapping::Store,
    jid: &str,
) -> Option<String> {
    if jid.ends_with("@lid") {
        return mapping.get_pn_for_lid(jid).ok().flatten();
    }
    let user = jid.strip_suffix("@s.whatsapp.net")?;
    let lid = mapping
        .stored_lid_users(&[user.to_owned()])
        .ok()?
        .remove(user)?;
    Some(format!("{lid}@lid"))
}

// The work is built in plain functions, so the large messages it copies
// never sit in the callers' futures or poll frames.
#[inline(never)]
fn remember_work(message: &proto::WebMessageInfo) -> Work {
    let message = Box::new(message.clone());
    Box::new(move |store, me, _, _| store.remember_messages([message.as_ref()], me))
}
#[inline(never)]
fn sent_work(destination: &str, id: &str, message: &proto::Message) -> Work {
    let key = proto::MessageKey {
        remote_jid: Some(destination.to_owned()),
        from_me: Some(true),
        id: Some(id.to_owned()),
        participant: None,
    };
    let message = Box::new(message.clone());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    Box::new(move |store, me, _, _| store.remember(&key, Some(&message), Some(now), None, me))
}
#[inline(never)]
fn revoked_work(message: &proto::WebMessageInfo) -> Option<Work> {
    use proto::message::protocol_message::Type;
    let protocol = crate::relay::normalize(message.message.as_ref())
        .and_then(|m| m.protocol_message.as_deref())
        .filter(|p| {
            matches!(
                p.r#type.and_then(|t| Type::try_from(t).ok()),
                Some(Type::Revoke | Type::MessageUnschedule)
            )
        })?;
    let target = protocol
        .key
        .clone()
        .filter(|k| k.id.as_deref().is_some_and(|id| !id.is_empty()))?;
    let revoke = message.key.clone()?;
    Some(Box::new(move |store, me, lid, alternate| {
        let key = secrets::revoked_key(&revoke, &target, me, lid);
        store.forget(&[key], me, alternate)
    }))
}
#[inline(never)]
fn sync_work(mutations: &[&ChatMutation]) -> Option<Work> {
    let relevant: Vec<ChatMutation> = mutations
        .iter()
        .filter(|m| deletes_messages(m))
        .map(|m| (*m).clone())
        .collect();
    if relevant.is_empty() {
        return None;
    }
    Some(Box::new(move |store, me, _, alternate| {
        for mutation in &relevant {
            store.apply_sync_action(mutation, me, alternate);
        }
    }))
}

/// Whether `Store::apply_sync_action` may act on a mutation.
fn deletes_messages(mutation: &ChatMutation) -> bool {
    if mutation.operation == proto::syncd_mutation::SyncdOperation::Remove as i32 {
        return false;
    }
    let kind = mutation.index.get(0).and_then(|v| v.as_str());
    let action = mutation.sync_action.value.as_ref();
    matches!(
        kind,
        Some("deleteMessageForMe" | "clearChat" | "deleteChat")
    ) || action.is_some_and(|a| {
        a.delete_message_for_me_action.is_some()
            || a.clear_chat_action.is_some()
            || a.delete_chat_action.is_some()
    })
}
