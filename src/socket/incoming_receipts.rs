use super::{Error, Event, RelayOptions, Socket, load_credentials};
use crate::{
    binary::BinaryNode,
    proto, receipts, relay,
    signal::{self, wire},
};
impl Socket {
    /// Handle status/user updates and retry resends, then acknowledge even on resend errors.
    pub async fn handle_receipt(&self, node: &BinaryNode) -> Result<(), Error> {
        let _serial = self.inner.receipt_lock.lock().await;
        let result = self.receipt_work(node).await;
        if let Err(error) = self.send_message_ack(node, None).await {
            tracing::error!(?error, "failed to ack receipt");
        }
        result
    }
    async fn receipt_work(&self, node: &BinaryNode) -> Result<(), Error> {
        let c = load_credentials(self.inner.store.clone()).await?;
        let mut parsed = receipts::incoming(
            node,
            c.me_id()?,
            c.me.as_ref().and_then(|c| c.lid.as_deref()),
        )?;
        // Upstream 7.2.4: group receipts carry the reader's username
        // (WAWebHandleMsgReceiptParser).
        self.learn_usernames([crate::username::Update::new(
            node.attrs.get("participant").map(String::as_str),
            node.attrs.get("participant_username").map(String::as_str),
        )]);
        if !parsed.usernames.is_empty() {
            self.learn_usernames(std::mem::take(&mut parsed.usernames));
        }
        if !parsed.messages.is_empty() {
            let _ = self
                .inner
                .events
                .send(Event::MessagesUpdated(parsed.messages));
        }
        if !parsed.users.is_empty() {
            let _ = self
                .inner
                .events
                .send(Event::MessageReceiptsUpdated(parsed.users));
        }
        if parsed.retry {
            crate::metrics::count("baileys_retry_receipts_total", &[("direction", "received")]);
            parsed.key.participant = parsed
                .key
                .participant
                .filter(|s| !s.is_empty())
                .or_else(|| node.attrs.get("from").cloned());
            // Upstream 7.2.1 (#3084): each id of the receipt has its own
            // budget, checked and charged once here. In 7.0.2 the first id's
            // budget gated the receipt and the first id was charged twice.
            if node.child("retry").is_none() {
                tracing::warn!(key_id = ?parsed.key.id, "recv retry receipt missing <retry> node");
            } else if parsed.key.from_me != Some(true) {
                tracing::info!(key_id = ?parsed.key.id, "recv retry for not fromMe message");
            } else if let Some(participant) = parsed.key.participant.clone() {
                // Upstream master #3651: the chat, for lookups and the resend,
                // is the one without the device that asked, and a hosted
                // domain's plain chat (WAWebRetryRequestChatResolution).
                if let Some(remote) = parsed.key.remote_jid.as_mut() {
                    *remote = retry_chat_jid(remote);
                }
                let accepted = self.accept_retry_ids(&parsed.ids, &participant, node).await;
                if accepted.is_empty() {
                    tracing::info!(
                        key_id = ?parsed.key.id,
                        participant,
                        "will not send message again, as sent too many times"
                    );
                } else if let Err(error) =
                    self.send_messages_again(&parsed.key, &accepted, node).await
                {
                    tracing::error!(
                        ?error,
                        key_id = ?parsed.key.id,
                        ids = ?parsed.ids,
                        "error in sending message again"
                    );
                }
            }
        }
        Ok(())
    }
    /// The ids of a retry receipt that may be resent, each charged once
    /// against its own budget (upstream's `acceptRetryIds`). Upstream master
    /// (#3301, 6543fed8): the device's own count still applies when ours was
    /// lost, e.g. after a restart, so the message it is about isn't resent
    /// once that count reaches WhatsApp Web's limit of 5.
    async fn accept_retry_ids(
        &self,
        ids: &[Option<String>],
        participant: &str,
        receipt: &BinaryNode,
    ) -> Vec<Option<String>> {
        let retry = receipt.child("retry");
        let exhausted = retry
            .and_then(|r| r.attrs.get("count"))
            .is_some_and(|c| crate::privacy::number(c) >= MAX_WIRE_RETRY_COUNT);
        let retry_id = retry_id(receipt);
        let mut accepted = vec![];
        for id in ids.iter().flatten().filter(|id| !id.is_empty()) {
            if exhausted && Some(id.as_str()) == retry_id {
                continue;
            }
            let counter = format!("{id}:{participant}");
            if self.inner.retry_requests.count(&counter).await < self.inner.max_msg_retry_count {
                self.inner.retry_requests.increment(&counter).await;
                accepted.push(Some(id.clone()));
            }
        }
        accepted
    }
    /// Upstream 7.3.0 (d06534ee, 39e1ebd7): only the device that asked
    /// forgets the group's sender key, so only it gets the key again with
    /// the next send. The memory is keyed in the group's addressing and the
    /// request may come in the other one, so the device's LID or phone number
    /// counts too, with the same address type and device. Without a mapping
    /// the device may be listed under an address we can't match, so the
    /// whole group gets the key again (as before 7.3.0).
    ///
    /// Upstream v7.4.0 (f041281633, WAWebApiParticipantStore's
    /// `markForgetSenderKey`): the devices stay listed with `false`, so one
    /// that asked and then leaves still replaces the key. More requests
    /// before the next message save nothing.
    async fn forget_group_sender_key(&self, group: &str, device: &str) -> Result<(), Error> {
        let is_lid = |jid: &crate::jid::Jid| jid.is_lid_user() || jid.is_hosted_lid_user();
        let target = crate::jid::Jid::parse(device).ok_or(relay::Error::Recipient)?;
        let mapping = self.inner.decryptor.direct.lid_mapping().clone();
        let lookup = device.to_owned();
        let lid = is_lid(&target);
        let alternate = match tokio::task::spawn_blocking(move || {
            if lid {
                mapping.get_pn_for_lid(&lookup)
            } else {
                mapping.get_lid_for_pn(&lookup)
            }
        })
        .await
        .map_err(|_| Error::Task)?
        {
            Ok(alternate) => alternate,
            Err(error) => {
                tracing::warn!(
                    ?error,
                    device,
                    "failed to map the device that needs the sender key"
                );
                None
            }
        };
        let targets = std::iter::once(target)
            .chain(alternate.as_deref().and_then(crate::jid::Jid::parse))
            .collect::<Vec<_>>();
        let reset_all = alternate.is_none();
        let is_device = move |jid: &str| {
            crate::jid::Jid::parse(jid).is_some_and(|jid| {
                targets.iter().any(|device| {
                    is_lid(&jid) == is_lid(device)
                        && jid.user == device.user
                        && jid.device.unwrap_or(0) == device.device.unwrap_or(0)
                })
            })
        };
        // As a group send: under the relay lock, in one store transaction, so
        // a concurrent send can't write the old memory back.
        let _serial = self.inner.relay_lock.lock().await;
        let store = self.inner.store.clone();
        let group = group.to_owned();
        tokio::task::spawn_blocking(move || {
            relay::Repository::new(store).transaction(&[], |tx| {
                let memory = tx.sender_key_memory(&group)?;
                if memory.is_empty() {
                    return Ok(());
                }
                let found = memory.keys().any(|jid| is_device(jid));
                if !found && !reset_all {
                    return Ok(());
                }
                // a device can ask many times before the next message
                if !memory
                    .iter()
                    .any(|(jid, has)| *has && (!found || is_device(jid)))
                {
                    return Ok(());
                }
                // They stay listed, so the key is still replaced when one of
                // them leaves (upstream v7.4.0, f041281633)
                let next = memory
                    .iter()
                    .map(|(jid, has)| (jid.clone(), *has && found && !is_device(jid)))
                    .collect();
                tx.save_sender_key_memory(&group, next)
            })
        })
        .await
        .map_err(|_| Error::Task)??;
        Ok(())
    }
    /// Forget which devices have this group's sender key, so the next send
    /// to the group gives it to every device again (upstream 7.2.0's
    /// `resetGroupSenderKeyMemory`). Waits for a send in progress, as
    /// upstream's per-group relay lock does; here the relay lock covers every
    /// chat.
    pub async fn reset_group_sender_key_memory(&self, jid: &str) -> Result<(), Error> {
        let _serial = self.inner.relay_lock.lock().await;
        let store = self.inner.store.clone();
        let jid = jid.to_owned();
        tokio::task::spawn_blocking(move || {
            relay::Repository::new(store).transaction(&[], |tx| tx.delete_sender_key_memory(&jid))
        })
        .await
        .map_err(|_| Error::Task)??;
        Ok(())
    }
    /// The cached message a retry receipt asks for. A 1:1 receipt names the
    /// device that asked (`200:3@lid`), while the cache holds the message
    /// under the chat it was sent to (`200@lid` or the phone number), so the
    /// account and its other address form are tried too. Rust-only: upstream
    /// looks up the device and falls back to `getMessage` alone, so its 1:1
    /// resends only work when the app keeps its sent messages.
    async fn recent_for_retry(
        &self,
        manager: &crate::retry::Manager,
        remote: &str,
        id: &str,
    ) -> Result<Option<proto::Message>, Error> {
        if let Some(found) = manager.get_recent_message(remote, id)? {
            return Ok(Some(found.message));
        }
        let Some(jid) = crate::jid::Jid::parse(remote) else {
            return Ok(None);
        };
        if jid.is_group() || jid.is_broadcast() || jid.server == "newsletter" {
            return Ok(None);
        }
        let user = jid.normalized();
        if user != remote
            && let Some(found) = manager.get_recent_message(&user, id)?
        {
            return Ok(Some(found.message));
        }
        let mapping = self.inner.decryptor.direct.lid_mapping().clone();
        let lid = jid.is_lid_user() || jid.is_hosted_lid_user();
        let lookup = user.clone();
        let alternate = match tokio::task::spawn_blocking(move || {
            if lid {
                mapping.get_pn_for_lid(&lookup)
            } else {
                mapping.get_lid_for_pn(&lookup)
            }
        })
        .await
        .map_err(|_| Error::Task)?
        {
            Ok(alternate) => alternate,
            Err(error) => {
                tracing::warn!(
                    ?error,
                    remote,
                    "failed to map the device asking for a resend"
                );
                None
            }
        };
        let Some(alternate) = alternate.map(|a| crate::jid::normalized_user(&a)) else {
            return Ok(None);
        };
        Ok(manager
            .get_recent_message(&alternate, id)?
            .map(|found| found.message))
    }
    async fn send_messages_again(
        &self,
        key: &proto::MessageKey,
        ids: &[Option<String>],
        node: &BinaryNode,
    ) -> Result<(), Error> {
        let remote = key.remote_jid.as_deref().ok_or(relay::Error::Recipient)?;
        let participant = key
            .participant
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(remote);
        let retry = node.child("retry").ok_or(Error::Config)?;
        let raw_count = retry
            .attrs
            .get("count")
            .map(|s| crate::privacy::number(s))
            .unwrap_or(f64::NAN);
        // Upstream master #3301: the count is about one message, the one the
        // `<retry>` names; the others of a batched receipt are asked for the
        // first time as far as we know. Before, every id got its count.
        let retry_id = retry_id(node).map(str::to_owned);
        let count_of = |id: Option<&str>| {
            if id.is_some() && id == retry_id.as_deref() && raw_count != 0.0 && !raw_count.is_nan()
            {
                raw_count
            } else {
                1.0
            }
        };
        let msg_id = ids
            .iter()
            .flatten()
            .find(|id| Some(id.as_str()) == retry_id.as_deref())
            .cloned()
            .or_else(|| ids.first().cloned().flatten());
        let count = count_of(msg_id.as_deref());
        let broadcast = crate::jid::Jid::parse(remote).is_some_and(|j| j.is_broadcast());
        let mut messages = vec![];
        let mut denied = false;
        for id in ids {
            let mut message = if let (Some(manager), Some(id)) = (&self.inner.retry_manager, id) {
                self.recent_for_retry(manager, remote, id).await?
            } else {
                None
            };
            if message.is_none() {
                let mut lookup = key.clone();
                lookup.id = id.clone();
                message = self.inner.get_message.get(lookup).await?;
            }
            // Upstream 7.3.1 (60f09cf7, GHSA-x2pr-g2wh-m7pq): only someone the
            // message was meant for gets it again.
            if let Some(found) = &message
                && !self
                    .is_allowed_retry_requester(
                        remote,
                        id.as_deref().unwrap_or_default(),
                        found,
                        participant,
                    )
                    .await?
            {
                tracing::warn!(
                    jid = remote,
                    id = ?id,
                    participant,
                    "ignoring retry request from a non-recipient"
                );
                message = None;
                denied = true;
            } else if message.is_some()
                && !broadcast
                && let (Some(manager), Some(id)) = (&self.inner.retry_manager, id)
            {
                // A status stays cached, so the rest of its audience can still
                // ask; and since upstream master #3651 any other message too,
                // for the contact's other devices and ours (the cache is
                // bounded, and cleared on a revoke and when the socket ends).
                manager.mark_retry_success_keeping(id)?;
            }
            messages.push(message);
        }
        // A refused retry must not inject keys, reset the requester's session
        // or clear sender-key markers.
        if denied && messages.iter().all(Option::is_none) {
            return Ok(());
        }
        let address = signal::Address::from_jid(participant)?.to_string();
        let repository = self.inner.decryptor.direct.clone();
        let target = participant.to_owned();
        let manager = self.inner.retry_manager.clone();
        let base_keys = self
            .inner
            .retry_manager
            .clone()
            .unwrap_or_else(|| self.inner.retry_base_keys.clone());
        let offline = node.attrs.contains_key("offline");
        let node = node.clone();
        // Upstream 7.3.0 (42522182, 9cb5a16c): with nothing to resend, no
        // session work beyond the bundle and the base-key check, so a receipt
        // for a message we no longer have doesn't use up a prekey.
        let has_message = messages.iter().any(Option::is_some);
        let auto = self.inner.enable_auto_session_recreation && has_message;
        let injected = tokio::task::spawn_blocking(move || {
            let injected = if let Some(bundle) = wire::extract_retry_bundle(&node) {
                // Upstream master #3305 (WAWebProcessRetryKeyBundle): an
                // offline retry's bundle may be stale after a reinstall, so
                // it is only used over a session of the same registration.
                let allow = if offline {
                    match repository.session_info(&target)? {
                        None => {
                            tracing::debug!(
                                participant = %target,
                                retry_count = count,
                                "skipping offline retry key bundle without local session"
                            );
                            false
                        }
                        Some((_, stored)) if stored != 0 && stored != bundle.registration_id => {
                            tracing::info!(
                                participant = %target,
                                stored,
                                received = bundle.registration_id,
                                "reg id mismatch on offline retry bundle, deleting stale session instead of injecting"
                            );
                            repository.delete_sessions(std::slice::from_ref(&target))?;
                            false
                        }
                        Some(_) => true,
                    }
                } else {
                    true
                };
                allow
                    && match repository.inject_session(&target, &bundle) {
                        Ok(()) => true,
                        Err(error) => {
                            tracing::warn!(
                                ?error,
                                participant = %target,
                                "failed to inject session from retry receipt"
                            );
                            false
                        }
                    }
            } else {
                false
            };
            if !injected
                && let Some(bytes) = node.child_buffer("registration").filter(|b| b.len() >= 4)
            {
                let reg = u32::from_be_bytes(bytes[..4].try_into().unwrap());
                if let Some((_, stored)) = repository.session_info(&target)?
                    && stored != 0
                    && stored != reg
                {
                    tracing::info!(
                        participant = %target,
                        stored,
                        received = reg,
                        "reg id mismatch on retry without bundle, deleting session"
                    );
                    repository.delete_sessions(std::slice::from_ref(&target))?;
                }
            }
            // Upstream master #3305: one key per account, so a phone number
            // and its LID share it, and kept without the retry manager too.
            let session_info = repository.session_info(&target)?;
            let address =
                super::retries::canonical_retry_address(&repository, &target).unwrap_or(address);
            if let (Some(id), Some((base, _))) = (&msg_id, session_info) {
                if count == 2.0 {
                    base_keys.save_base_key(&address, id, &base)?;
                } else if count > 2.0 && base_keys.has_same_base_key(&address, id, &base)? {
                    tracing::warn!(
                        participant = %target,
                        retry_count = count,
                        "base key collision on retry, forcing fresh session"
                    );
                    // Upstream 7.3.1: the chat session only.
                    repository.delete_sessions_in(
                        std::slice::from_ref(&target),
                        crate::signal::direct::Scope::Chat,
                    )?;
                    base_keys.delete_base_key(&address, id)?;
                }
            }
            if auto
                && count > 1.0
                && !injected
                && let Some(manager) = manager
            {
                let check = (|| {
                    let exists = repository.validate_session(&target)?;
                    let decision = manager.should_recreate_session(&address, exists, None)?;
                    if decision.recreate {
                        repository.delete_sessions_in(
                            std::slice::from_ref(&target),
                            crate::signal::direct::Scope::Chat,
                        )?;
                    }
                    Ok::<_, Error>(())
                })();
                if let Err(error) = check {
                    tracing::warn!(
                        ?error,
                        participant = %target,
                        "failed to check session recreation for outgoing retry"
                    );
                }
            }
            Ok::<_, Error>((injected, address))
        })
        .await
        .map_err(|_| Error::Task)??;
        let (injected, session_id) = injected;
        // Upstream master #3593: a first retry alone says nothing about the
        // session, so WA Web just resends; but some devices never ask a
        // second time, so when the receipt says the device can't use its
        // session, it gets a new one at once (fresh keys, without
        // `reason="identity"`, which the server refuses here), at most once
        // an hour per device, so a later retry still recreates as before.
        if auto
            && count <= 1.0
            && !injected
            && self.inner.retry_manager.is_some()
            && session_unusable(remote, retry)
            && self.first_retry_replacement(&session_id)
        {
            let repository = self.inner.decryptor.direct.clone();
            let target = participant.to_owned();
            let exists = tokio::task::spawn_blocking(move || repository.validate_session(&target))
                .await
                .map_err(|_| Error::Task)?;
            let replaced = match exists {
                Ok(true) => self.replace_session(participant).await,
                // Without a session, the fetch below gets the keys.
                Ok(false) => Ok(()),
                Err(error) => Err(error.into()),
            };
            if let Err(error) = replaced {
                // Nothing can be sent again on a connection that has ended.
                if matches!(error, Error::Closed(_)) {
                    return Err(error);
                }
                tracing::warn!(?error, %participant, "failed to replace the session on a first retry");
            }
        }
        // Keys are fetched only when no session is left (WAWebManageE2ESessionsJob,
        // identityChanged: false); the checks above already dropped a stale one.
        // The server answers a forced fetch (`reason="identity"`) here with 406.
        if !injected && has_message {
            self.assert_sessions(&[participant.into()], false).await?;
        }
        // Upstream 7.3.0 (9cb5a16c): only the device that asked gets the
        // resend, a primary phone too (WAWebSendRetryMsgJob). Before, a
        // phone's request went out as a new send to every device.
        let resent = async {
            for (id, message) in ids.iter().zip(messages) {
                // Every id was checked and charged once by `accept_retry_ids`.
                if let (Some(id), Some(message)) =
                    (id.as_deref().filter(|s| !s.is_empty()), message)
                {
                    let count = count_of(Some(id));
                    if !count.is_finite()
                        || count < 0.0
                        || count.fract() != 0.0
                        || count > u32::MAX as f64
                    {
                        return Err(Error::Config);
                    }
                    let mut options = RelayOptions {
                        message_id: Some(id.into()),
                        // Upstream 7.3.1 (b98d672e): a group status add-on is
                        // resent marked, as it was sent.
                        group_status: match &self.inner.retry_manager {
                            Some(manager) => manager.is_group_status_message(remote, id)?,
                            None => false,
                        },
                        ..Default::default()
                    };
                    options.stanza.retry = Some(relay::Retry {
                        jid: participant.into(),
                        count: count as u32,
                    });
                    // A group history bundle we sent is resent as media, as it
                    // was sent (upstream 7.3.1 sends every bundle as media).
                    if let Some(manager) = &self.inner.retry_manager
                        && manager.is_group_direct_message(remote, id)?
                        && relay::message_type(Some(&message)) == "text"
                    {
                        options
                            .stanza
                            .additional_attributes
                            .insert("type".into(), "media".into());
                    }
                    self.relay_message(remote, message, options).await?;
                }
            }
            Ok::<(), Error>(())
        }
        .await;
        // Upstream 53e1d2bc: after the resends, which carry the key only to a
        // device listed as holding it, the device forgets it, so the next send
        // to the group gives it the key again.
        if remote.ends_with("@g.us") {
            self.forget_group_sender_key(remote, participant).await?;
        }
        resent
    }
}
/// WhatsApp Web's highest retry count (`WAWebPostMessageHighRetryCountMetric.MAX_RETRY`).
const MAX_WIRE_RETRY_COUNT: f64 = 5.0;
/// The message a retry receipt's count is about: its `<retry id>`, else the
/// receipt's own id.
fn retry_id(receipt: &BinaryNode) -> Option<&str> {
    receipt
        .child("retry")
        .and_then(|r| r.attrs.get("id"))
        .filter(|id| !id.is_empty())
        .or_else(|| receipt.attrs.get("id"))
        .map(String::as_str)
}

/// Upstream master #3593's `isSessionUnusable`: whether the `<retry>` of a
/// retry receipt says the device can't use its session with us (never for a
/// broadcast; in a group the error code can be about the sender key).
fn session_unusable(chat: &str, retry: &BinaryNode) -> bool {
    let jid = crate::jid::Jid::parse(chat);
    if jid.as_ref().is_some_and(|j| j.is_broadcast()) {
        return false;
    }
    if retry.attrs.get("session").map(String::as_str) == Some("new") {
        return true;
    }
    let code = crate::privacy::number(retry.attrs.get("error").map_or("", String::as_str));
    !jid.is_some_and(|j| j.is_group()) && [1.0, 4.0, 7.0, 8.0].contains(&code)
}
impl Socket {
    /// Marks a device's first-retry replacement; false when it already had
    /// one in the last hour (upstream's 10,000-entry, one-hour LRU).
    fn first_retry_replacement(&self, session_id: &str) -> bool {
        const TTL: std::time::Duration = std::time::Duration::from_secs(60 * 60);
        const CAPACITY: usize = 10_000;
        let now = tokio::time::Instant::now();
        let Ok(mut replaced) = self.inner.first_retry_replacements.lock() else {
            return false;
        };
        replaced.retain(|_, at| now.duration_since(*at) < TTL);
        if replaced.contains_key(session_id) {
            return false;
        }
        if replaced.len() >= CAPACITY
            && let Some(oldest) = replaced
                .iter()
                .min_by_key(|(_, at)| **at)
                .map(|(id, _)| id.clone())
        {
            replaced.remove(&oldest);
        }
        replaced.insert(session_id.to_owned(), now);
        true
    }
    /// Upstream master #3593's `replaceSession`: new keys for a device, set
    /// up over the session we have (the old one stays in the record, for
    /// messages still on their way); asked for by its LID when one is
    /// stored, and waited for at most 5 s.
    async fn replace_session(&self, jid: &str) -> Result<(), Error> {
        let asked = if crate::jid::Jid::parse(jid)
            .is_some_and(|j| j.is_pn_user() || j.is_hosted_pn_user())
        {
            let mapping = self.inner.decryptor.direct.lid_mapping().clone();
            let pn = jid.to_owned();
            tokio::task::spawn_blocking(move || mapping.get_lid_for_pn(&pn))
                .await
                .map_err(|_| Error::Task)??
                .unwrap_or_else(|| jid.to_owned())
        } else {
            jid.to_owned()
        };
        // No timeout (zero) means the 5 s, as upstream's `|| Infinity`.
        let five = std::time::Duration::from_secs(5);
        let limit = match self.inner.query_timeout {
            zero if zero.is_zero() => five,
            timeout => timeout.min(five),
        };
        let result = self
            .query(
                crate::signal::wire::session_query_with_reason(&[asked], false)?,
                Some(limit),
            )
            .await?;
        let repository = self.inner.decryptor.direct.clone();
        let (injected, _) = tokio::task::spawn_blocking(move || {
            crate::signal::wire::inject_session_bundles_reporting(&result, &repository)
        })
        .await
        .map_err(|_| Error::Task)?;
        injected?;
        Ok(())
    }
}

/// Upstream master #3651's `normalizeRetryChatJid`: a chat without its
/// device, and a hosted domain's plain one; groups and others as they are.
fn retry_chat_jid(jid: &str) -> String {
    let Some(parsed) = crate::jid::Jid::parse(jid) else {
        return jid.to_owned();
    };
    if parsed.is_hosted_lid_user() {
        return crate::jid::encode(&parsed.user, "lid", None, None);
    }
    if parsed.is_hosted_pn_user() {
        return crate::jid::encode(&parsed.user, "s.whatsapp.net", None, None);
    }
    if parsed.is_pn_user() || parsed.is_lid_user() {
        return parsed.normalized();
    }
    jid.to_owned()
}

#[cfg(test)]
mod session_unusable_tests {
    use super::session_unusable;
    use crate::binary::BinaryNode;
    fn retry(attrs: &[(&str, &str)]) -> BinaryNode {
        attrs
            .iter()
            .fold(BinaryNode::new("retry"), |node, (k, v)| node.attr(*k, *v))
    }
    /// Upstream master #3593's `unusable-session` cases.
    #[test]
    fn says_when_a_device_cant_use_its_session() {
        for code in ["1", "4", "7", "8"] {
            assert!(
                session_unusable("800@lid", &retry(&[("error", code)])),
                "{code}"
            );
        }
        for code in ["0", "2", "3", "9", "", "7x"] {
            assert!(
                !session_unusable("800@lid", &retry(&[("error", code)])),
                "{code}"
            );
        }
        assert!(session_unusable("800@lid", &retry(&[("session", "new")])));
        // In a group the code can be about the sender key; `session="new"` still counts.
        assert!(!session_unusable("1@g.us", &retry(&[("error", "7")])));
        assert!(session_unusable("1@g.us", &retry(&[("session", "new")])));
        // A status has a session of its own.
        assert!(!session_unusable(
            "status@broadcast",
            &retry(&[("session", "new")])
        ));
        assert!(!session_unusable(
            "status@broadcast",
            &retry(&[("error", "7")])
        ));
    }
}
