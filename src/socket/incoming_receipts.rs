use super::{Error, Event, RelayOptions, Socket, load_credentials};
use crate::{
    auth::{KeyCategory, KeyMutation, KeyStore},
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
            if parsed.key.from_me != Some(true) {
                tracing::info!(key_id = ?parsed.key.id, "recv retry for not fromMe message");
            } else if let Some(participant) = parsed.key.participant.clone() {
                let accepted = self.accept_retry_ids(&parsed.ids, &participant).await;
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
    /// against its own budget (upstream's `acceptRetryIds`).
    async fn accept_retry_ids(
        &self,
        ids: &[Option<String>],
        participant: &str,
    ) -> Vec<Option<String>> {
        let mut accepted = vec![];
        for id in ids.iter().flatten().filter(|id| !id.is_empty()) {
            let counter = format!("{id}:{participant}");
            if self.inner.retry_requests.count(&counter).await < self.inner.max_msg_retry_count {
                self.inner.retry_requests.increment(&counter).await;
                accepted.push(Some(id.clone()));
            }
        }
        accepted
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
        let count = if raw_count == 0.0 || raw_count.is_nan() {
            1.0
        } else {
            raw_count
        };
        let mut messages = vec![];
        for id in ids {
            let mut message = if let (Some(manager), Some(id)) = (&self.inner.retry_manager, id) {
                manager.get_recent_message(remote, id)?.map(|c| c.message)
            } else {
                None
            };
            if message.is_none() {
                let mut lookup = key.clone();
                lookup.id = id.clone();
                message = self.inner.get_message.get(lookup).await?;
            }
            if message.is_some()
                && let (Some(manager), Some(id)) = (&self.inner.retry_manager, id)
            {
                manager.mark_retry_success(id, Some(remote))?;
            }
            messages.push(message);
        }
        let address = signal::Address::from_jid(participant)?.to_string();
        let repository = self.inner.decryptor.direct.clone();
        let target = participant.to_owned();
        let manager = self.inner.retry_manager.clone();
        let node = node.clone();
        let msg_id = ids.first().cloned().flatten();
        // Upstream 7.3.0 (42522182, 9cb5a16c): with nothing to resend, no
        // session work beyond the bundle and the base-key check, so a receipt
        // for a message we no longer have doesn't use up a prekey.
        let has_message = messages.iter().any(Option::is_some);
        let auto = self.inner.enable_auto_session_recreation && has_message;
        let injected = tokio::task::spawn_blocking(move || {
            let injected = if let Some(bundle) = wire::extract_retry_bundle(&node) {
                match repository.inject_session(&target, &bundle) {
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
            if let (Some(manager), Some(id)) = (&manager, &msg_id)
                && let Some((base, _)) = repository.session_info(&target)?
            {
                if count == 2.0 {
                    manager.save_base_key(&address, id, &base)?;
                } else if count > 2.0 {
                    if manager.has_same_base_key(&address, id, &base)? {
                        tracing::warn!(
                            participant = %target,
                            retry_count = count,
                            "base key collision on retry, forcing fresh session"
                        );
                        repository.delete_sessions(std::slice::from_ref(&target))?;
                    }
                    manager.delete_base_key(&address, id)?;
                }
            }
            if auto
                && count > 1.0
                && !injected
                && let Some(manager) = manager
            {
                let check = (|| {
                    let exists = repository.validate_session(&target)?;
                    let decision = manager.should_recreate_session(&target, exists, None)?;
                    if decision.recreate {
                        repository.delete_sessions(std::slice::from_ref(&target))?;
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
            Ok::<_, Error>(injected)
        })
        .await
        .map_err(|_| Error::Task)??;
        // Keys are fetched only when no session is left (WAWebManageE2ESessionsJob,
        // identityChanged: false); the checks above already dropped a stale one.
        // The server answers a forced fetch (`reason="identity"`) here with 406.
        if !injected && has_message {
            self.assert_sessions(&[participant.into()], false).await?;
        }
        if remote.ends_with("@g.us") {
            let store = self.inner.store.clone();
            let remote = remote.to_owned();
            tokio::task::spawn_blocking(move || {
                store.set(&[KeyMutation::delete(KeyCategory::SenderKeyMemory, remote)])
            })
            .await
            .map_err(|_| Error::Task)??;
        }
        let send_all =
            crate::jid::Jid::parse(participant).is_none_or(|j| j.device.unwrap_or(0) == 0);
        for (id, message) in ids.iter().zip(messages) {
            // Every id was checked and charged once by `accept_retry_ids`.
            if let (Some(id), Some(message)) = (id.as_deref().filter(|s| !s.is_empty()), message) {
                let mut options = RelayOptions {
                    message_id: Some(id.into()),
                    ..Default::default()
                };
                if send_all {
                    options.use_user_devices_cache = false;
                } else {
                    if !raw_count.is_finite()
                        || raw_count < 0.0
                        || raw_count.fract() != 0.0
                        || raw_count > u32::MAX as f64
                    {
                        return Err(Error::Config);
                    }
                    options.stanza.retry = Some(relay::Retry {
                        jid: participant.into(),
                        count: raw_count as u32,
                    });
                }
                self.relay_message(remote, message, options).await?;
            }
        }
        Ok(())
    }
}
