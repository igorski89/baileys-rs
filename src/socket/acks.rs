use super::{Error, Event, Socket};
use crate::{binary::BinaryNode, messages::own, proto};

/// Server NACK for a 1:1 message missing a privacy token, also the reach-out timelock reason.
pub const MESSAGE_ACCOUNT_RESTRICTION: &str = "463";
pub const SMAX_INVALID: &str = "479";
pub const ACCOUNT_RESTRICTED_TEXT: &str = "Your account has been restricted";

/// The messages.update entry upstream emits for an errored message acknowledgement.
pub fn bad_ack_update(node: &BinaryNode) -> Option<own::Update> {
    let error = node.attrs.get("error").filter(|s| !s.is_empty())?;
    let mut parameters = vec![error.clone()];
    if error == MESSAGE_ACCOUNT_RESTRICTION {
        parameters.push(ACCOUNT_RESTRICTED_TEXT.into());
    }
    Some(own::Update {
        key: proto::MessageKey {
            remote_jid: node.attrs.get("from").cloned(),
            from_me: Some(true),
            id: node.attrs.get("id").cloned(),
            participant: None,
        },
        key_metadata: None,
        info: proto::WebMessageInfo {
            status: Some(proto::web_message_info::Status::Error as i32),
            message_stub_parameters: parameters,
            ..Default::default()
        },
        runtime_fields: Default::default(),
    })
}
/// Upstream #3272's `refreshReachoutTimelockOn463` state.
#[derive(Debug, Default)]
pub(super) struct ReachoutRefresh {
    in_flight: bool,
    last: Option<std::time::Instant>,
}
impl ReachoutRefresh {
    const COOLDOWN: std::time::Duration = std::time::Duration::from_secs(60);
    /// Whether a refresh starts now; it is then in flight.
    fn begin(&mut self, now: std::time::Instant) -> bool {
        if self.in_flight
            || self
                .last
                .is_some_and(|last| now.duration_since(last) < Self::COOLDOWN)
        {
            return false;
        }
        self.in_flight = true;
        self.last = Some(now);
        true
    }
    /// A new connection may refresh at once.
    pub(super) fn connection_ended(&mut self) {
        self.last = None;
    }
}
struct Recovering {
    socket: Socket,
    jid: String,
}
impl Drop for Recovering {
    fn drop(&mut self) {
        if let Ok(mut set) = self.socket.inner.restricted_recoveries.lock() {
            set.remove(&self.jid);
        }
    }
}
impl Socket {
    /// Process an `ack` of class `message`: an error marks the sent message as failed.
    /// A missing-token rejection also starts one background token issuance per chat;
    /// the message itself is never retried.
    pub async fn handle_bad_ack(&self, node: &BinaryNode) -> Result<bool, Error> {
        if node.tag != "ack" || node.attrs.get("class").is_none_or(|c| c != "message") {
            return Ok(false);
        }
        // Upstream 7.3.1 (`Config::channel_posts`): a channel ACK first ends
        // the send waiting for it; only a post's error ACK goes on below.
        if self.inner.channel_posts
            && node
                .attrs
                .get("from")
                .and_then(|from| crate::jid::Jid::parse(from))
                .is_some_and(|jid| jid.is_newsletter())
            && self.handle_channel_ack(node)?
        {
            return Ok(true);
        }
        // Upstream 7.3.1: the ACK ends a tracked chat send, which an
        // associated message may be waiting for (7.1.1 row 12).
        self.handle_chat_ack(node)?;
        let Some(update) = bad_ack_update(node) else {
            return Ok(true);
        };
        let error = node.attrs.get("error").map(String::as_str);
        if error == Some(MESSAGE_ACCOUNT_RESTRICTION) {
            tracing::warn!(
                id = ?node.attrs.get("id"),
                from = ?node.attrs.get("from"),
                "error 463: account restricted or missing tctoken for contact"
            );
            self.refresh_reachout_timelock_on_463();
            if let Some(from) = node.attrs.get("from").filter(|s| !s.is_empty())
                && self
                    .inner
                    .restricted_recoveries
                    .lock()
                    .map_err(|_| Error::Task)?
                    .insert(from.clone())
            {
                let guard = Recovering {
                    socket: self.clone(),
                    jid: from.clone(),
                };
                super::supervisor::detach("privacy token recovery", async move {
                    let socket = guard.socket.clone();
                    if let Err(error) = socket.recover_privacy_token(&guard.jid).await {
                        tracing::debug!(?error, "failed 463 token recovery issuance");
                    }
                });
            }
        } else if error == Some(SMAX_INVALID) {
            tracing::warn!(
                id = ?node.attrs.get("id"),
                from = ?node.attrs.get("from"),
                "smax-invalid (479): stanza rejected by server"
            );
        } else {
            tracing::warn!(attrs = ?node.attrs, "received error in ack");
        }
        // Upstream master #3483: WhatsApp accepted the message before it was
        // sent again, so the other devices have it.
        if self.sent_to_missed(node) {
            return Ok(true);
        }
        self.inner
            .events
            .send(Event::MessageUpdates(vec![update]))?;
        Ok(true)
    }
    /// Upstream #3272: a 463 can be the reach-out timelock, so its state is
    /// fetched again (as WA Web checks it rather than resending), at most
    /// once a minute and one fetch at a time.
    fn refresh_reachout_timelock_on_463(&self) {
        let started = self
            .inner
            .reachout_refresh
            .lock()
            .is_ok_and(|mut refresh| refresh.begin(std::time::Instant::now()));
        if !started {
            return;
        }
        let socket = self.clone();
        super::supervisor::detach("reach-out timelock refresh", async move {
            if let Err(error) = socket.fetch_account_reachout_timelock().await {
                tracing::warn!(?error, "failed to fetch reachout timelock");
            }
            if let Ok(mut refresh) = socket.inner.reachout_refresh.lock() {
                refresh.in_flight = false;
            }
        });
    }
    async fn recover_privacy_token(&self, from: &str) -> Result<(), Error> {
        let repo = crate::privacy::Repository::with_mappings(
            self.inner.store.clone(),
            self.inner.decryptor.direct.lid_mapping().clone(),
        );
        let to_lid = self.server_props()?.lid_trusted_token_issue_to_lid;
        let lookup = repo.clone();
        let jid = from.to_owned();
        let (storage, issuance) = tokio::task::spawn_blocking(move || {
            Ok::<_, Error>((
                lookup.storage_jid(&jid)?,
                lookup.issuance_jid(&jid, to_lid)?,
            ))
        })
        .await
        .map_err(|_| Error::Task)??;
        let result = self.issue_privacy_tokens(&[issuance], None).await?;
        tokio::task::spawn_blocking(move || repo.store_from_iq(&result, &storage))
            .await
            .map_err(|_| Error::Task)??;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    #[test]
    fn a_timelock_refresh_runs_once_a_minute_and_one_at_a_time() {
        let mut refresh = super::ReachoutRefresh::default();
        let start = Instant::now();
        assert!(refresh.begin(start));
        // Still in flight.
        assert!(!refresh.begin(start + Duration::from_secs(61)));
        refresh.in_flight = false;
        assert!(!refresh.begin(start + Duration::from_secs(59)));
        assert!(refresh.begin(start + Duration::from_secs(60)));
        refresh.in_flight = false;
        refresh.connection_ended();
        assert!(refresh.begin(start + Duration::from_secs(61)));
    }
}
