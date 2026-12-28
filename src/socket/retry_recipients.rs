//! Upstream 7.3.1 (60f09cf7, GHSA-x2pr-g2wh-m7pq): a group, status or
//! reaction message is resent only to someone it was meant for
//! (WAWebProcessRetryKeyBundle, WAWebResendStatusMsg,
//! MAWSharedHandleRetryRequest).

use super::{Error, Socket, load_credentials};
use crate::{
    groups::Metadata,
    jid::{self, Jid},
    proto, relay,
};
use indexmap::IndexMap;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tokio::sync::OnceCell;

/// The most messages whose recipients are kept, as upstream's LRU.
const SENT_MAX: usize = 1024;
/// The most chats whose last recipients are kept for sharing.
const LAST_MAX: usize = 256;

/// The normalized user JIDs a group or status message went to.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Recipients {
    pub users: HashSet<String>,
    /// The member list came with the send (`cached_group_metadata`), so it can
    /// have been out of date; upstream's `cachedGroupMetadata` config.
    pub from_caller: bool,
}

/// Who each group or status message sent on this socket went to; cleared when
/// the socket ends.
#[derive(Default)]
pub(super) struct SentRecipients {
    sent: IndexMap<(String, String), Arc<Recipients>>,
    /// The last recipients of each chat, so messages to the same people share one set.
    last: IndexMap<String, Arc<Recipients>>,
    /// The group lookups that run now, so many retries of one group ask the server once.
    lookups: HashMap<String, Arc<OnceCell<Option<Metadata>>>>,
}
impl SentRecipients {
    pub fn record(&mut self, chat: &str, id: &str, recipients: Recipients) {
        let shared = match self.last.shift_remove(chat) {
            Some(last) if *last == recipients => last,
            _ => Arc::new(recipients),
        };
        self.last.insert(chat.to_owned(), shared.clone());
        if self.last.len() > LAST_MAX {
            self.last.shift_remove_index(0);
        }
        let key = (chat.to_owned(), id.to_owned());
        self.sent.shift_remove(&key);
        self.sent.insert(key, shared);
        if self.sent.len() > SENT_MAX {
            self.sent.shift_remove_index(0);
        }
    }
    fn get(&mut self, chat: &str, id: &str) -> Option<Arc<Recipients>> {
        let key = (chat.to_owned(), id.to_owned());
        let value = self.sent.shift_remove(&key)?;
        self.sent.insert(key, value.clone());
        Some(value)
    }
    pub fn delete(&mut self, chat: &str, id: &str) {
        self.sent.shift_remove(&(chat.to_owned(), id.to_owned()));
    }
    pub fn clear(&mut self) {
        self.sent.clear();
        self.last.clear();
    }
}

/// Collects normalized user JIDs; unparsable ones are skipped.
#[derive(Default)]
pub(super) struct RecipientSet(pub HashSet<String>);
impl RecipientSet {
    pub fn add(&mut self, jid: Option<&str>) {
        if let Some(user) = jid
            .map(jid::normalized_user)
            .filter(|user| !user.is_empty())
        {
            self.0.insert(user);
        }
    }
}

fn is_lid(jid: &str) -> bool {
    Jid::parse(jid).is_some_and(|j| j.is_lid_user() || j.is_hosted_lid_user())
}

impl Socket {
    fn is_own_retry_account(&self, me: &str, me_lid: Option<&str>, jid: &str) -> bool {
        if is_lid(jid) {
            me_lid.is_some_and(|lid| jid::are_same_user(jid, lid))
        } else {
            jid::are_same_user(jid, me)
        }
    }

    /// The requester's normalized user JID plus its local LID or PN, without USync.
    async fn retry_requester_candidates(&self, requester: &str) -> Vec<String> {
        let user = jid::normalized_user(requester);
        let mut candidates = vec![user.clone()];
        let mapping = self.inner.decryptor.direct.lid_mapping().clone();
        let lookup = user.clone();
        let alternate = tokio::task::spawn_blocking(move || {
            if is_lid(&lookup) {
                mapping.get_pn_for_lid(&lookup)
            } else {
                mapping.get_lid_for_pn(&lookup)
            }
        })
        .await;
        match alternate {
            Ok(Ok(Some(alternate))) => candidates.push(jid::normalized_user(&alternate)),
            Ok(Ok(None)) => {}
            Ok(Err(error)) => tracing::warn!(
                ?error,
                requester,
                "failed to resolve alternate addressing for retry requester"
            ),
            Err(error) => tracing::warn!(
                ?error,
                requester,
                "failed to resolve alternate addressing for retry requester"
            ),
        }
        candidates
    }

    async fn group_for_retry(&self, group: &str) -> Option<Metadata> {
        let cell = {
            let mut state = self.inner.relay_state.lock().ok()?;
            state
                .sent_recipients
                .lookups
                .entry(group.to_owned())
                .or_default()
                .clone()
        };
        let result = cell
            .get_or_init(|| async {
                match self.group_metadata(group).await {
                    Ok(metadata) => Some(metadata),
                    Err(error) => {
                        tracing::warn!(
                            ?error,
                            jid = group,
                            "could not check whether a retry requester is in the group"
                        );
                        None
                    }
                }
            })
            .await
            .clone();
        if let Ok(mut state) = self.inner.relay_state.lock() {
            let lookups = &mut state.sent_recipients.lookups;
            if lookups.get(group).is_some_and(|c| Arc::ptr_eq(c, &cell)) {
                lookups.remove(group);
            }
        }
        result
    }

    /// Whether `requester` was meant to get message `id` in `chat`.
    pub(super) async fn is_allowed_retry_requester(
        &self,
        chat: &str,
        id: &str,
        message: &proto::Message,
        requester: &str,
    ) -> Result<bool, Error> {
        let credentials = load_credentials(self.inner.store.clone()).await?;
        let me = credentials.me_id()?.to_owned();
        let me_lid = credentials
            .me
            .as_ref()
            .and_then(|me| me.lid.clone())
            .filter(|s| !s.is_empty());
        if self.is_own_retry_account(&me, me_lid.as_deref(), requester) {
            return Ok(true);
        }
        let content = relay::normalize(Some(message));
        // Upstream 7.3.1: a history bundle goes again only to one of its
        // receivers (or us). They are named in the group's addressing; the
        // retry may come in the other one.
        if let Some(bundle) = content.and_then(|c| c.message_history_bundle.as_deref()) {
            let metadata = bundle.message_history_metadata.as_ref();
            let user = jid::normalized_user(requester);
            if crate::group_history::is_receiver(metadata, &[Some(&user)]) {
                return Ok(true);
            }
            let mapping = self.inner.decryptor.direct.lid_mapping().clone();
            let lookup = user.clone();
            let alternate = tokio::task::spawn_blocking(move || {
                if is_lid(&lookup) {
                    mapping.get_pn_for_lid(&lookup)
                } else {
                    mapping.get_lid_for_pn(&lookup)
                }
            })
            .await;
            return Ok(match alternate {
                Ok(Ok(alternate)) => {
                    crate::group_history::is_receiver(metadata, &[alternate.as_deref()])
                }
                Ok(Err(error)) => {
                    tracing::warn!(
                        ?error,
                        requester,
                        "failed to map history bundle retry requester"
                    );
                    false
                }
                Err(error) => {
                    tracing::warn!(
                        ?error,
                        requester,
                        "failed to map history bundle retry requester"
                    );
                    false
                }
            });
        }
        let target = Jid::parse(chat);
        // Status reactions only ever go to the status poster and our own devices.
        if target.as_ref().is_some_and(Jid::is_status_broadcast) {
            let reaction_key = content.and_then(|c| {
                c.reaction_message
                    .as_ref()
                    .and_then(|r| r.key.as_ref())
                    .or_else(|| {
                        c.enc_reaction_message
                            .as_ref()
                            .and_then(|r| r.target_message_key.as_ref())
                    })
            });
            if let Some(key) = reaction_key {
                if key.from_me == Some(true) {
                    return Ok(false);
                }
                if let Some(participant) = key.participant.as_deref().filter(|p| !p.is_empty()) {
                    let target_user = jid::normalized_user(participant);
                    let candidates = self.retry_requester_candidates(requester).await;
                    return Ok(candidates
                        .iter()
                        .any(|c| is_lid(c) == is_lid(&target_user) && *c == target_user));
                }
            }
        }
        let is_group = target.as_ref().is_some_and(Jid::is_group);
        let recorded = self
            .inner
            .relay_state
            .lock()
            .map_err(|_| Error::Task)?
            .sent_recipients
            .get(chat, id);
        if let Some(recorded) = recorded {
            let candidates = self.retry_requester_candidates(requester).await;
            if candidates.iter().any(|c| recorded.users.contains(c)) {
                return Ok(true);
            }
            // A list that came with the send can have been out of date.
            if !is_group || !recorded.from_caller {
                return Ok(false);
            }
        }
        // After a restart nothing says who got a status, a broadcast or a direct message.
        if !is_group {
            return Ok(true);
        }
        let candidates = self.retry_requester_candidates(requester).await;
        Ok(self.group_for_retry(chat).await.is_some_and(|metadata| {
            metadata.participants.iter().any(|p| {
                [&p.id, &p.lid, &p.phone_number]
                    .into_iter()
                    .flatten()
                    .any(|jid| candidates.contains(&jid::normalized_user(jid)))
            })
        }))
    }
}
