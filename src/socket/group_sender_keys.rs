//! Upstream master #3298 (`group-sender-keys.ts`, with 53e1d2bc): our group
//! sender key is replaced when someone who holds it should not read later
//! messages with it, or can't any more: they left, removed the device, or
//! reinstalled WhatsApp. The next message to the group then creates a new key
//! and gives it to every device. Always on, as upstream has no switch for it.
//!
//! Upstream keeps an index of who holds the key in which group because its
//! store may not list keys and its locks are per group. Here the store lists
//! every memory and one relay lock covers every send, so a change is applied
//! by reading the memories at once. What upstream keeps for a missed change
//! is kept here too, and checked by the next send to a group: changes of
//! users we know by one address only, members who left while we knew one of
//! their addresses, and groups whose key could not be replaced.
//!
//! Upstream v7.4.0 (f041281633): a device that asked for a message again is
//! listed with `false` and still counts as sent the key (`was_sent_key`), so
//! its departure replaces the key; only a resend asks who holds it now
//! (`has_current_group_key`). Upstream's `onDevicesForgotten` and `track`
//! feed its LID-layout tracking only, which this store doesn't have.

use super::{Error, Socket};
use crate::{
    auth::Credentials,
    jid::{self, Jid},
    relay,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

/// Upstream's `MAX_TRACKED_USERS`.
const MAX_TRACKED: usize = 10_000;

type Users = BTreeSet<String>;

fn is_lid(user: &str) -> bool {
    Jid::parse(user).is_some_and(|j| j.is_lid_user() || j.is_hosted_lid_user())
}
fn is_pn(user: &str) -> bool {
    Jid::parse(user).is_some_and(|j| j.is_pn_user() || j.is_hosted_pn_user())
}
/// Whether both the PN and the LID of a user are known.
fn is_mapped(users: &Users) -> bool {
    users.iter().any(|u| is_lid(u)) && users.iter().any(|u| is_pn(u))
}
fn device_of(jid: &str) -> u16 {
    Jid::parse(jid).and_then(|j| j.device).unwrap_or(0)
}

/// Whether one of `users` was sent our current key, on `device` or on any
/// device (upstream v7.4.0's `wasSentKey`, f041281633). A device listed with
/// `false` is to get the key again with the next message, and may have it
/// all the same, so it counts as sent (WAWebApiParticipantStore's
/// `markForgetSenderKey`).
pub(crate) fn was_sent_key(
    memory: &BTreeMap<String, bool>,
    users: &Users,
    device: Option<u16>,
) -> bool {
    memory.keys().any(|jid| {
        users.contains(&jid::normalized_user(jid)) && device.is_none_or(|d| device_of(jid) == d)
    })
}

struct Change {
    count: u64,
    users: Users,
    device: Option<u16>,
}

/// What a send to a group checks before it reads who holds the key.
#[derive(Default)]
pub(super) struct State {
    count: u64,
    /// Recent changes, oldest first. A send replaces the key when a device
    /// that holds it changed since that group was last checked.
    changes: VecDeque<Change>,
    /// The newest change no longer listed: groups checked before it get a new key.
    dropped: u64,
    checked: HashMap<String, u64>,
    /// Changed users known by one address, with the changed devices.
    unmapped: HashMap<String, BTreeSet<Option<u16>>>,
    unmapped_order: VecDeque<String>,
    /// By group, members who left while we knew one of their addresses.
    departures: HashMap<String, Users>,
    unsaved: HashSet<String>,
    community_announce: HashSet<String>,
}
impl State {
    fn record(&mut self, users: &Users, device: Option<u16>) -> u64 {
        self.count += 1;
        self.changes.push_back(Change {
            count: self.count,
            users: users.clone(),
            device,
        });
        while self.changes.len() > MAX_TRACKED {
            if let Some(old) = self.changes.pop_front() {
                self.dropped = self.dropped.max(old.count);
            }
        }
        self.count
    }
    fn track_unmapped(&mut self, users: &Users, device: Option<u16>) {
        if is_mapped(users) {
            return;
        }
        for user in users {
            let devices = self.unmapped.entry(user.clone()).or_insert_with(|| {
                self.unmapped_order.push_back(user.clone());
                BTreeSet::new()
            });
            devices.insert(device);
        }
        while self.unmapped.len() > MAX_TRACKED {
            let Some(old) = self.unmapped_order.pop_front() else {
                break;
            };
            if self.unmapped.remove(&old).is_some() {
                // as upstream's eviction: every group checked before gets a new key
                self.count += 1;
                self.dropped = self.count;
            }
        }
    }
    fn add_departures(&mut self, group: &str, users: &Users) {
        if !self.departures.contains_key(group) && self.departures.len() >= MAX_TRACKED {
            // as upstream's eviction: that group gets a new key before its next message
            if let Some(evicted) = self.departures.keys().next().cloned() {
                self.departures.remove(&evicted);
                self.unsaved.insert(evicted);
            }
        }
        self.departures
            .entry(group.to_owned())
            .or_default()
            .extend(users.iter().cloned());
    }
    /// Whether a device holding our key in this memory changed since `since`.
    fn changed_since(&self, memory: &BTreeMap<String, bool>, since: u64) -> bool {
        if self.dropped > since {
            return !memory.is_empty();
        }
        self.changes
            .iter()
            .filter(|c| c.count > since)
            .any(|c| was_sent_key(memory, &c.users, c.device))
    }
}

/// Our own addresses, as upstream's `getOwnJids` (`creds.me.id`, `creds.me.lid`).
fn own_jids(credentials: &Credentials) -> Vec<String> {
    credentials
        .me
        .iter()
        .flat_map(|me| [Some(me.id.clone()), me.lid.clone()])
        .flatten()
        .filter(|s| !s.is_empty())
        .collect()
}

/// Every known PN and LID of `jids`, from the store only.
fn resolve_users(mapping: &crate::signal::mapping::Store, jids: &[String]) -> Users {
    let mut users = Users::new();
    for jid in jids {
        let user = jid::normalized_user(jid);
        if user.is_empty() || users.contains(&user) {
            continue;
        }
        users.insert(user.clone());
        let alternate = if is_lid(&user) {
            mapping.get_pn_for_lid(&user)
        } else if Jid::parse(&user).is_some_and(|j| j.is_pn_user()) {
            mapping.get_lid_for_pn(&user)
        } else {
            Ok(None)
        };
        match alternate {
            Ok(Some(alternate)) => {
                let alternate = jid::normalized_user(&alternate);
                if !alternate.is_empty() {
                    users.insert(alternate);
                }
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(?error, jid = %user, "failed to map a group member")
            }
        }
    }
    users
}

impl Socket {
    fn group_keys(&self) -> Result<std::sync::MutexGuard<'_, State>, Error> {
        self.inner.group_keys.lock().map_err(|_| Error::Task)
    }
    /// Every known PN and LID of the given addresses (upstream's `resolveUsers`, without USync).
    pub(super) async fn group_key_users(&self, jids: &[String]) -> Users {
        self.group_key_users_each(vec![jids.to_vec()])
            .await
            .pop()
            .unwrap_or_default()
    }
    /// [`group_key_users`](Self::group_key_users) for several lists, in one blocking call.
    async fn group_key_users_each(&self, lists: Vec<Vec<String>>) -> Vec<Users> {
        let mapping = self.inner.decryptor.direct.lid_mapping().clone();
        let count = lists.len();
        tokio::task::spawn_blocking(move || {
            lists
                .iter()
                .map(|jids| resolve_users(&mapping, jids))
                .collect::<Vec<_>>()
        })
        .await
        .unwrap_or_else(|_| vec![Users::new(); count])
    }
    /// Replaces our key in one group, under the relay lock the caller holds.
    async fn replace_group_key_locked(&self, group: &str, own: Vec<String>) -> Result<(), Error> {
        let store = self.inner.store.clone();
        let group_owned = group.to_owned();
        let result = tokio::task::spawn_blocking(move || {
            relay::Repository::new(store)
                .transaction(&[], |tx| tx.replace_own_sender_key(&group_owned, &own))
        })
        .await
        .map_err(|_| Error::Task)?;
        let mut state = self.group_keys()?;
        match result {
            Ok(()) => {
                tracing::debug!(group, "replaced our group sender key");
                state.unsaved.remove(group);
                state.departures.remove(group);
                Ok(())
            }
            Err(error) => {
                state.unsaved.insert(group.to_owned());
                Err(error.into())
            }
        }
    }
    async fn read_memories(
        &self,
        groups: Option<&str>,
    ) -> Result<Vec<(String, BTreeMap<String, bool>)>, Error> {
        let store = self.inner.store.clone();
        let only = groups.map(str::to_owned);
        tokio::task::spawn_blocking(move || {
            relay::Repository::new(store).transaction(&[], |tx| {
                let chats = match only {
                    Some(group) => vec![group],
                    None => tx.sender_key_memory_chats()?,
                };
                let mut memories = vec![];
                for chat in chats {
                    if Jid::parse(&chat).is_some_and(|j| j.is_group()) {
                        let memory = tx.sender_key_memory(&chat)?;
                        memories.push((chat, memory));
                    }
                }
                Ok(memories)
            })
        })
        .await
        .map_err(|_| Error::Task)?
        .map_err(Error::from)
    }
    /// Replaces the key in every group where the user has it on `device`, or
    /// on any device (upstream's `rotateForUser`). Failures only log; the next
    /// send to a group checks the change again.
    pub(super) async fn rotate_group_keys_for_user(&self, jids: &[String], device: Option<u16>) {
        let users = self.group_key_users(jids).await;
        if users.is_empty() {
            return;
        }
        let mapping = self.inner.decryptor.direct.lid_mapping().clone();
        let mut lookups = vec![];
        {
            let Ok(mut state) = self.group_keys() else {
                return;
            };
            let change = state.record(&users, device);
            state.track_unmapped(&users, device);
            if !is_mapped(&users) {
                for user in &users {
                    if !mapping.has_conflicting_rows(user) {
                        continue;
                    }
                    // upstream v7.4.0 (557878e85b): any group can list them
                    // under an address we don't know, so each gets a new key
                    state.dropped = state.dropped.max(change);
                    if is_pn(user) {
                        lookups.push(user.clone());
                    }
                }
            }
        }
        // With WhatsApp's answer later changes are clear again. Nothing waits for it.
        for user in lookups {
            let socket = self.clone();
            tokio::spawn(async move {
                if let Err(error) = socket
                    .resolve_lid_mappings(std::slice::from_ref(&user))
                    .await
                {
                    tracing::warn!(
                        %error,
                        jid = %user,
                        "failed to look up the LID of a changed group member"
                    );
                }
            });
        }
        let Ok(credentials) = super::load_credentials(self.inner.store.clone()).await else {
            return;
        };
        let own = own_jids(&credentials);
        let _serial = self.inner.relay_lock.lock().await;
        let memories = match self.read_memories(None).await {
            Ok(memories) => memories,
            Err(error) => {
                tracing::warn!(
                    ?error,
                    "failed to list the groups that have our sender key, checking them on the next send"
                );
                return;
            }
        };
        for (group, memory) in memories {
            if was_sent_key(&memory, &users, device)
                && let Err(error) = self.replace_group_key_locked(&group, own.clone()).await
            {
                tracing::warn!(?error, group, "failed to replace our group sender key");
            }
        }
    }
    /// Forgets that these users hold the key (a community announcement
    /// group, upstream's `forgetNow`), under the relay lock the caller holds.
    async fn forget_group_key_users_locked(&self, group: &str, users: &Users) -> Result<(), Error> {
        let store = self.inner.store.clone();
        let group = group.to_owned();
        let users = users.clone();
        tokio::task::spawn_blocking(move || {
            relay::Repository::new(store).transaction(&[], |tx| {
                let memory = tx.sender_key_memory(&group)?;
                if !was_sent_key(&memory, &users, None) {
                    return Ok(());
                }
                let kept = memory
                    .into_iter()
                    .filter(|(jid, _)| !users.contains(&jid::normalized_user(jid)))
                    .collect();
                tx.save_sender_key_memory(&group, kept)
            })
        })
        .await
        .map_err(|_| Error::Task)?
        .map_err(Error::from)
    }
    /// Members left a group or were removed (upstream's
    /// `rotateForParticipants`); a number change replaces the key always
    /// (`rotateGroup`). Learn the notification's pairs before calling this.
    pub(super) async fn rotate_group_key_after_change(
        &self,
        group: &str,
        child: &crate::binary::BinaryNode,
        node: &crate::binary::BinaryNode,
    ) -> Result<(), Error> {
        if !Jid::parse(group).is_some_and(|j| j.is_group()) {
            return Ok(());
        }
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let own = own_jids(&credentials);
        match child.tag.as_str() {
            "modify" => {
                let _serial = self.inner.relay_lock.lock().await;
                self.replace_group_key_locked(group, own).await
            }
            "remove" | "leave" => {
                let mut jids: Vec<String> = child
                    .children("participant")
                    .flat_map(|p| {
                        ["jid", "phone_number", "lid"]
                            .into_iter()
                            .filter_map(|name| p.attrs.get(name).cloned())
                    })
                    .collect();
                if child.children("participant").next().is_none() {
                    jids = ["participant", "participant_pn"]
                        .into_iter()
                        .filter_map(|name| node.attrs.get(name).cloned())
                        .collect();
                }
                jids.retain(|j| !j.is_empty());
                let members = self
                    .group_key_users_each(jids.iter().map(|j| vec![j.clone()]).collect())
                    .await;
                let users: Users = members.iter().flatten().cloned().collect();
                // our own devices may not be listed. If we left, start with a new key when we are back
                let is_me = own.iter().any(|j| users.contains(&jid::normalized_user(j)));
                // they can have the key under an address that we don't know
                // (upstream v7.4.0, e639c90a54)
                let mapping = self.inner.decryptor.direct.lid_mapping().clone();
                let is_unsure = !is_me
                    && members
                        .iter()
                        .filter(|m| !is_mapped(m))
                        .any(|m| m.iter().any(|u| mapping.has_conflicting_rows(u)));
                let community = {
                    let mut state = self.group_keys()?;
                    if !is_me {
                        for member in members.iter().filter(|m| !is_mapped(m)) {
                            state.add_departures(group, member);
                        }
                    }
                    state.community_announce.contains(group)
                };
                let _serial = self.inner.relay_lock.lock().await;
                if community && !is_me {
                    return self.forget_group_key_users_locked(group, &users).await;
                }
                let memory = self.read_memories(Some(group)).await?;
                let holds = memory.first().is_some_and(|(_, memory)| {
                    was_sent_key(memory, &users, None) || (is_unsure && !memory.is_empty())
                });
                if is_me || holds {
                    self.replace_group_key_locked(group, own).await?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
    /// Remembers the group type, which a notification does not include.
    pub(super) fn set_community_announce(&self, group: &str, community_announce: bool) {
        if let Ok(mut state) = self.group_keys() {
            if community_announce {
                state.community_announce.insert(group.to_owned());
            } else {
                state.community_announce.remove(group);
            }
        }
    }
    /// Before a send to a group reads who holds the key (upstream's
    /// `getMemoryForSend`), under the relay lock the caller holds: replaces
    /// the key when a change was missed.
    pub(super) async fn check_group_key_before_send(&self, group: &str) -> Result<(), Error> {
        self.resolve_unmapped_users().await;
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let own = own_jids(&credentials);
        // members who left while we knew one of their addresses
        let departures = self
            .group_keys()?
            .departures
            .get(group)
            .cloned()
            .unwrap_or_default();
        for user in departures {
            let users = self.group_key_users(std::slice::from_ref(&user)).await;
            if !is_mapped(&users) {
                continue;
            }
            let community = self.group_keys()?.community_announce.contains(group);
            if community {
                self.forget_group_key_users_locked(group, &users).await?;
            } else {
                let memory = self.read_memories(Some(group)).await?;
                if memory
                    .first()
                    .is_some_and(|(_, m)| was_sent_key(m, &users, None))
                {
                    self.replace_group_key_locked(group, own.clone()).await?;
                }
            }
            if let Some(left) = self.group_keys()?.departures.get_mut(group) {
                left.remove(&user);
            }
        }
        // changes that come in from here on are checked by the next send
        let (count, since, unsaved) = {
            let state = self.group_keys()?;
            (
                state.count,
                state.checked.get(group).copied().unwrap_or(0),
                state.unsaved.contains(group),
            )
        };
        if unsaved {
            self.replace_group_key_locked(group, own).await?;
        } else if count > since {
            let memory = self.read_memories(Some(group)).await?;
            let changed = {
                let state = self.group_keys()?;
                memory
                    .first()
                    .is_some_and(|(_, m)| state.changed_since(m, since))
            };
            if changed {
                self.replace_group_key_locked(group, own).await?;
            }
        }
        self.group_keys()?.checked.insert(group.to_owned(), count);
        Ok(())
    }
    /// Records the changes of users whose other address we learned in the meantime.
    async fn resolve_unmapped_users(&self) {
        let Ok(users) = self
            .group_keys()
            .map(|s| s.unmapped.keys().cloned().collect::<Vec<_>>())
        else {
            return;
        };
        if users.is_empty() {
            return;
        }
        let resolved = self
            .group_key_users_each(users.iter().map(|u| vec![u.clone()]).collect())
            .await;
        let Ok(mut state) = self.group_keys() else {
            return;
        };
        for resolved in resolved {
            if !is_mapped(&resolved) {
                continue;
            }
            let devices: BTreeSet<Option<u16>> = resolved
                .iter()
                .filter_map(|u| state.unmapped.remove(u))
                .flatten()
                .collect();
            for device in devices {
                state.record(&resolved, device);
            }
        }
        let State {
            unmapped,
            unmapped_order,
            ..
        } = &mut *state;
        unmapped_order.retain(|user| unmapped.contains_key(user));
    }
    /// Whether a device was given our current key, so that a resent message
    /// may carry it again (upstream 53e1d2bc's `hasCurrentKey`). Someone who
    /// left can still ask for an older message.
    pub(super) async fn has_current_group_key(
        &self,
        group: &str,
        device: &str,
    ) -> Result<bool, Error> {
        let users = self.group_key_users(&[device.to_owned()]).await;
        let memory = self.read_memories(Some(group)).await?;
        // only the devices that hold it: one listed with `false` gets it
        // with the next message, not with a resend
        Ok(memory.first().is_some_and(|(_, m)| {
            let holders = m
                .iter()
                .filter(|(_, has)| **has)
                .map(|(jid, has)| (jid.clone(), *has))
                .collect();
            was_sent_key(&holders, &users, Some(device_of(device)))
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn users(list: &[&str]) -> Users {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn a_key_was_sent_per_user_and_device() {
        let memory: BTreeMap<_, _> = [
            ("100:2@lid".to_string(), true),
            ("200@lid".to_string(), false),
        ]
        .into();
        assert!(was_sent_key(&memory, &users(&["100@lid"]), None));
        assert!(was_sent_key(&memory, &users(&["100@lid"]), Some(2)));
        assert!(!was_sent_key(&memory, &users(&["100@lid"]), Some(0)));
        // listed with `false`: it may have the key all the same (f041281633)
        assert!(was_sent_key(&memory, &users(&["200@lid"]), None));
        assert!(!was_sent_key(&memory, &users(&["300@lid"]), None));
        assert!(!was_sent_key(
            &memory,
            &users(&["100@s.whatsapp.net"]),
            None
        ));
    }

    #[test]
    fn a_send_sees_only_changes_since_its_last_check() {
        let mut state = State::default();
        let memory: BTreeMap<_, _> = [("100:2@lid".to_string(), true)].into();
        let at = state.record(&users(&["100@lid"]), Some(2));
        assert!(state.changed_since(&memory, at - 1));
        assert!(!state.changed_since(&memory, at));
        state.record(&users(&["100@lid"]), Some(3));
        assert!(!state.changed_since(&memory, at));
    }

    #[test]
    fn a_dropped_change_replaces_every_held_key() {
        let mut state = State::default();
        for n in 0..=MAX_TRACKED {
            state.record(&users(&[&format!("{n}@lid")]), None);
        }
        let memory: BTreeMap<_, _> = [("999999@lid".to_string(), true)].into();
        assert!(state.changed_since(&memory, 0));
        assert!(!state.changed_since(&BTreeMap::new(), 0));
        // a device to get the key again may have it all the same (f041281633)
        let asked: BTreeMap<_, _> = [("999999@lid".to_string(), false)].into();
        assert!(state.changed_since(&asked, 0));
    }

    #[test]
    fn only_users_known_by_one_address_are_tracked() {
        let mut state = State::default();
        state.track_unmapped(&users(&["100@lid", "1@s.whatsapp.net"]), None);
        assert!(state.unmapped.is_empty());
        state.track_unmapped(&users(&["100@lid"]), Some(1));
        assert_eq!(state.unmapped["100@lid"], [Some(1)].into());
    }
}
