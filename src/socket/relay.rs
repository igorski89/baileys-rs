use super::{
    Error, Socket, load_credentials,
    retry_recipients::{RecipientSet, Recipients},
};
use crate::{
    binary::{self, BinaryNode, NodeContent},
    devices::Device,
    groups::AddressingMode,
    jid::{self, Jid},
    messages::{self, addon_send},
    privacy, proto, relay,
};
use indexmap::IndexMap;
use std::{
    collections::HashSet,
    time::{SystemTime, UNIX_EPOCH},
};

/// Relay-related AB properties. Defaults match upstream before properties are fetched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerProps {
    pub privacy_token_on_1_to_1: bool,
    pub profile_pic_privacy_token: bool,
    pub lid_trusted_token_issue_to_lid: bool,
    /// AB prop 24941 (upstream master #2438): a 1:1 send to a LID user with
    /// no valid privacy token carries a `<cstoken>`. WA Web default: off.
    pub nct_token_send_enabled: bool,
    /// AB prop 11261 (upstream master #3648): privacy tokens on group create.
    pub privacy_token_on_group_create: bool,
    /// AB prop 11262 (#3648): privacy tokens on adding group participants.
    pub privacy_token_on_group_add: bool,
    /// AB prop 40287 (#3648): privacy tokens on `on_whatsapp` lookups.
    pub privacy_token_on_lookup: bool,
}
impl Default for ServerProps {
    fn default() -> Self {
        Self {
            privacy_token_on_1_to_1: true,
            profile_pic_privacy_token: true,
            lid_trusted_token_issue_to_lid: false,
            nct_token_send_enabled: false,
            privacy_token_on_group_create: false,
            privacy_token_on_group_add: false,
            privacy_token_on_lookup: false,
        }
    }
}
impl ServerProps {
    /// Numeric AB IDs take precedence over named aliases; absent values keep their state.
    pub fn apply(&mut self, props: &IndexMap<String, String>) {
        for (id, name, target) in [
            (
                "10518",
                "privacy_token_sending_on_all_1_on_1_messages",
                &mut self.privacy_token_on_1_to_1,
            ),
            (
                "9666",
                "profile_scraping_privacy_token_in_photo_iq",
                &mut self.profile_pic_privacy_token,
            ),
            (
                "14303",
                "lid_trusted_token_issue_to_lid",
                &mut self.lid_trusted_token_issue_to_lid,
            ),
            (
                "24941",
                "wa_nct_token_send_enabled",
                &mut self.nct_token_send_enabled,
            ),
            (
                "11261",
                "privacy_token_sending_on_group_create",
                &mut self.privacy_token_on_group_create,
            ),
            (
                "11262",
                "privacy_token_sending_on_group_participant_add",
                &mut self.privacy_token_on_group_add,
            ),
            (
                "40287",
                "web_usync_privacy_hints",
                &mut self.privacy_token_on_lookup,
            ),
        ] {
            if let Some(value) = props.get(id).or_else(|| props.get(name)) {
                *target = value == "true" || value == "1";
            }
        }
    }
}
impl ServerProps {
    /// Apply saved settings by number (upstream master #3646's
    /// `applyServerProps`): a setting with a value sets its flag, one
    /// without keeps it.
    pub fn apply_saved(&mut self, values: &std::collections::BTreeMap<String, Option<String>>) {
        for (code, target) in [
            ("10518", &mut self.privacy_token_on_1_to_1),
            ("9666", &mut self.profile_pic_privacy_token),
            ("14303", &mut self.lid_trusted_token_issue_to_lid),
            ("24941", &mut self.nct_token_send_enabled),
            ("11261", &mut self.privacy_token_on_group_create),
            ("11262", &mut self.privacy_token_on_group_add),
            ("40287", &mut self.privacy_token_on_lookup),
        ] {
            if let Some(Some(value)) = values.get(code) {
                *target = value == "true" || value == "1";
            }
        }
    }
}
/// Options for explicit relay; automatic resend caching remains pending.
#[derive(Debug, Clone)]
pub struct RelayOptions {
    pub message_id: Option<String>,
    pub stanza: relay::StanzaOptions,
    /// Controls group/status discovery. Direct sends use the cache, matching upstream.
    pub use_user_devices_cache: bool,
    pub use_cached_group_metadata: bool,
    pub cached_group_metadata: Option<crate::groups::Metadata>,
    pub status_jid_list: Vec<String>,
    /// The `<enc>` mediatype instead of the message's own: a scheduled
    /// message is sent with that of the message inside it (upstream 7.2.4).
    pub enc_media_type: Option<String>,
    /// Wait for the server's ack and fail when it carries an error, a timeout
    /// (408) or a lost connection (428); used by scheduled sends (upstream
    /// 7.2.4's `awaitServerAck`). A second send with the same ID waiting for
    /// its ack fails with 409.
    pub await_server_ack: bool,
    /// Mark a channel post as for subscribers only (upstream 7.3.1's
    /// `newsletterSubscriberOnly`).
    pub newsletter_subscriber_only: bool,
    /// Mark a group send as a group status, `<meta is_group_status="true">`
    /// (upstream 7.3.1's `groupStatus`, #3032). A wrapped post is marked
    /// without it; a reaction or delete of a group status needs it.
    pub group_status: bool,
}
impl Default for RelayOptions {
    fn default() -> Self {
        Self {
            message_id: None,
            stanza: Default::default(),
            use_user_devices_cache: true,
            use_cached_group_metadata: true,
            cached_group_metadata: None,
            status_jid_list: vec![],
            enc_media_type: None,
            await_server_ack: false,
            newsletter_subscriber_only: false,
            group_status: false,
        }
    }
}
#[derive(Default)]
pub(super) struct RelayState {
    pub props: ServerProps,
    pub in_flight: HashSet<String>,
    pub sent_recipients: super::retry_recipients::SentRecipients,
    /// Upstream master #3483: 1:1 messages sent again to devices they
    /// missed, so an error ack of the first send doesn't mark them failed.
    pub sent_to_missed: Recent<super::channels::Key>,
    /// IDs of messages we revoked, which are not sent to missed devices.
    pub revoked: Recent<String>,
}
/// The last 1024 entries, as upstream's `OnDemandLRU(1024)`.
#[derive(Debug, Default)]
pub(super) struct Recent<T: std::hash::Hash + Eq>(indexmap::IndexSet<T>);
impl<T: std::hash::Hash + Eq> Recent<T> {
    pub fn insert(&mut self, value: T) {
        self.0.shift_remove(&value);
        self.0.insert(value);
        if self.0.len() > 1024 {
            self.0.shift_remove_index(0);
        }
    }
    pub fn contains(&self, value: &T) -> bool {
        self.0.contains(value)
    }
    pub fn remove(&mut self, value: &T) {
        self.0.shift_remove(value);
    }
}
/// A 1:1 send that the server may answer with a `phash` (upstream master
/// #3483): what is needed to send it again to the devices it missed.
#[derive(Debug, Clone)]
pub(super) struct MissedSend {
    pub destination: String,
    pub id: String,
    pub users: Vec<String>,
    pub sent_to: HashSet<String>,
    pub message: proto::Message,
    pub options: RelayOptions,
}
struct Issuing {
    socket: Socket,
    jid: String,
}
impl Drop for Issuing {
    fn drop(&mut self) {
        if let Ok(mut state) = self.socket.inner.relay_state.lock() {
            state.in_flight.remove(&self.jid);
        }
    }
}
fn now() -> Result<u64, Error> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Config)?
        .as_secs())
}
impl Socket {
    pub fn server_props(&self) -> Result<ServerProps, Error> {
        Ok(self
            .inner
            .relay_state
            .lock()
            .map_err(|_| Error::Task)?
            .props)
    }
    pub fn apply_server_props(
        &self,
        props: &IndexMap<String, String>,
    ) -> Result<ServerProps, Error> {
        let mut state = self.inner.relay_state.lock().map_err(|_| Error::Task)?;
        state.props.apply(props);
        Ok(state.props)
    }
    /// Prepare all cipher state atomically, then send. A transport failure retains
    /// committed counters because bytes may already have reached the peer.
    /// Set the account's member label in a group.
    /// `options.show_admin_badge` shows the "Admin" badge next to your name
    /// (upstream master #3363).
    pub async fn update_member_label(
        &self,
        jid: &str,
        label: &str,
        label_options: relay::MemberLabelOptions,
    ) -> Result<String, Error> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| Error::Config)?
            .as_secs() as i64;
        let mut options = RelayOptions::default();
        options
            .stanza
            .additional_nodes
            .push(relay::member_label_meta());
        self.relay_message(
            jid,
            relay::member_label_message(label, now, &label_options),
            options,
        )
        .await
    }
    pub async fn relay_message(
        &self,
        destination: &str,
        message: proto::Message,
        options: RelayOptions,
    ) -> Result<String, Error> {
        // Boxed: the send's state is large for a caller's stack.
        Box::pin(self.relay_message_with(destination, message, options, None, None)).await
    }
    /// [`Self::relay_message`], or with `group_direct` a group send to
    /// these receivers (participant IDs) and our other devices only, with
    /// pairwise sessions, as WA Web sends history bundles (upstream 7.3.1's
    /// internal `groupDirectReceivers`: WAWebSendGroupDirectJob,
    /// FanoutType.GROUP_DIRECT). Only `send_group_history` uses it.
    pub(super) async fn relay_message_with(
        &self,
        destination: &str,
        message: proto::Message,
        mut options: RelayOptions,
        group_direct: Option<&[String]>,
        missed: Option<Vec<Device>>,
    ) -> Result<String, Error> {
        // A phone's vote carries this node; without it the server acks a vote but does not deliver it.
        // Added here, not in send_message, so retry resends carry it too (upstream sends no votes).
        if relay::normalize(Some(&message)).is_some_and(|m| m.poll_update_message.is_some())
            && !options
                .stanza
                .additional_nodes
                .iter()
                .any(|n| n.tag == "meta")
        {
            options.stanza.additional_nodes.push(
                binary::BinaryNode::new("meta")
                    .attr("polltype", "vote")
                    .attr("content_type", "add_on"),
            );
        }
        let _serial = self.inner.relay_lock.lock().await;
        let credentials = load_credentials(self.inner.store.clone()).await?;
        let me = credentials.me_id()?.to_owned();
        let me_lid = credentials
            .me
            .as_ref()
            .and_then(|me| me.lid.clone())
            .filter(|s| !s.is_empty());
        let target = Jid::parse(destination).ok_or(relay::Error::Recipient)?;
        let id = options
            .message_id
            .clone()
            .filter(|s| !s.is_empty())
            .map(Ok)
            .unwrap_or_else(|| messages::generate_id_v2(Some(&me)))?;
        if target.is_newsletter() {
            // Upstream 7.3.1's channel publish, without an upload handle:
            // only `send_message` knows the upload of its own media.
            drop(_serial);
            Box::pin(self.publish_channel(
                destination,
                message,
                &id,
                super::channels::Publish {
                    subscriber_only: options.newsletter_subscriber_only,
                    additional_attributes: options.stanza.additional_attributes.clone(),
                    retry: options.stanza.retry.is_some(),
                    ..Default::default()
                },
            ))
            .await?;
            return Ok(id);
        }
        // Upstream 7.3.1: kept before the send, so a fast add-on reply (a
        // vote, a bot answer) finds it; a retry resend keeps nothing new.
        if options.stanza.retry.is_none() && missed.is_none() {
            self.remember_sent_secret(destination, &id, &message).await;
        }
        let patch = self.inner.patch_message_before_sending.clone();
        if target.is_newsletter() {
            let original = message.clone();
            let patched = tokio::task::spawn_blocking(move || patch.apply(&message, Some(&[])))
                .await
                .map_err(|_| Error::Task)??;
            // The source encodes an array patch as an object with no protobuf fields.
            let patched = match patched {
                relay::Patch::Shared(message) => *message,
                relay::Patch::PerRecipient(_) => Default::default(),
            };
            let node =
                relay::newsletter_stanza(destination, &id, &original, &patched, &options.stanza)?;
            self.send_node(node).await?;
            return Ok(id);
        }
        let group = target.is_group() || destination == jid::STORIES_JID;
        let retry = options.stanza.retry.is_some();
        let group_direct = group_direct.filter(|_| target.is_group() && !retry);
        // Upstream 7.3.1 (64e06c65): a status reaction goes pairwise to the
        // poster and our own devices.
        let status_reaction_key = (destination == jid::STORIES_JID)
            .then(|| super::addon_send::status_reaction_key(&message))
            .flatten();
        let status_reaction = status_reaction_key.is_some();
        // Sent with the sender key: groups and statuses, but not a status
        // reaction sent pairwise.
        let sender_key = group && !status_reaction && group_direct.is_none();
        // Upstream 7.3.1 (#3032): a group status, by the caller's word or the
        // post's wrapper; resends carry the mark again.
        let group_status_send = target.is_group()
            && (options.group_status || messages::status::has_group_status_wrapper(Some(&message)));
        let peer_category = options
            .stanza
            .additional_attributes
            .get("category")
            .is_some_and(|s| s == "peer");
        let reporting_message = if !group && !retry {
            let patch = patch.clone();
            let original = message.clone();
            let destination = destination.to_owned();
            relay::reporting_patch_message(
                tokio::task::spawn_blocking(move || patch.apply(&original, Some(&[destination])))
                    .await
                    .map_err(|_| Error::Task)??,
            )
        } else {
            None
        };
        let mut sender = me.clone();
        // Upstream 7.3.1 (60f09cf7): who a group or status message goes to, so
        // a retry receipt from anyone else is refused.
        let mut retry_users: Option<RecipientSet> = None;
        let mut from_caller = false;
        // The members a group direct send went to.
        let mut direct_receivers: Option<Vec<String>> = None;
        // The users a 1:1 send looked up the devices of (upstream master #3483).
        let mut missed_users: Option<Vec<String>> = None;
        // Upstream 7.2.1 (#3082, 9e02804b): a retry is encrypted once, in the
        // retry block below (WAWebSendMsgCreateDeviceStanza builds one <enc>).
        // Putting the requester into the fan-out as well encrypted it twice;
        // the server rejects that stanza with 479, and the session advances
        // twice. 7.0.2 did the same.
        let devices = if let Some(participant) = &options.stanza.retry {
            Jid::parse(&participant.jid).ok_or(relay::Error::Recipient)?;
            vec![]
        } else if let Some(key) = &status_reaction_key {
            let (devices, users) = self
                .status_reaction_devices(
                    key.as_ref(),
                    &options.status_jid_list,
                    &me,
                    me_lid.as_deref(),
                    options.use_user_devices_cache,
                )
                .await?;
            retry_users = Some(users);
            devices
        } else if group {
            let metadata = if group_direct.is_some() {
                // A group direct send checks its receivers against the
                // live member list, not a list that can lag.
                Some(self.group_metadata(destination).await?)
            } else if target.is_group() {
                match options
                    .cached_group_metadata
                    .take()
                    .filter(|_| options.use_cached_group_metadata)
                {
                    Some(metadata) => {
                        from_caller = true;
                        Some(metadata)
                    }
                    None => Some(self.group_metadata(destination).await?),
                }
            } else {
                None
            };
            let metadata_participants = group_direct
                .and(metadata.as_ref())
                .map(|m| m.participants.clone());
            let mut users = metadata
                .as_ref()
                .map(|m| {
                    m.participants
                        .iter()
                        .filter_map(|p| p.id.clone())
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            if let Some(metadata) = metadata.as_ref().filter(|m| !m.participants.is_empty()) {
                let mut set = RecipientSet::default();
                for p in &metadata.participants {
                    set.add(p.id.as_deref());
                    set.add(p.lid.as_deref());
                    set.add(p.phone_number.as_deref());
                }
                retry_users = Some(set);
            } else if destination == jid::STORIES_JID {
                let mut set = RecipientSet::default();
                for target in &options.status_jid_list {
                    set.add(Some(target));
                }
                retry_users = Some(set);
            }
            // Upstream master #3298: a change missed since the last send
            // replaces our key first. A group direct send uses no sender key.
            if target.is_group() {
                if let Some(metadata) = metadata.as_ref() {
                    self.set_community_announce(destination, metadata.is_community_announce);
                }
                if group_direct.is_none() {
                    self.check_group_key_before_send(destination).await?;
                }
            }
            if let Some(metadata) = metadata {
                if let Some(expiration) = metadata
                    .ephemeral_duration
                    .and_then(|n| n.0)
                    .filter(|n| *n > 0.0)
                {
                    options
                        .stanza
                        .additional_attributes
                        .insert("expiration".into(), expiration.to_string());
                }
                options.stanza.additional_attributes.insert(
                    "addressing_mode".into(),
                    match metadata.addressing_mode {
                        AddressingMode::Pn => "pn",
                        AddressingMode::Lid => "lid",
                    }
                    .into(),
                );
            }
            if destination == jid::STORIES_JID {
                users.extend(options.status_jid_list.clone());
            }
            if let Some(receivers) = group_direct {
                let participants = metadata_participants.as_deref().unwrap_or_default();
                let lid_group = options
                    .stanza
                    .additional_attributes
                    .get("addressing_mode")
                    .is_none_or(|s| s == "lid");
                let me_for_group = jid::normalized_user(match &me_lid {
                    Some(lid) if lid_group => lid,
                    _ => &me,
                });
                // WAWebGroupHistorySendGroupMsgJobUtils: only receivers that
                // are members, plus us. The bundle and its notice already
                // name every receiver, so one that left fails the send.
                let departed: Vec<String> = receivers
                    .iter()
                    .filter(|r| {
                        super::group_history_send::resolve_receivers(
                            std::slice::from_ref(*r),
                            participants,
                        )
                        .is_empty()
                    })
                    .cloned()
                    .collect();
                if !departed.is_empty() {
                    return Err(crate::group_history::Error::Departed(departed).into());
                }
                let recipients =
                    super::group_history_send::resolve_receivers(receivers, participants);
                if recipients.is_empty() {
                    return Err(crate::group_history::Error::Invalid(
                        "no receivers given for a group direct send".into(),
                    )
                    .into());
                }
                let mut set = RecipientSet::default();
                for receiver in &recipients {
                    set.add(Some(receiver));
                }
                for p in participants {
                    let named = [&p.id, &p.lid, &p.phone_number]
                        .into_iter()
                        .flatten()
                        .any(|jid| {
                            recipients
                                .iter()
                                .any(|r| super::group_history_send::same_user(r, jid))
                        });
                    if named {
                        set.add(p.id.as_deref());
                        set.add(p.lid.as_deref());
                        set.add(p.phone_number.as_deref());
                    }
                }
                retry_users = Some(set);
                let mut users = recipients.clone();
                users.push(me_for_group);
                let devices = self
                    .get_usync_devices(&users, options.use_user_devices_cache, false)
                    .await?
                    .into_iter()
                    .filter(|d| {
                        d.jid != me
                            && me_lid.as_deref() != Some(d.jid.as_str())
                            && !is_legacy_bot(&d.jid)
                    })
                    .collect();
                direct_receivers = Some(recipients);
                devices
            } else {
                if options
                    .stanza
                    .additional_attributes
                    .get("addressing_mode")
                    .is_none_or(|s| s.is_empty() || s == "lid")
                {
                    sender = me_lid.clone().unwrap_or_else(|| me.clone());
                }
                // Upstream 7.3.0 (3e43614f): a cached device list can include this
                // socket even when a fresh lookup excludes it.
                let sender_device = Jid::parse(&me).and_then(|j| j.device).unwrap_or(0);
                let mut devices = vec![];
                for device in self
                    .get_usync_devices(&users, options.use_user_devices_cache, false)
                    .await?
                {
                    let own = Jid::parse(&device.jid)
                        .map(|jid| relay::is_own_device(&jid, &me, me_lid.as_deref()))
                        .transpose()?
                        .unwrap_or(false);
                    if device.device.unwrap_or(0) != sender_device || !own {
                        if let Some(set) = retry_users.as_mut() {
                            set.add(Some(&device.jid));
                        }
                        devices.push(device);
                    }
                }
                devices
            }
        } else {
            let own = if target.is_lid_user() {
                me_lid.as_deref().unwrap_or(&me)
            } else {
                &me
            };
            let own = Jid::parse(own).ok_or(relay::Error::Recipient)?;
            let server = if target.is_lid_user() {
                "lid"
            } else {
                "s.whatsapp.net"
            };
            if let Some(missed) = missed.clone() {
                // Upstream master #3483: only the devices the first send missed.
                options
                    .stanza
                    .additional_attributes
                    .insert("device_fanout".into(), "false".into());
                missed
            } else if options
                .stanza
                .additional_attributes
                .get("category")
                .is_some_and(|s| s == "peer")
            {
                let mut devices = vec![Device::from(
                    Jid::parse(&jid::encode(&target.user, server, None, None)).unwrap(),
                )];
                if target.user != own.user {
                    devices.push(Device::from(
                        Jid::parse(&jid::encode(&own.user, server, None, None)).unwrap(),
                    ));
                }
                devices
            } else {
                let sender_server = if target.is_lid_user() && me_lid.is_some() {
                    "lid"
                } else {
                    "s.whatsapp.net"
                };
                let users = vec![
                    jid::encode(&own.user, sender_server, None, None),
                    destination.to_owned(),
                ];
                let devices = self.get_usync_devices(&users, true, false).await?;
                missed_users = Some(users);
                devices
            }
        };
        let recipients = relay::direct_recipients(&devices, &me, me_lid.as_deref())?;
        let required = if sender_key && !retry {
            let store = self.inner.store.clone();
            let destination = destination.to_owned();
            let devices = devices.clone();
            let sender = sender.clone();
            tokio::task::spawn_blocking(move || {
                let repo = relay::Repository::new(store);
                repo.transaction(&[], |tx| {
                    // Upstream master #3364: a damaged own key is replaced by
                    // this send, so every member needs a session for the new
                    // one; #3609: so does a key made because none is stored.
                    let name = crate::signal::SenderKeyName::new(&destination, &sender)?;
                    let mut memory = if destination == jid::STORIES_JID
                        || tx.own_sender_key_unreadable(&name)?
                        || tx.own_sender_key_missing(&name)?
                    {
                        Default::default()
                    } else {
                        tx.sender_key_memory(&destination)?
                    };
                    Ok(relay::sender_key_recipients(&devices, &mut memory, false))
                })
            })
            .await
            .map_err(|_| Error::Task)??
        } else {
            recipients.all.clone()
        };
        // Upstream 7.2.1 (#3089), as WA Web: a failed session fetch does not
        // fail the send. Devices left without a session fail to encrypt and
        // are dropped; the send fails with the fetch error only when no
        // device is left.
        let mut ready = HashSet::new();
        let session_error = match self
            .assert_sessions_ready(&required, false, Some(&mut ready))
            .await
        {
            Ok(_) => None,
            Err(error) => {
                tracing::warn!(
                    ?error,
                    count = required.len(),
                    "could not fetch every session, sending to the devices that have one"
                );
                Some(error)
            }
        };
        if let Some(participant) = &options.stanza.retry {
            // WAWebHandleRetryRequest ensures the requester's session before resending.
            self.assert_sessions(std::slice::from_ref(&participant.jid), false)
                .await?;
        }
        let one_to_one = relay::is_one_to_one(destination, &options.stanza)?;
        if one_to_one && target.is_pn_user() {
            self.resolve_lid_mappings(&[destination.into()]).await?;
        }
        let privacy_repo = privacy::Repository::with_mappings(
            self.inner.store.clone(),
            self.inner.decryptor.direct.lid_mapping().clone(),
        );
        let storage = if one_to_one {
            let repo = privacy_repo.clone();
            let dest = destination.to_owned();
            tokio::task::spawn_blocking(move || repo.storage_jid(&dest))
                .await
                .map_err(|_| Error::Task)??
        } else {
            destination.into()
        };
        let props = self.server_props()?;
        let timestamp = now()?;
        let mut scope = required;
        scope.extend(recipients.all.iter().cloned());
        if let Some(participant) = &options.stanza.retry {
            scope.push(participant.jid.clone());
        }
        let repository = relay::Repository::with_mappings(
            self.inner.store.clone(),
            self.inner.decryptor.direct.lid_mapping().clone(),
        );
        let destination_owned = destination.to_owned();
        let enc_media_type = options.enc_media_type.clone();
        let id_owned = id.clone();
        let storage_owned = storage.clone();
        let recent_message = if !retry && missed.is_none() && self.inner.retry_manager.is_some() {
            Some(message.clone())
        } else {
            None
        };
        let protocol =
            relay::normalize(Some(&message)).is_some_and(|m| m.protocol_message.is_some());
        // The target of a revoke, dropped once the revoke has been sent, so a
        // retry receipt can't get its content (upstream 7.2.0, c10793fa).
        let revoked_key = if retry {
            None
        } else {
            relay::normalize(Some(&message))
                .and_then(|m| m.protocol_message.as_ref())
                .filter(|p| p.r#type == Some(proto::message::protocol_message::Type::Revoke as i32))
                .and_then(|p| p.key.clone())
                .filter(|k| k.id.as_deref().is_some_and(|id| !id.is_empty()))
        };
        let revoked_id = revoked_key.as_ref().and_then(|k| k.id.clone());
        let missed_send = missed_users
            .filter(|_| one_to_one && !retry && !target.is_bot() && !target.is_meta_ai())
            .map(|users| MissedSend {
                destination: destination.to_owned(),
                id: id.clone(),
                users,
                sent_to: devices.iter().map(|d| d.jid.clone()).collect(),
                message: message.clone(),
                options: RelayOptions {
                    message_id: Some(id.clone()),
                    await_server_ack: false,
                    ..options.clone()
                },
            });
        let direct_send = direct_receivers.is_some();
        // Upstream 7.3.1 sends a bundle as media (`getMediaType`:
        // `group_history`). Only group direct sends and their resends are
        // marked here, so a bundle relayed by hand goes as before.
        if direct_send && relay::message_type(Some(&message)) == "text" {
            options
                .stanza
                .additional_attributes
                .insert("type".into(), "media".into());
        }
        // Upstream 53e1d2bc (with #3298): a resend carries our group key
        // only to a device listed as holding the current one; someone who
        // left can still ask for an older message.
        let retry_without_key = match &options.stanza.retry {
            Some(participant) if target.is_group() => {
                !self
                    .has_current_group_key(destination, &participant.jid)
                    .await?
            }
            _ => false,
        };
        let (me_owned, me_lid_owned) = (me.clone(), me_lid.clone());
        // Upstream master #3458: a device whose session was there when the
        // send looked but is gone at the encryption (deleted meanwhile) gets
        // it set up again, and the whole fan-out is encrypted once more, so
        // that device still gets the message. The first try is rolled back,
        // so nothing it encrypted is kept; the patch hook runs again.
        let mut ready = Some(std::sync::Arc::new(ready));
        let mut session_error = session_error;
        let attempt = loop {
            let check = ready.take().unwrap_or_default();
            let (repository, scope, message, enc_media_type, destination_owned) = (
                repository.clone(),
                scope.clone(),
                message.clone(),
                enc_media_type.clone(),
                destination_owned.clone(),
            );
            let (patch, mut reporting_message, sender, devices, me, me_lid) = (
                patch.clone(),
                reporting_message.clone(),
                sender.clone(),
                devices.clone(),
                me.clone(),
                me_lid.clone(),
            );
            let (recipients, options, storage_owned, id_owned, credentials) = (
                recipients.clone(),
                options.clone(),
                storage_owned.clone(),
                id_owned.clone(),
                credentials.clone(),
            );
            let result = tokio::task::spawn_blocking(move || {
                repository.transaction_with(&scope, |tx| {
                    let lost = |failures: &[relay::RecipientFailure]| {
                        failures
                            .iter()
                            .filter(|f| {
                                matches!(
                                    f.error,
                                    relay::Error::Signal(crate::signal::Error::NoSession)
                                ) && check.contains(&f.jid)
                            })
                            .map(|f| f.jid.clone())
                            .collect::<Vec<_>>()
                    };
                    let mut gone: Vec<String> = vec![];
                    (|| -> Result<Result<_, Vec<String>>, relay::Error> {
                        let mut attrs = relay::encrypted_attributes(&message);
                        if let Some(media) = enc_media_type.as_ref().filter(|m| !m.is_empty()) {
                            attrs.insert("mediatype".into(), media.clone());
                        }
                        let dsm = relay::device_sent_message(&destination_owned, &message);
                        let mut content = vec![];
                        let mut participants = vec![];
                        // Rust-only: a retry resend carries the device identity only
                        // with a pkmsg, as every other send does. Upstream adds it to
                        // every resend; the server acks a `msg` resend with it but never
                        // delivers it (lab check of 2026-12-26).
                        let mut include_identity = false;
                        if sender_key && !retry {
                            let patched = match patch.apply(&message, None)? {
                                relay::Patch::Shared(message) => *message,
                                relay::Patch::PerRecipient(_) => {
                                    return Err(relay::Error::Patch(
                                        "Per-jid patching is not supported in groups".into(),
                                    ));
                                }
                            };
                            reporting_message = Some(patched.clone());
                            let nodes = match tx.group_fanout_patched(
                                relay::GroupFanout {
                                    destination: &destination_owned,
                                    sender: &sender,
                                    message: &patched,
                                    devices: &devices,
                                    me: &me,
                                    me_lid: me_lid.as_deref(),
                                    extra_attrs: &attrs,
                                },
                                |message, recipients| patch.apply(message, Some(recipients)),
                            ) {
                                Err(relay::Error::AllEncryptionsFailed { failures }) => {
                                    gone.extend(lost(&failures));
                                    if !gone.is_empty() {
                                        return Ok(Err(std::mem::take(&mut gone)));
                                    }
                                    return Err(relay::Error::AllEncryptionsFailed { failures });
                                }
                                other => other?,
                            };
                            gone.extend(lost(&nodes.participants.failures));
                            if !gone.is_empty() {
                                return Ok(Err(std::mem::take(&mut gone)));
                            }
                            content.push(nodes.encrypted);
                            include_identity |= nodes.participants.should_include_device_identity;
                            log_encrypt_failures(
                                nodes.participants.nodes.len(),
                                &nodes.participants.failures,
                            );
                            participants.extend(nodes.participants.nodes);
                        } else {
                            // Empty on a retry: the requester is encrypted to below.
                            // Upstream 7.3.0 (6d0b4a92): a peer control message goes to our
                            // phone as it is; only an ordinary copy is wrapped.
                            let own_payload = if peer_category { &message } else { &dsm };
                            for (targets, payload, override_dsm) in [
                                (&recipients.own, own_payload, None),
                                (&recipients.other, &message, Some(&dsm)),
                            ] {
                                // Upstream 7.2.2 (#3101): our other devices only get a copy,
                                // unless they are the destination.
                                let copy = override_dsm.is_none() && !recipients.other.is_empty();
                                // An error of the caller's patch hook still fails the send.
                                let mut patch_failed = false;
                                let result = relay::create_participant_nodes_patched(
                                    relay::Fanout {
                                        recipients: targets,
                                        message: payload,
                                        me: &me,
                                        me_lid: me_lid.as_deref(),
                                        extra_attrs: &attrs,
                                        device_sent_message: override_dsm,
                                    },
                                    tx,
                                    |message, recipients| {
                                        patch
                                            .apply(message, Some(recipients))
                                            .inspect_err(|_| patch_failed = true)
                                    },
                                );
                                match &result {
                                    Ok(nodes) => gone.extend(lost(&nodes.failures)),
                                    Err(relay::Error::AllEncryptionsFailed { failures }) => {
                                        gone.extend(lost(failures));
                                    }
                                    Err(_) => {}
                                }
                                if result.is_err() && !gone.is_empty() && !patch_failed {
                                    return Ok(Err(std::mem::take(&mut gone)));
                                }
                                let nodes = match result {
                                    Err(relay::Error::AllEncryptionsFailed { failures })
                                        if copy && !patch_failed =>
                                    {
                                        relay::ParticipantNodes {
                                            failures,
                                            ..Default::default()
                                        }
                                    }
                                    other => other?,
                                };
                                include_identity |= nodes.should_include_device_identity;
                                log_encrypt_failures(nodes.nodes.len(), &nodes.failures);
                                participants.extend(nodes.nodes);
                            }
                            // WAWebSendMsgCreateFanoutStanza / WAWebStatusPublishRequestArgs:
                            // a pairwise status reaction carries an empty skmsg <enc>.
                            if !gone.is_empty() {
                                return Ok(Err(std::mem::take(&mut gone)));
                            }
                            if status_reaction && !retry {
                                content.push(
                                    BinaryNode::new("enc").attr("v", "2").attr("type", "skmsg"),
                                );
                            }
                            // WAWebSendMsgCreateFanoutStanza adds an empty skmsg <enc>,
                            // with the message's attributes, to a group direct send.
                            if direct_send {
                                let mut enc =
                                    BinaryNode::new("enc").attr("v", "2").attr("type", "skmsg");
                                enc.attrs.extend(attrs.clone());
                                content.push(enc);
                            }
                        }
                        if let Some(participant) = &options.stanza.retry {
                            // Pairwise sends never carried the sender key, so their
                            // resends don't either (upstream 7.3.0, 535baf0d).
                            let pairwise = status_reaction
                                || relay::retry_is_pairwise(&destination_owned, &message)?;
                            let distribution = if pairwise || retry_without_key {
                                relay::RetryDistribution {
                                    bytes: None,
                                    warning: None,
                                }
                            } else {
                                relay::retry_distribution(
                                    tx,
                                    &destination_owned,
                                    &me,
                                    me_lid.as_deref(),
                                )?
                            };
                            if let Some(error) = distribution.warning {
                                tracing::warn!(
                                    ?error,
                                    jid = %destination_owned,
                                    "failed to build SKDM for retry, sending without it"
                                );
                            }
                            let payload = relay::retry_payload_with(
                                &destination_owned,
                                &message,
                                &participant.jid,
                                &me,
                                me_lid.as_deref(),
                                distribution.bytes.as_deref(),
                                &patch,
                                pairwise,
                            )?;
                            let enc = relay::encrypt_retry(participant, &payload, &attrs, tx)?;
                            include_identity |= enc.attrs.get("type").is_some_and(|t| t == "pkmsg");
                            content.push(enc);
                        }
                        let (token, sender_timestamp) = if one_to_one {
                            tx.privacy_token(&storage_owned, timestamp)?
                        } else {
                            (None, None)
                        };
                        let report_bytes = if !retry
                            && reporting_message.as_ref().is_some_and(|message| {
                                message
                                    .message_context_info
                                    .as_ref()
                                    .is_some_and(|context| context.message_secret.is_some())
                                    && crate::reporting::should_include_token(message)
                            }) {
                            match messages::encode(reporting_message.as_ref().unwrap()) {
                                Ok(bytes) => Some(bytes),
                                Err(error) => {
                                    tracing::warn!(
                                        ?error,
                                        jid = %destination_owned,
                                        "failed to attach reporting token"
                                    );
                                    None
                                }
                            }
                        } else {
                            None
                        };
                        let mut assembled = relay::assemble(relay::Stanza {
                            destination: &destination_owned,
                            id: &id_owned,
                            message: &message,
                            me: &me,
                            me_lid: me_lid.as_deref(),
                            options: &options.stanza,
                            content,
                            participants,
                            include_device_identity: include_identity,
                            account: credentials.account.as_ref(),
                            reporting: report_bytes
                                .as_deref()
                                .map(|b| (reporting_message.as_ref().unwrap(), b)),
                            privacy_token: token.as_deref(),
                            privacy_token_on_1_to_1: props.privacy_token_on_1_to_1,
                            cstoken: crate::privacy::cstoken(
                                one_to_one && props.nct_token_send_enabled,
                                credentials.nct_salt.as_deref(),
                                &destination_owned,
                                &storage_owned,
                                &me,
                                me_lid.as_deref(),
                            ),
                        })?;
                        // Upstream 7.3.1 marks these on the stanza, read from the
                        // message, so a resend is marked as the first send was.
                        if let Some(NodeContent::Children(children)) = &mut assembled.node.content {
                            // A retry of a poll is marked as its first send was
                            // (upstream master, `isRetryResend && getPollCreationMessage`).
                            let attrs = if retry && is_poll_creation(&message) {
                                Some(vec![("polltype", "creation".to_owned())])
                            } else {
                                addon_send::poll_add_option_meta_attrs(Some(&message))
                                    .map(|attrs| {
                                        attrs.into_iter().map(|(k, v)| (k, v.to_owned())).collect()
                                    })
                                    .or_else(|| addon_send::addon_meta_attrs(Some(&message)))
                            };
                            if let Some(attrs) = attrs {
                                let attrs: Vec<(&str, &str)> =
                                    attrs.iter().map(|(k, v)| (*k, v.as_str())).collect();
                                addon_send::merge_meta(children, &attrs);
                            }
                            if group_status_send {
                                addon_send::merge_meta(children, &[("is_group_status", "true")]);
                            }
                            if status_reaction {
                                addon_send::merge_meta(children, &[("content_type", "add_on")]);
                            }
                        }
                        if let Some(error) = assembled.reporting_error {
                            tracing::warn!(
                                ?error,
                                jid = %destination_owned,
                                "failed to attach reporting token"
                            );
                        }
                        binary::encode(&assembled.node)?;
                        Ok(Ok((assembled.node, sender_timestamp)))
                    })()
                    .map_err(Attempt::Relay)?
                    .map_err(Attempt::Gone)
                })
            })
            .await
            .map_err(|_| Error::Task)?;
            match result {
                Err(Attempt::Gone(lost)) => {
                    tracing::warn!(jids = ?lost, "setting up sessions that are gone");
                    if let Err(error) = self.assert_sessions(&lost, false).await {
                        session_error = Some(error);
                    }
                }
                other => break other,
            }
        };
        let (node, sender_timestamp) = attempt.map_err(|error| match (error, session_error) {
            (Attempt::Relay(relay::Error::AllEncryptionsFailed { .. }), Some(fetch)) => fetch,
            (Attempt::Relay(error), _) => error.into(),
            (Attempt::Gone(_), _) => unreachable!("a second try checks no devices"),
        })?;
        // Every receiver needs a device node, or the bundle would name a
        // receiver it never reached; our own devices may all fail.
        if let Some(receivers) = &direct_receivers {
            // Upstream #3567: compared by account, not by the digits alone.
            let user = |jid: &str| {
                Some(super::group_history_send::group_direct_account(jid))
                    .filter(|account| !account.is_empty())
            };
            let delivered: HashSet<_> = node
                .child("participants")
                .map(|p| {
                    p.all_children()
                        .iter()
                        .filter_map(|to| to.attrs.get("jid").and_then(|jid| user(jid)))
                        .collect()
                })
                .unwrap_or_default();
            let mine = [Some(me_owned.as_str()), me_lid_owned.as_deref()]
                .into_iter()
                .flatten()
                .filter_map(user)
                .collect::<Vec<_>>();
            let undelivered: Vec<String> = receivers
                .iter()
                .filter(|r| user(r).is_none_or(|u| !mine.contains(&u) && !delivered.contains(&u)))
                .cloned()
                .collect();
            if !undelivered.is_empty() {
                return Err(crate::group_history::Error::Undelivered(undelivered).into());
            }
        }
        // Upstream 7.3.1 tracks every first send that is no edit, so that a
        // message associated with it can wait for its ACK.
        let tracked = if retry || missed.is_some() || node.attrs.contains_key("edit") {
            None
        } else {
            let to = node.attrs.get("to").cloned().unwrap_or_default();
            self.track_chat_send(&to, &id)?
        };
        if let (Some((_, pending)), Some(send)) = (&tracked, missed_send) {
            pending.set_missed(send);
        }
        // Upstream master #3483: a revoked message is not sent to devices it
        // missed; a revoke that fails to go out leaves it to them.
        if let Some(revoked) = revoked_id.as_ref() {
            self.inner
                .relay_state
                .lock()
                .map_err(|_| Error::Task)?
                .revoked
                .insert(revoked.clone());
        }
        let forget_revoke = |error: Error| {
            if let Some(revoked) = &revoked_id
                && let Ok(mut state) = self.inner.relay_state.lock()
            {
                state.revoked.remove(revoked);
            }
            error
        };
        // A send that failed ends its entry.
        let untrack = |error: Error| {
            if let Some((key, pending)) = &tracked {
                self.untrack_chat_send(key, pending);
            }
            forget_revoke(error)
        };
        if options.await_server_ack {
            // The ack carries the message ID, so it answers a query. Sent in
            // order under the relay lock, then waited for without it, so other
            // sends don't wait for this ack.
            let started = match self.send_awaiting_answer(node).await {
                Ok(started) => started,
                Err(error) => return Err(untrack(error)),
            };
            drop(_serial);
            let ack = match started.answer().await {
                Ok(ack) => ack,
                Err(error) => return Err(untrack(error)),
            };
            if let Some((_, pending)) = &tracked {
                self.send_to_missed_on_phash(&ack, pending);
            }
            ack.assert_error_free()
                .map_err(|e| forget_revoke(relay::Error::from(e).into()))?;
            if let Some(error) = ack.attrs.get("error") {
                let status = error.parse::<u16>().ok().filter(|s| *s != 0).unwrap_or(502);
                return Err(forget_revoke(relay::Error::Rejected { status }.into()));
            }
        } else if let Err(error) = self.send_node(node).await {
            return Err(untrack(error));
        }
        if one_to_one
            && !protocol
            && destination != jid::PSA_WID
            && !target.is_bot()
            && !target.is_meta_ai()
            && privacy::should_issue(sender_timestamp, timestamp)
        {
            let launch = self
                .inner
                .relay_state
                .lock()
                .map_err(|_| Error::Task)?
                .in_flight
                .insert(storage.clone());
            if launch {
                let socket = self.clone();
                let destination = destination.to_owned();
                let guard = Issuing {
                    socket: socket.clone(),
                    jid: storage.clone(),
                };
                super::supervisor::detach("privacy token issue", async move {
                    let _guard = guard;
                    let result = async {
                        let repo = privacy_repo.clone();
                        let issuance = tokio::task::spawn_blocking(move || {
                            repo.issuance_jid(&destination, props.lid_trusted_token_issue_to_lid)
                        })
                        .await
                        .map_err(|_| Error::Task)??;
                        let response = socket
                            .issue_privacy_tokens(&[issuance], Some(timestamp))
                            .await?;
                        tokio::task::spawn_blocking(move || {
                            privacy_repo.store_from_iq(&response, &storage)?;
                            privacy_repo.mark_issued(&storage, timestamp)
                        })
                        .await
                        .map_err(|_| Error::Task)??;
                        Ok::<_, Error>(())
                    }
                    .await;
                    if let Err(error) = result {
                        tracing::debug!(?error, "privacy token issuance failed");
                    }
                });
            }
        }
        if let (Some(manager), Some(message)) = (&self.inner.retry_manager, recent_message) {
            manager.add_recent_message(destination, &id, message)?;
            // Upstream 7.3.1 (b98d672e): kept apart from the cached message,
            // so every resend of a group status add-on is marked again.
            if group_status_send {
                manager.mark_group_status(destination, &id)?;
            }
            // So its resends go as media too.
            if direct_send {
                manager.mark_group_direct(destination, &id)?;
            }
        }
        {
            let mut state = self.inner.relay_state.lock().map_err(|_| Error::Task)?;
            if let Some(RecipientSet(users)) = retry_users.filter(|_| !retry && missed.is_none()) {
                state
                    .sent_recipients
                    .record(destination, &id, Recipients { users, from_caller });
            }
            if let Some(revoked) = &revoked_id {
                state.sent_recipients.delete(destination, revoked);
            }
        }
        // Upstream 7.2.0 (c10793fa): WhatsApp Web drops the secret of a
        // message it revokes, once the revoke has gone out.
        if let Some(mut key) = revoked_key {
            key.remote_jid = Some(destination.to_owned());
            self.forget_secret(key).await;
        }
        if let (Some(manager), Some(revoked)) = (&self.inner.retry_manager, &revoked_id) {
            manager.delete_recent_message(destination, revoked)?;
        }
        Ok(id)
    }
}

/// How one encryption try of a send ended: an error, or the devices whose
/// session went away after the send looked (upstream master #3458).
#[derive(Debug)]
enum Attempt {
    Relay(relay::Error),
    Gone(Vec<String>),
}
impl From<crate::auth::Error> for Attempt {
    fn from(error: crate::auth::Error) -> Self {
        Self::Relay(error.into())
    }
}

/// Upstream 7.3.1's `isJidBot`, which the group direct send skips: a legacy
/// bot number on `c.us`, the whole text before `@` (narrower than
/// [`jid::is_bot_jid`], upstream master's test).
fn is_legacy_bot(jid: &str) -> bool {
    let Some(user) = jid.strip_suffix("@c.us") else {
        return false;
    };
    let digits = |rest: &str, n: usize| rest.len() == n && rest.bytes().all(|c| c.is_ascii_digit());
    user.strip_prefix("1313555")
        .is_some_and(|rest| digits(rest, 4))
        || user
            .strip_prefix("131655500")
            .is_some_and(|rest| digits(rest, 2))
}
/// Upstream's `getPollCreationMessage`: any poll creation version.
fn is_poll_creation(message: &proto::Message) -> bool {
    relay::normalize(Some(message)).is_some_and(|m| {
        m.poll_creation_message.is_some()
            || m.poll_creation_message_v2.is_some()
            || m.poll_creation_message_v3.is_some()
            || m.poll_creation_message_v5.is_some()
            || m.poll_creation_message_v6.is_some()
    })
}

/// Logs each recipient the message couldn't be encrypted for, then, as
/// upstream 7.1.0 (`6f85c74`), one warning summing up a partial failure.
fn log_encrypt_failures(succeeded: usize, failures: &[relay::RecipientFailure]) {
    for failure in failures {
        tracing::error!(
            jid = %failure.jid,
            error = ?failure.error,
            "Failed to encrypt for recipient"
        );
    }
    if !failures.is_empty() {
        let failed: Vec<_> = failures
            .iter()
            .map(|failure| format!("{}: {}", failure.jid, failure.error))
            .collect();
        tracing::warn!(
            succeeded_count = succeeded,
            failed_count = failures.len(),
            ?failed,
            "createParticipantNodes: partial encryption failure"
        );
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn legacy_bots_are_upstreams_is_jid_bot() {
        for (jid, bot) in [
            ("13135550002@c.us", true),
            ("13165550012@c.us", true),
            ("13135550002:1@c.us", false),
            ("13135550002@s.whatsapp.net", false),
            ("1313555000@c.us", false),
            ("131355500022@c.us", false),
            ("1316555001@c.us", false),
            ("867051314767696@bot", false),
            ("92222@lid", false),
        ] {
            assert_eq!(super::is_legacy_bot(jid), bot, "{jid}");
        }
    }
}
