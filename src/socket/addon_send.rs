//! Sending add-ons and statuses (roadmap track 8), as upstream 7.3.1's
//! `sendMessage` does: votes, event answers and poll options encrypted with
//! the parent's secret (34ec72ed, 28914faf; `resolveAddonParent`,
//! `assertAddonChat`), the checks of `groupStatus` and `statusMentions`
//! (#3032), and the mention notices sent after a status.
use super::{Error, RelayOptions, Socket, load_credentials};
use crate::{
    binary::BinaryNode,
    jid::{self, Jid},
    messages::{
        addon_send::{self, AddonJids},
        generation::{self, AddonKey, Content},
        secrets, status,
    },
    proto,
};

fn rejected(text: impl Into<String>) -> Error {
    generation::Error::Rejected(text.into()).into()
}
// Upstream's predicates compare the text.
fn is_group(jid: &str) -> bool {
    jid.ends_with("@g.us")
}
fn is_lid(jid: &str) -> bool {
    jid.ends_with("@lid") || jid.ends_with("@hosted.lid")
}
fn server(jid: &str) -> Option<String> {
    Jid::parse(jid).map(|j| j.server)
}
fn present(value: Option<&str>) -> Option<&str> {
    value.filter(|v| !v.is_empty())
}

/// Upstream's checks of `groupStatus` and `statusMentions` before anything
/// is generated. Returns the mentions, each once, in order.
pub(super) fn check_status_options(
    destination: &str,
    group_status: bool,
    mentions: &[String],
) -> Result<Vec<String>, Error> {
    if group_status && !is_group(destination) {
        return Err(rejected("Group statuses can only be sent to a group"));
    }
    let mut unique: Vec<String> = vec![];
    for mention in mentions {
        if !unique.contains(mention) {
            unique.push(mention.clone());
        }
    }
    if unique.is_empty() {
        return Ok(unique);
    }
    if destination != jid::STORIES_JID {
        return Err(rejected(
            "Status mentions can only be sent with a status@broadcast status",
        ));
    }
    let invalid: Vec<_> = unique
        .iter()
        .filter(|t| !is_group(t) && !t.ends_with("@s.whatsapp.net") && !t.ends_with("@lid"))
        .cloned()
        .collect();
    if !invalid.is_empty() {
        return Err(rejected(format!(
            "Status mentions must be user or group JIDs: {}",
            invalid.join(", ")
        )));
    }
    if unique.len() > status::MAX_STATUS_MENTIONS {
        return Err(rejected(format!(
            "A status can mention at most {} users or groups",
            status::MAX_STATUS_MENTIONS
        )));
    }
    Ok(unique)
}

/// WASmaxStatusPublishPostBroadcastStatusRPC:
/// `<meta><mentioned_users><to jid/>...</mentioned_users></meta>`.
pub(super) fn mentioned_users_meta(mentions: &[String]) -> BinaryNode {
    BinaryNode::new("meta").with_content(crate::binary::NodeContent::Children(vec![
        BinaryNode::new("mentioned_users").with_content(crate::binary::NodeContent::Children(
            mentions
                .iter()
                .map(|target| BinaryNode::new("to").attr("jid", target))
                .collect(),
        )),
    ]))
}

impl Socket {
    /// The LID of a phone number, or the other way round, when known
    /// (upstream's `getAlternateUserJid`). A phone number's LID is asked of
    /// the server when it isn't stored, as upstream's `getLIDForPN` does. A
    /// failed lookup is a miss.
    pub(super) async fn alternate_user_jid(&self, jid: &str) -> Option<String> {
        if is_lid(jid) {
            let mapping = self.inner.decryptor.direct.lid_mapping().clone();
            let lid = jid.to_owned();
            return match tokio::task::spawn_blocking(move || mapping.get_pn_for_lid(&lid)).await {
                Ok(Ok(found)) => found,
                failed => {
                    tracing::debug!(?failed, jid, "LID/PN lookup for an addon failed");
                    None
                }
            };
        }
        match self.resolve_lid_mappings(&[jid.to_owned()]).await {
            Ok(found) => found
                .into_iter()
                .find(|m| jid::are_same_user(&m.pn, jid))
                .map(|m| m.lid),
            Err(error) => {
                tracing::debug!(?error, jid, "LID/PN lookup for an addon failed");
                None
            }
        }
    }

    /// Upstream's `assertAddonChat`: votes, event answers and keeps only go
    /// to the chat that holds the message. A LID and a phone number can be
    /// the same chat; without a known mapping the caller's word stands.
    pub(super) async fn assert_addon_chat(
        &self,
        field: &str,
        destination: &str,
        key: &AddonKey,
    ) -> Result<(), Error> {
        let remote = present(key.key.remote_jid.as_deref());
        if present(key.key.id.as_deref()).is_none() || remote.is_none() {
            return Err(rejected(format!("{field} requires the key of the message")));
        }
        if !(destination.ends_with("@s.whatsapp.net")
            || destination.ends_with("@lid")
            || is_group(destination))
        {
            return Err(rejected(format!(
                "{field} is only supported in individual chats and groups"
            )));
        }
        let chat = jid::normalized_user(destination);
        let parents: Vec<String> = [remote, present(key.remote_jid_alt.as_deref())]
            .into_iter()
            .flatten()
            .map(jid::normalized_user)
            .collect();
        if parents.contains(&chat) {
            return Ok(());
        }
        let same_kind = parents.iter().any(|parent| server(parent) == server(&chat));
        let has_group = is_group(&chat) || parents.iter().any(|p| is_group(p));
        let alternate = if same_kind || has_group {
            None
        } else {
            self.alternate_user_jid(&chat).await
        };
        if same_kind
            || has_group
            || alternate.is_some_and(|a| !parents.contains(&jid::normalized_user(&a)))
        {
            return Err(rejected(format!(
                "{field} must be sent to the chat the message is in"
            )));
        }
        Ok(())
    }

    /// Upstream's `resolveAddonParent`: the secret of the message an add-on
    /// answers (given, or from the secret store and then `get_message`, under
    /// the chat's other ID too in a 1:1 chat), and the two JIDs its
    /// encryption is bound to, LIDs when known.
    pub(super) async fn resolve_addon_parent(
        &self,
        field: &str,
        key: &AddonKey,
        given: Option<&[u8]>,
    ) -> Result<(Vec<u8>, AddonJids), Error> {
        if given.is_some_and(|s| s.len() != 32) {
            return Err(rejected(format!("{field}.messageSecret must be 32 bytes")));
        }
        let credentials = load_credentials(self.inner.store.clone()).await?;
        let me = credentials.me_id()?.to_owned();
        let me_lid = credentials
            .me
            .as_ref()
            .and_then(|m| m.lid.clone())
            .filter(|l| !l.is_empty());
        let remote = key.key.remote_jid.clone().unwrap_or_default();
        let mut secret = given.map(<[u8]>::to_vec);
        if secret.is_none() {
            let mut lookups = vec![key.key.clone()];
            if !is_group(&remote) {
                let alternate = match present(key.remote_jid_alt.as_deref()) {
                    Some(alt) => Some(alt.to_owned()),
                    None => self.alternate_user_jid(&remote).await,
                };
                if let Some(alternate) = alternate {
                    let mut lookup = key.key.clone();
                    lookup.remote_jid = Some(alternate);
                    lookups.push(lookup);
                }
            }
            for lookup in lookups {
                let store = secrets::Store::new(self.inner.store.clone());
                let (stored_key, me_owned) = (lookup.clone(), me.clone());
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs());
                let stored = tokio::task::spawn_blocking(move || {
                    store.get(&stored_key, Some(&me_owned), now)
                })
                .await
                .map_err(|_| Error::Task)?;
                let found = match stored {
                    Some(parent) => Some(parent.message_secret.clone()),
                    None => match self.inner.get_message.get(lookup).await {
                        Ok(message) => {
                            secrets::message_secret(message.as_ref()).map(<[u8]>::to_vec)
                        }
                        Err(error) => {
                            tracing::debug!(?error, "addon: parent lookup failed");
                            None
                        }
                    },
                };
                if let Some(found) = found.filter(|s| s.len() == 32) {
                    secret = Some(found);
                    break;
                }
            }
        }
        let Some(secret) = secret else {
            return Err(rejected(format!(
                "Message secret not found; pass {field}.messageSecret"
            )));
        };
        if key.key.from_me == Some(true) {
            let own = me_lid.clone().unwrap_or_else(|| me.clone());
            return Ok((
                secret,
                AddonJids {
                    original_sender: own.clone(),
                    addon_sender: own,
                },
            ));
        }
        let forms: Vec<String> = if is_group(&remote) {
            [
                key.key.participant.as_deref(),
                key.participant_alt.as_deref(),
            ]
        } else {
            [Some(remote.as_str()), key.remote_jid_alt.as_deref()]
        }
        .into_iter()
        .flatten()
        .filter(|jid| !jid.is_empty() && !is_group(jid))
        .map(str::to_owned)
        .collect();
        let Some(first) = forms.first().cloned() else {
            return Err(rejected(format!(
                "{field}.key requires the participant who sent the message"
            )));
        };
        let lid = match forms.iter().find(|f| is_lid(f)) {
            Some(lid) => Some(lid.clone()),
            None => self.alternate_user_jid(&first).await,
        };
        let pn = match forms.iter().find(|f| !is_lid(f)) {
            Some(pn) => Some(pn.clone()),
            None => self.alternate_user_jid(&first).await,
        };
        // WAWebAddonEncryption uses LIDs when it knows them; both JIDs must be
        // of one kind to decrypt on every client.
        let jids = match (&me_lid, lid, pn) {
            (Some(me_lid), Some(lid), _) => AddonJids {
                original_sender: lid,
                addon_sender: me_lid.clone(),
            },
            (_, _, Some(pn)) => AddonJids {
                original_sender: pn,
                addon_sender: me.clone(),
            },
            _ => AddonJids {
                original_sender: first,
                addon_sender: me_lid.unwrap_or(me),
            },
        };
        Ok((secret, jids))
    }

    /// Upstream's `buildAddonContent`: content only the socket can build,
    /// because it needs an earlier message's secret. `None` for anything
    /// else.
    pub(super) async fn build_addon_content(
        &self,
        destination: &str,
        content: &Content,
        hooks: &dyn generation::ContentHooks,
    ) -> Result<Option<proto::Message>, Error> {
        let message = match content {
            Content::AddPollOption(option) => {
                if !is_group(destination) {
                    return Err(rejected("Poll add-option is only supported in groups"));
                }
                let key = &option.key;
                if let Some(remote) = present(key.key.remote_jid.as_deref())
                    && jid::normalized_user(remote) != jid::normalized_user(destination)
                {
                    return Err(rejected(
                        "Poll add-option key must belong to the destination group",
                    ));
                }
                // JavaScript counts UTF-16 units.
                if present(key.key.id.as_deref()).is_none()
                    || option.option_name.is_empty()
                    || option.option_name.encode_utf16().count() > 255
                {
                    return Err(rejected(
                        "Poll add-option requires the poll message key and an option name up to 255 characters",
                    ));
                }
                let mut lookup = key.clone();
                lookup.key.remote_jid = Some(destination.to_owned());
                let (secret, jids) = self
                    .resolve_addon_parent(
                        "addPollOption",
                        &lookup,
                        option.message_secret.as_deref(),
                    )
                    .await?;
                let iv = hooks.addon_iv()?;
                addon_send::poll_add_option_message(
                    &key.key,
                    &option.option_name,
                    &secret,
                    &jids,
                    &iv,
                    hooks.message_secret()?,
                )
                .map_err(generation::Error::from)?
            }
            Content::AnswerPoll(vote) => {
                self.assert_addon_chat("pollVote", destination, &vote.key)
                    .await?;
                let (secret, jids) = self
                    .resolve_addon_parent("pollVote", &vote.key, vote.message_secret.as_deref())
                    .await?;
                let iv = hooks.addon_iv()?;
                addon_send::poll_vote_message(
                    &vote.key.key,
                    vote.selected_options.as_deref(),
                    &secret,
                    &jids,
                    &iv,
                    hooks.now_ms()?,
                )
                .map_err(generation::Error::from)?
            }
            Content::AnswerEvent(answer) => {
                self.assert_addon_chat("eventResponse", destination, &answer.key)
                    .await?;
                let (secret, jids) = self
                    .resolve_addon_parent(
                        "eventResponse",
                        &answer.key,
                        answer.message_secret.as_deref(),
                    )
                    .await?;
                let iv = hooks.addon_iv()?;
                addon_send::event_response_message(
                    &answer.key.key,
                    &answer.response,
                    answer.extra_guest_count,
                    &secret,
                    &jids,
                    &iv,
                    hooks.now_ms()?,
                )
                .map_err(generation::Error::from)?
            }
            _ => return Ok(None),
        };
        Ok(Some(message))
    }

    /// Upstream's `sendStatusMentionNotices`: tell each target that the
    /// status `status_key` mentions it, a group with
    /// `groupStatusMentionMessage` and `<meta is_group_status_mention>`, a
    /// user with `statusMentionMessage` and `<meta is_status_mention>`. A
    /// failed notice is logged and does not undo the status.
    pub(super) async fn send_status_mention_notices(
        &self,
        status_key: &proto::MessageKey,
        targets: &[String],
    ) {
        for target in targets {
            let result = async {
                let message = status::status_mention_message(status_key, target)
                    .map_err(|e| rejected(e.0))?;
                let (name, value) = status::status_mention_meta_attrs(target);
                let mut options = RelayOptions::default();
                options
                    .stanza
                    .additional_nodes
                    .push(BinaryNode::new("meta").attr(name, value));
                Box::pin(self.relay_message(target, message, options)).await
            }
            .await;
            if let Err(error) = result {
                tracing::warn!(?error, target, status_id = ?status_key.id, "failed to send status mention");
            }
        }
    }
}

impl Socket {
    /// Upstream 7.3.1's pairwise status reaction fan-out (64e06c65,
    /// WAWebSendStatusReactionAction): the poster (`key.participant`; us for
    /// our own status; else `status_jid_list`), a phone number taken to its
    /// LID when known, and this account; their devices without hosted
    /// devices, device 99, bots and this device. Also who may ask for it
    /// again.
    pub(super) async fn status_reaction_devices(
        &self,
        key: Option<&proto::MessageKey>,
        status_jid_list: &[String],
        me: &str,
        me_lid: Option<&str>,
        use_cache: bool,
    ) -> Result<
        (
            Vec<crate::devices::Device>,
            super::retry_recipients::RecipientSet,
        ),
        Error,
    > {
        let me_for_status = jid::normalized_user(me_lid.unwrap_or(me));
        let raw: Vec<String> =
            if let Some(participant) = key.and_then(|k| present(k.participant.as_deref())) {
                vec![participant.to_owned()]
            } else if key.is_some_and(|k| k.from_me == Some(true)) {
                vec![me_for_status.clone()]
            } else {
                status_jid_list.to_vec()
            };
        if raw.is_empty() {
            return Err(rejected(
                "Status reaction requires the status participant in key.participant or statusJidList",
            ));
        }
        let mut users: Vec<String> = vec![];
        for target in &raw {
            let normalized = jid::normalized_user(target);
            let parsed = Jid::parse(&normalized);
            let resolved = if parsed
                .as_ref()
                .map(|j| crate::relay::is_own_device(j, me, me_lid))
                .transpose()?
                .unwrap_or(false)
            {
                me_for_status.clone()
            } else if parsed.as_ref().is_some_and(Jid::is_pn_user) {
                // WAWebLidStatusMigrationUtils.matWidConvert: the LID when mapped.
                match self.alternate_user_jid(&normalized).await {
                    Some(lid) => jid::normalized_user(&lid),
                    None => normalized,
                }
            } else {
                normalized
            };
            if !users.contains(&resolved) {
                users.push(resolved);
            }
        }
        if !users.contains(&me_for_status) {
            users.push(me_for_status);
        }
        let mut recipients = super::retry_recipients::RecipientSet::default();
        for target in raw.iter().chain(&users) {
            recipients.add(Some(target));
        }
        let mut seen = std::collections::HashSet::new();
        let devices = self
            .get_usync_devices(&users, use_cache, false)
            .await?
            .into_iter()
            .filter(|device| {
                let parsed = Jid::parse(&device.jid);
                !(device.jid == me
                    || me_lid == Some(device.jid.as_str())
                    || parsed.as_ref().is_some_and(|j| {
                        j.is_bot() || j.is_hosted_lid_user() || j.is_hosted_pn_user()
                    })
                    || device.device == Some(99))
                    && seen.insert(device.jid.clone())
            })
            .collect();
        Ok((devices, recipients))
    }
}

/// Whether the content's message is a status reaction, as upstream reads it:
/// a `reactionMessage` or `encReactionMessage`.
pub(super) fn status_reaction_key(message: &proto::Message) -> Option<Option<proto::MessageKey>> {
    let m = crate::relay::normalize(Some(message))?;
    if let Some(reaction) = &m.reaction_message {
        return Some(reaction.key.clone());
    }
    m.enc_reaction_message
        .as_ref()
        .map(|r| r.target_message_key.clone())
}
