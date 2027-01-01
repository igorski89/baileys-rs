use super::{Error, Event, Socket};
use crate::{
    binary::BinaryNode,
    groups::{
        self, JoinApprovalMode, MemberAddMode, Metadata, ParticipantAction, ParticipantResult,
        QueryType, RequestAction, Setting,
    },
};
use indexmap::IndexMap;
/// Put each participant's privacy token under its `<participant>`, as
/// `<privacy>` (upstream master #3648's `participantNodesWithTcTokens`).
pub(crate) fn with_participant_tokens(
    mut node: BinaryNode,
    tokens: &std::collections::HashMap<String, Vec<u8>>,
) -> BinaryNode {
    if tokens.is_empty() {
        return node;
    }
    if node.tag == "participant"
        && let Some(token) = node.attrs.get("jid").and_then(|jid| tokens.get(jid))
    {
        return node.with_content(crate::binary::NodeContent::Children(vec![
            BinaryNode::new("privacy")
                .with_content(crate::binary::NodeContent::Bytes(token.clone())),
        ]));
    }
    match node.content.take() {
        Some(crate::binary::NodeContent::Children(children)) => {
            node.content = Some(crate::binary::NodeContent::Children(
                children
                    .into_iter()
                    .map(|child| with_participant_tokens(child, tokens))
                    .collect(),
            ));
        }
        content => node.content = content,
    }
    node
}
impl Socket {
    /// The valid privacy tokens of `jids` when `enabled` (a server setting of
    /// upstream master #3648), read without a lookup.
    pub(crate) fn tc_tokens_if(
        &self,
        enabled: impl FnOnce(super::ServerProps) -> bool,
        jids: &[String],
    ) -> std::collections::HashMap<String, Vec<u8>> {
        if !self.server_props().is_ok_and(enabled) {
            return Default::default();
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or_default();
        crate::privacy::Repository::with_mappings(
            self.inner.store.clone(),
            self.inner.decryptor.direct.lid_mapping().clone(),
        )
        .read_tokens(jids, now)
    }
    pub async fn group_query(
        &self,
        jid: &str,
        kind: QueryType,
        content: Vec<BinaryNode>,
    ) -> Result<BinaryNode, Error> {
        self.query(groups::query(jid, kind, content), None).await
    }
    pub async fn group_metadata(&self, jid: &str) -> Result<Metadata, Error> {
        let result = self.query(groups::request::metadata(jid), None).await?;
        let metadata = groups::extract_metadata(&result)?;
        // Upstream 7.2.4: group metadata carries usernames.
        self.learn_usernames(crate::username::group_metadata_usernames(&metadata));
        // Upstream master #3284: and LID-PN pairs.
        self.learn_lid_mappings_or_warn(
            super::lid_learning::group_metadata_pairs(&metadata),
            "group metadata",
        )
        .await;
        Ok(metadata)
    }
    pub async fn group_fetch_all_participating(&self) -> Result<IndexMap<String, Metadata>, Error> {
        let result = self
            .query(groups::request::fetch_all_participating(), None)
            .await?;
        let metadata = groups::extract_participating(&result)?;
        let mut pairs = vec![];
        for group in metadata.values() {
            self.learn_usernames(crate::username::group_metadata_usernames(group));
            pairs.extend(super::lid_learning::group_metadata_pairs(group));
        }
        self.learn_lid_mappings_or_warn(pairs, "group metadata")
            .await;
        let _ = self
            .inner
            .events
            .send(Event::GroupsUpdated(metadata.values().cloned().collect()));
        Ok(metadata)
    }
    pub async fn group_create(
        &self,
        subject: &str,
        participants: &[String],
    ) -> Result<Metadata, Error> {
        self.group_create_with(subject, participants, Default::default())
            .await
    }
    /// [`Self::group_create`] with upstream 7.3.1's `GroupCreateOptions`:
    /// who may share the group's history with new members (8146c17d).
    pub async fn group_create_with(
        &self,
        subject: &str,
        participants: &[String],
        options: groups::CreateOptions,
    ) -> Result<Metadata, Error> {
        let id = crate::messages::generate_id_v2(None)?;
        let tokens = self.tc_tokens_if(|p| p.privacy_token_on_group_create, participants);
        let result = self
            .query(
                with_participant_tokens(
                    groups::request::create_with(subject, participants, &id, &options),
                    &tokens,
                ),
                None,
            )
            .await?;
        let metadata = groups::extract_metadata(&result)?;
        // Upstream master #3284: as for group metadata.
        self.learn_usernames(crate::username::group_metadata_usernames(&metadata));
        self.learn_lid_mappings_or_warn(
            super::lid_learning::group_metadata_pairs(&metadata),
            "group metadata",
        )
        .await;
        Ok(metadata)
    }
    /// Set who may send the group's recent messages to new members
    /// (upstream 7.3.1's `groupMemberShareHistoryMode`, 8146c17d), with the
    /// MEX mutation WA Web uses (WAWebMexUpdateGroupPropertyJobMutation). A
    /// state other than `ACTIVE` in the answer is a 405.
    pub async fn group_member_share_history_mode(
        &self,
        jid: &str,
        mode: groups::MemberShareHistoryMode,
    ) -> Result<(), Error> {
        let result = self
            .execute_mex_query(
                groups::member_share_history_mode_variables(jid, mode),
                groups::GROUP_UPDATE_PROPERTY_QUERY_ID,
                groups::GROUP_UPDATE_PROPERTY_PATH,
            )
            .await?;
        Ok(groups::check_property_update(&result)?)
    }
    pub async fn group_leave(&self, id: &str) -> Result<(), Error> {
        self.query(groups::request::leave(id, "group"), None)
            .await?;
        Ok(())
    }
    pub async fn group_update_subject(&self, jid: &str, subject: &str) -> Result<(), Error> {
        self.query(groups::request::update_subject(jid, subject), None)
            .await?;
        Ok(())
    }
    pub async fn group_request_participants_list(
        &self,
        jid: &str,
    ) -> Result<Vec<IndexMap<String, String>>, Error> {
        let result = self
            .query(groups::request::request_participants_list(jid), None)
            .await?;
        Ok(groups::request::approval_requests(&result))
    }
    pub async fn group_request_participants_update(
        &self,
        jid: &str,
        participants: &[String],
        action: RequestAction,
    ) -> Result<Vec<ParticipantResult>, Error> {
        let result = self
            .query(
                groups::request::request_participants_update(jid, participants, action),
                None,
            )
            .await?;
        Ok(groups::participant_results(
            result
                .child("membership_requests_action")
                .and_then(|n| n.child(action.tag())),
            false,
        ))
    }
    pub async fn group_participants_update(
        &self,
        jid: &str,
        participants: &[String],
        action: ParticipantAction,
    ) -> Result<Vec<ParticipantResult>, Error> {
        let tokens = self.tc_tokens_if(
            |p| matches!(action, ParticipantAction::Add) && p.privacy_token_on_group_add,
            participants,
        );
        let result = self
            .query(
                with_participant_tokens(
                    groups::request::participants_update(jid, participants, action, false),
                    &tokens,
                ),
                None,
            )
            .await?;
        // Upstream master #3284: in LID groups `jid` is the participant's LID
        // and `phone_number` its number; a PN `jid` may come with its `lid`.
        let mut pairs = vec![];
        for node in result
            .child(action.tag())
            .into_iter()
            .flat_map(|n| n.children("participant"))
        {
            let jid = node.attrs.get("jid").map(String::as_str);
            super::lid_learning::add_pair(
                &mut pairs,
                jid,
                node.attrs.get("phone_number").map(String::as_str),
            );
            super::lid_learning::add_pair(
                &mut pairs,
                jid,
                node.attrs.get("lid").map(String::as_str),
            );
        }
        self.learn_lid_mappings_or_warn(pairs, "group participants update")
            .await;
        Ok(groups::participant_results(
            result.child(action.tag()),
            true,
        ))
    }
    pub async fn group_update_description(
        &self,
        jid: &str,
        description: Option<&str>,
    ) -> Result<(), Error> {
        let metadata = self.group_metadata(jid).await?;
        let id = if description.is_some_and(|s| !s.is_empty()) {
            crate::messages::generate_id_v2(None)?
        } else {
            String::new()
        };
        self.query(
            groups::request::update_description(jid, description, metadata.desc_id.as_deref(), &id),
            None,
        )
        .await?;
        Ok(())
    }
    pub async fn group_invite_code(&self, jid: &str) -> Result<Option<String>, Error> {
        let result = self
            .query(groups::request::invite_code(jid, false), None)
            .await?;
        Ok(groups::request::code(&result))
    }
    pub async fn group_revoke_invite(&self, jid: &str) -> Result<Option<String>, Error> {
        let result = self
            .query(groups::request::invite_code(jid, true), None)
            .await?;
        Ok(groups::request::code(&result))
    }
    pub async fn group_accept_invite(&self, code: &str) -> Result<Option<String>, Error> {
        let result = self
            .query(groups::request::accept_invite(code), None)
            .await?;
        Ok(groups::request::joined(&result, "group"))
    }
    /// Accept a V4 invite sent as a group invite message. `key` is the key of that
    /// message, or only the remote JID of whoever sent it. With a full key the
    /// invite message is republished as used. Returns the group that was joined.
    pub async fn group_accept_invite_v4(
        &self,
        key: &crate::proto::MessageKey,
        invite: &crate::proto::message::GroupInviteMessage,
    ) -> Result<Option<String>, Error> {
        // Boxed: the stub publication makes this future large.
        self.with_buffered_events(Box::pin(self.accept_invite_v4(key, invite)))
            .await
    }
    async fn accept_invite_v4(
        &self,
        key: &crate::proto::MessageKey,
        invite: &crate::proto::message::GroupInviteMessage,
    ) -> Result<Option<String>, Error> {
        use crate::proto;
        // Upstream reads the expiration before anything is sent.
        let expiration = invite.invite_expiration.ok_or(Error::InviteExpiration)?;
        let query = groups::request::accept_invite_v4(
            invite.group_jid.as_deref(),
            invite.invite_code.as_deref(),
            expiration,
            key.remote_jid.as_deref(),
        );
        let result = self.query(query, None).await?;
        if key.id.as_ref().is_some_and(|id| !id.is_empty()) {
            let expired = proto::message::GroupInviteMessage {
                invite_expiration: Some(0),
                invite_code: Some(String::new()),
                ..invite.clone()
            };
            self.inner.events.send(Event::MessageContentsUpdated(vec![
                crate::media::ContentUpdate {
                    key: key.clone(),
                    message: Some(Box::new(proto::Message {
                        group_invite_message: Some(Box::new(expired)),
                        ..Default::default()
                    })),
                },
            ]))?;
        }
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let me = credentials.me.clone();
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| Error::Config)?
            .as_secs();
        let message = proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                remote_jid: invite.group_jid.clone(),
                id: Some(crate::messages::generate_id_v2(
                    me.as_ref().map(|me| me.id.as_str()),
                )?),
                from_me: Some(false),
                participant: key.remote_jid.clone(),
            }),
            message_stub_type: Some(proto::web_message_info::StubType::GroupParticipantAdd as i32),
            message_stub_parameters: vec![serde_json::to_string(&me).map_err(|_| Error::Config)?],
            participant: key.remote_jid.clone(),
            message_timestamp: Some(timestamp),
            ..Default::default()
        };
        let author = key
            .remote_jid
            .clone()
            .or_else(|| invite.group_jid.clone())
            .unwrap_or_default();
        let envelope = crate::messages::Envelope {
            message,
            key_metadata: Default::default(),
            category: None,
            retry_count: None,
            sender: author.clone(),
            author,
            protobuf: false,
            status: Default::default(),
        };
        Box::pin(self.upsert_message(&envelope, crate::messages::own::UpsertKind::Notify)).await?;
        Ok(result.attrs.get("from").cloned())
    }
    pub async fn group_revoke_invite_v4(
        &self,
        group_jid: &str,
        invited_jid: &str,
    ) -> Result<bool, Error> {
        self.query(
            groups::request::revoke_invite_v4(group_jid, invited_jid),
            None,
        )
        .await?;
        Ok(true)
    }
    pub async fn group_get_invite_info(&self, code: &str) -> Result<Metadata, Error> {
        let result = self
            .query(groups::request::get_invite_info(code), None)
            .await?;
        let metadata = groups::extract_metadata(&result)?;
        // Upstream master #3284: as for group metadata.
        self.learn_usernames(crate::username::group_metadata_usernames(&metadata));
        self.learn_lid_mappings_or_warn(
            super::lid_learning::group_metadata_pairs(&metadata),
            "group metadata",
        )
        .await;
        Ok(metadata)
    }
    pub async fn group_toggle_ephemeral(&self, jid: &str, expiration: u64) -> Result<(), Error> {
        self.query(groups::request::toggle_ephemeral(jid, expiration), None)
            .await?;
        Ok(())
    }
    pub async fn group_setting_update(&self, jid: &str, setting: Setting) -> Result<(), Error> {
        self.query(groups::request::setting_update(jid, setting), None)
            .await?;
        Ok(())
    }
    /// Let members report messages to the group's admins, or stop them
    /// (upstream 7.3.0's `groupAllowAdminReports`).
    pub async fn group_allow_admin_reports(&self, jid: &str, allow: bool) -> Result<(), Error> {
        self.query(groups::request::allow_admin_reports(jid, allow), None)
            .await?;
        Ok(())
    }
    /// The messages members reported to the group's admins
    /// (upstream 7.3.0's `groupFetchAdminReports`).
    pub async fn group_fetch_admin_reports(
        &self,
        jid: &str,
    ) -> Result<Vec<groups::AdminReport>, Error> {
        let result = self
            .query(groups::request::fetch_admin_reports(jid), None)
            .await?;
        Ok(groups::extract_admin_reports(&result))
    }
    /// Report a group message to the group's admins (upstream 7.3.0's
    /// `groupReportMessageToAdmins`); an empty id is refused with 400.
    pub async fn group_report_message_to_admins(
        &self,
        jid: &str,
        message_id: &str,
    ) -> Result<(), Error> {
        if message_id.is_empty() {
            return Err(groups::Error::Invalid("messageId is required").into());
        }
        self.query(
            groups::request::report_message_to_admins(jid, message_id),
            None,
        )
        .await?;
        Ok(())
    }
    pub async fn group_member_add_mode(&self, jid: &str, mode: MemberAddMode) -> Result<(), Error> {
        self.query(groups::request::member_add_mode(jid, mode), None)
            .await?;
        Ok(())
    }
    pub async fn group_join_approval_mode(
        &self,
        jid: &str,
        mode: JoinApprovalMode,
    ) -> Result<(), Error> {
        self.query(
            groups::request::join_approval_mode(jid, mode, "group_join"),
            None,
        )
        .await?;
        Ok(())
    }
}
