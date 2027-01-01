use super::{Error, Event, Socket};
use crate::{
    binary::BinaryNode,
    communities::{self, LinkedGroups},
    groups::{
        self, JoinApprovalMode, MemberAddMode, Metadata, ParticipantAction, ParticipantResult,
        RequestAction, Setting,
    },
};
use indexmap::IndexMap;

impl Socket {
    pub async fn community_metadata(&self, jid: &str) -> Result<Metadata, Error> {
        let result = self.query(groups::request::metadata(jid), None).await?;
        Ok(communities::extract_metadata(&result)?)
    }
    pub async fn community_fetch_all_participating(
        &self,
    ) -> Result<IndexMap<String, Metadata>, Error> {
        let result = self
            .query(groups::request::fetch_all_participating(), None)
            .await?;
        let metadata = communities::extract_participating(&result)?;
        let _ = self
            .inner
            .events
            .send(Event::GroupsUpdated(metadata.values().cloned().collect()));
        Ok(metadata)
    }
    // A created group is reported through its metadata; failures yield no value.
    async fn created_group(&self, result: &BinaryNode) -> Option<groups::Metadata> {
        tracing::info!(tag = %result.tag, id = ?result.attrs.get("id"), "parseGroupResult");
        result.child("group")?;
        let id = communities::request::created_id(result);
        tracing::info!(?id, "groupNode");
        let id = id?;
        self.group_metadata(&format!("{id}@g.us")).await.ok()
    }
    /// Create a community with a general chat and approval-required membership.
    pub async fn community_create(
        &self,
        subject: &str,
        body: &str,
    ) -> Result<Option<groups::Metadata>, Error> {
        let description_id = crate::messages::generate_id()?[..12].to_owned();
        let result = self
            .query(
                communities::request::create(subject, body, &description_id),
                None,
            )
            .await?;
        Ok(self.created_group(&result).await)
    }
    pub async fn community_create_group(
        &self,
        subject: &str,
        participants: &[String],
        parent_community_jid: &str,
    ) -> Result<Option<groups::Metadata>, Error> {
        let key = crate::messages::generate_id_v2(None)?;
        let tokens = self.tc_tokens_if(|p| p.privacy_token_on_group_create, participants);
        let result = self
            .query(
                super::groups::with_participant_tokens(
                    communities::request::create_group(
                        subject,
                        participants,
                        parent_community_jid,
                        &key,
                    ),
                    &tokens,
                ),
                None,
            )
            .await?;
        Ok(self.created_group(&result).await)
    }
    pub async fn community_leave(&self, id: &str) -> Result<(), Error> {
        self.query(groups::request::leave(id, "community"), None)
            .await?;
        Ok(())
    }
    pub async fn community_update_subject(&self, jid: &str, subject: &str) -> Result<(), Error> {
        self.group_update_subject(jid, subject).await
    }
    pub async fn community_link_group(
        &self,
        group_jid: &str,
        parent_community_jid: &str,
    ) -> Result<(), Error> {
        self.query(
            communities::request::link_group(group_jid, parent_community_jid),
            None,
        )
        .await?;
        Ok(())
    }
    pub async fn community_unlink_group(
        &self,
        group_jid: &str,
        parent_community_jid: &str,
    ) -> Result<(), Error> {
        self.query(
            communities::request::unlink_group(group_jid, parent_community_jid),
            None,
        )
        .await?;
        Ok(())
    }
    /// List the sub-groups of a community, given the community or one of its sub-groups.
    pub async fn community_fetch_linked_groups(&self, jid: &str) -> Result<LinkedGroups, Error> {
        let metadata = self.group_metadata(jid).await?;
        let (community_jid, is_community) = match metadata.linked_parent {
            Some(parent) => (parent, false),
            None => (jid.to_owned(), true),
        };
        let result = self
            .query(communities::request::linked_groups(&community_jid), None)
            .await?;
        Ok(LinkedGroups {
            community_jid,
            is_community,
            linked_groups: communities::extract_linked_groups(&result),
        })
    }
    pub async fn community_request_participants_list(
        &self,
        jid: &str,
    ) -> Result<Vec<IndexMap<String, String>>, Error> {
        self.group_request_participants_list(jid).await
    }
    pub async fn community_request_participants_update(
        &self,
        jid: &str,
        participants: &[String],
        action: RequestAction,
    ) -> Result<Vec<ParticipantResult>, Error> {
        self.group_request_participants_update(jid, participants, action)
            .await
    }
    /// Removing a member also removes them from the community's linked groups.
    pub async fn community_participants_update(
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
                super::groups::with_participant_tokens(
                    groups::request::participants_update(jid, participants, action, true),
                    &tokens,
                ),
                None,
            )
            .await?;
        Ok(groups::participant_results(
            result.child(action.tag()),
            true,
        ))
    }
    pub async fn community_update_description(
        &self,
        jid: &str,
        description: Option<&str>,
    ) -> Result<(), Error> {
        let metadata = self.community_metadata(jid).await?;
        let id = if description.is_some_and(|s| !s.is_empty()) {
            crate::messages::generate_id()?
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
    pub async fn community_invite_code(&self, jid: &str) -> Result<Option<String>, Error> {
        self.group_invite_code(jid).await
    }
    pub async fn community_revoke_invite(&self, jid: &str) -> Result<Option<String>, Error> {
        self.group_revoke_invite(jid).await
    }
    pub async fn community_accept_invite(&self, code: &str) -> Result<Option<String>, Error> {
        let result = self
            .query(groups::request::accept_invite(code), None)
            .await?;
        Ok(groups::request::joined(&result, "community"))
    }
    /// Accept a V4 invite to a community; see [`Socket::group_accept_invite_v4`].
    pub async fn community_accept_invite_v4(
        &self,
        key: &crate::proto::MessageKey,
        invite: &crate::proto::message::GroupInviteMessage,
    ) -> Result<Option<String>, Error> {
        self.group_accept_invite_v4(key, invite).await
    }
    pub async fn community_revoke_invite_v4(
        &self,
        community_jid: &str,
        invited_jid: &str,
    ) -> Result<bool, Error> {
        self.group_revoke_invite_v4(community_jid, invited_jid)
            .await
    }
    pub async fn community_get_invite_info(&self, code: &str) -> Result<Metadata, Error> {
        let result = self
            .query(groups::request::get_invite_info(code), None)
            .await?;
        Ok(communities::extract_metadata(&result)?)
    }
    pub async fn community_toggle_ephemeral(
        &self,
        jid: &str,
        expiration: u64,
    ) -> Result<(), Error> {
        self.group_toggle_ephemeral(jid, expiration).await
    }
    pub async fn community_setting_update(&self, jid: &str, setting: Setting) -> Result<(), Error> {
        self.group_setting_update(jid, setting).await
    }
    pub async fn community_member_add_mode(
        &self,
        jid: &str,
        mode: MemberAddMode,
    ) -> Result<(), Error> {
        self.group_member_add_mode(jid, mode).await
    }
    pub async fn community_join_approval_mode(
        &self,
        jid: &str,
        mode: JoinApprovalMode,
    ) -> Result<(), Error> {
        self.query(
            groups::request::join_approval_mode(jid, mode, "community_join"),
            None,
        )
        .await?;
        Ok(())
    }
    /// Refresh participating communities and acknowledge the dirty bit as upstream does.
    pub(super) async fn handle_communities_dirty(&self) -> Result<(), Error> {
        self.community_fetch_all_participating().await?;
        self.clean_dirty_bits("groups", None).await
    }
}
