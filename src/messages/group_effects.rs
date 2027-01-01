//! Source group events derived from message stubs and member labels.
use super::{Error, KeyMetadata, own::ChatUpdate};
use crate::{jid, proto, relay};
use serde_json::Value;
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ParticipantAction {
    Modify,
    Remove,
    Add,
    Demote,
    Promote,
}
impl ParticipantAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Modify => "modify",
            Self::Remove => "remove",
            Self::Add => "add",
            Self::Demote => "demote",
            Self::Promote => "promote",
        }
    }
}
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Change {
    Announce(bool),
    Restrict(bool),
    Subject(Option<String>),
    Description(Option<String>),
    InviteCode(Option<String>),
    MemberAddMode(bool),
    JoinApprovalMode(bool),
    /// WhatsApp suspended (`true`) or unsuspended the group: a `suspended` or
    /// `unsuspended` notification, which carries no stub (upstream 7.3.0, 9cfb8c5b).
    Suspended(bool),
    /// Members may (`true`) or may no longer report messages to the group's
    /// admins: an `allow_admin_reports` or `not_allow_admin_reports`
    /// notification, which carries no stub (upstream 7.3.0, 2b2a63ca).
    AllowAdminReports(bool),
    /// Fields of the group that changed, as upstream v7.4.0's `groups.update`
    /// gives them for a `w:gp2` action or a MEX property notification
    /// (#3395). Only the fields set are published.
    Fields(Box<GroupUpdate>),
    /// A community's new owner (upstream v7.4.0's `NotificationCommunityOwnerUpdate`,
    /// #3394). The notice names only the new owner, so what described the
    /// former one (`ownerPn`, `ownerUsername`, `owner_country_code`) no longer
    /// holds: upstream sets them to `undefined` in its `groups.update`, which
    /// a store applying the update clears (the published JSON leaves them out).
    CommunityOwner(String),
}
/// The part of a group's metadata one change sets (upstream v7.4.0, #3395).
/// `None` fields are left out; for the numbers, `Some(None)` is upstream's
/// NaN, published as `null`.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct GroupUpdate {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub linked_parent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub linked_parent_subject: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub no_frequently_forwarded: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_non_admin_sub_group_creation: Option<bool>,
    /// `Some(None)` is `null`: the lock ended.
    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub growth_lock: Option<Option<crate::groups::GrowthLock>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_add_disabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_safety_check: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing_participant_identification: Option<bool>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "js_present",
        deserialize_with = "present"
    )]
    pub ephemeral_duration: Option<Option<f64>>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "js_present",
        deserialize_with = "present"
    )]
    pub ephemeral_trigger: Option<Option<f64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject_owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject_owner_pn: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject_owner_username: Option<String>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "js_present",
        deserialize_with = "present"
    )]
    pub subject_time: Option<Option<f64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desc_id: Option<String>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "js_present",
        deserialize_with = "present"
    )]
    pub desc_time: Option<Option<f64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desc_owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desc_owner_pn: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desc_owner_username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restrict_threshold: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub join_approval_trigger: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hidden_group: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub member_link_mode: Option<String>,
    /// Who may share the group's recent messages: `admin_share` or
    /// `all_member_share` (upstream 7.2.0, 8146c17d).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub member_share_group_history_mode: Option<String>,
    /// Seconds, from a MEX property notification's `update_time`.
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "js_optional"
    )]
    pub property_update_time: Option<f64>,
}
/// Numbers as JavaScript writes them: `7`, not `7.0`; NaN is `null`.
fn js_present<S: serde::Serializer>(value: &Option<Option<f64>>, s: S) -> Result<S::Ok, S::Error> {
    serde::Serialize::serialize(&value.flatten().map(crate::proto_json::js_number), s)
}
fn js_optional<S: serde::Serializer>(value: &Option<f64>, s: S) -> Result<S::Ok, S::Error> {
    serde::Serialize::serialize(&value.map(crate::proto_json::js_number), s)
}
fn present<'de, D: serde::Deserializer<'de>, T: serde::Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<Option<T>>, D::Error> {
    <Option<T> as serde::Deserialize>::deserialize(deserializer).map(Some)
}
/// A group linked to or unlinked from another, as `community.groups.update`
/// lists it (upstream v7.4.0, #3395).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkedGroupChange {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    /// `Some(None)` is upstream's NaN (`null`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "js_present",
        deserialize_with = "present"
    )]
    pub subject_time: Option<Option<f64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hidden_group: Option<bool>,
}
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Author {
    pub jid: Option<String>,
    pub pn: Option<String>,
    pub username: Option<String>,
}
// A join request carries the applicant's raw JSON fields; events are
// short-lived, so the size difference is not worth a box.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum GroupEvent {
    Participants {
        id: String,
        author: Author,
        action: ParticipantAction,
        /// Raw JSON preserves source participant fields and malformed primitive entries.
        participants: Vec<Value>,
    },
    Changed {
        id: String,
        author: Author,
        change: Change,
    },
    JoinRequest {
        id: String,
        author: Author,
        participant: Option<Value>,
        participant_pn: Option<Value>,
        /// Upstream v7.4.0 (#3395): the applicant's username, the community
        /// they asked through, and whether WhatsApp shows no system message.
        #[serde(default)]
        participant_username: Option<Value>,
        #[serde(default)]
        parent_group_jid: Option<Value>,
        #[serde(default)]
        suppress_system_message: Option<Value>,
        action: Option<String>,
        method: Option<String>,
    },
    /// `groups.delete` (upstream v7.4.0, #3395): the group was deleted.
    /// Times are seconds; `None` is upstream's NaN.
    Deleted {
        id: String,
        timestamp: Option<f64>,
        author: Option<String>,
        reason: Option<String>,
    },
    /// `group.admin-report`: a member reported a message to the admins.
    AdminReport { id: String, timestamp: Option<f64> },
    /// `group.invite-revoked`: an invitation to `participant` was revoked.
    InviteRevoked {
        id: String,
        participant: String,
        expiration: Option<f64>,
        author: Option<String>,
    },
    /// `community.groups.update`: groups linked to or unlinked from this one.
    CommunityGroups {
        id: String,
        /// `link` or `unlink`.
        action: String,
        /// `sub_group`, `parent_group` or `sibling_group`.
        direction: String,
        groups: Vec<LinkedGroupChange>,
        reason: Option<String>,
        author: Option<String>,
        timestamp: Option<f64>,
    },
    /// `community-participants.update`: members promoted or demoted across a
    /// community's linked groups.
    CommunityParticipants {
        id: String,
        linked_group_jid: Option<String>,
        author: Option<String>,
        /// `promote` or `demote`.
        action: String,
        participants: Vec<Value>,
    },
    /// `community.owner.update` (upstream v7.4.0, #3394): WhatsApp confirmed a
    /// change of community owner. `old_owner` is who transferred it, when
    /// named (WhatsApp Web shows them as the former owner); `timestamp` is in
    /// seconds.
    CommunityOwner {
        id: String,
        old_owner: Option<String>,
        new_owner: String,
        timestamp: f64,
    },
    /// `groups.dirty`: groups whose metadata should be fetched again.
    Dirty(Vec<String>),
    /// `group.membership-request`: our request to join is waiting.
    MembershipRequest {
        id: String,
        method: Option<String>,
        parent_group_jid: Option<String>,
        timestamp: Option<f64>,
    },
    MemberTag {
        group_id: String,
        label: String,
        participant: Option<String>,
        participant_alt: Option<String>,
        /// Seconds; `None` when the message had none (or zero), which happens
        /// for one recovered from the phone (upstream 7.3.0, 8edfd06c).
        message_timestamp: Option<u64>,
    },
}
fn source_json(value: Value) -> Value {
    match value {
        Value::Number(n) => {
            let f = n.as_f64().unwrap_or(0.0);
            if f.fract() == 0.0 && f >= i64::MIN as f64 && f < i64::MAX as f64 {
                Value::from(f as i64)
            } else if f.fract() == 0.0 && f >= 0.0 && f < u64::MAX as f64 {
                Value::from(f as u64)
            } else {
                Value::from(f)
            }
        }
        Value::Array(values) => Value::Array(values.into_iter().map(source_json).collect()),
        Value::Object(values) => Value::Object(
            values
                .into_iter()
                .map(|(k, v)| (k, source_json(v)))
                .collect(),
        ),
        other => other,
    }
}
fn parse_participants(values: &[String]) -> Result<Vec<Value>, Error> {
    values
        .iter()
        .map(|v| {
            serde_json::from_str(v)
                .map(source_json)
                .map_err(Error::from)
        })
        .collect()
}
/// Upstream v7.4.0's `participantsIncludesMe` (#3395): by our number or,
/// with our LID, by LID, skipping a member whose request to join is pending.
/// A null member throws, as reading its fields does.
fn includes_me(values: &[Value], me: &str, me_lid: Option<&str>) -> Result<bool, Error> {
    let text = |v: &Value, name: &str| v.get(name).and_then(Value::as_str).map(str::to_owned);
    let kind = |jid: &str, lid: bool| {
        if lid {
            jid.ends_with("@lid")
        } else {
            jid.ends_with("@s.whatsapp.net")
        }
    };
    for v in values {
        if v.is_null() {
            return Err(Error::Envelope("null group participant"));
        }
        if v.get("joinRequestPending")
            .is_some_and(crate::newsletters::truthy)
        {
            continue;
        }
        let id = text(v, "id").unwrap_or_default();
        if jid::are_same_user(me, &text(v, "phoneNumber").unwrap_or_default())
            || (kind(&id, false) && jid::are_same_user(me, &id))
        {
            return Ok(true);
        }
        if let Some(lid) = me_lid.filter(|l| !l.is_empty())
            && (jid::are_same_user(lid, &text(v, "lid").unwrap_or_default())
                || (kind(&id, true) && jid::are_same_user(lid, &id)))
        {
            return Ok(true);
        }
    }
    Ok(false)
}
/// The tag a group member set or removed, whether the message came directly or
/// was recovered from the phone (upstream 7.3.0, 812ddb08 and f2e00e47). Only
/// for groups; an empty label means the tag was removed (upstream 7.2.1).
pub fn member_tag(
    message: &proto::WebMessageInfo,
    metadata: Option<&KeyMetadata>,
) -> Option<GroupEvent> {
    let key = message.key.as_ref()?;
    let protocol = relay::normalize(message.message.as_ref())?
        .protocol_message
        .as_deref()?;
    let remote = key.remote_jid.as_deref()?;
    if protocol.r#type
        != Some(proto::message::protocol_message::Type::GroupMemberLabelChange as i32)
        || !remote.ends_with("@g.us")
    {
        return None;
    }
    let change = protocol.member_label.as_ref()?;
    Some(GroupEvent::MemberTag {
        group_id: jid::normalized_user(remote),
        label: change.label.clone().unwrap_or_default(),
        participant: key.participant.clone(),
        participant_alt: metadata.and_then(|m| m.participant_alt.clone()),
        message_timestamp: message.message_timestamp.filter(|&t| t != 0),
    })
}
/// Emit in source order. Removal can publish its participant event before a
/// malformed self-membership test fails; callers keep already emitted updates.
pub fn process(
    message: &proto::WebMessageInfo,
    metadata: Option<&KeyMetadata>,
    me: &str,
    me_lid: Option<&str>,
    chat: &mut ChatUpdate,
    mut emit: impl FnMut(GroupEvent),
) -> Result<(), Error> {
    let key = message
        .key
        .as_ref()
        .ok_or(Error::Envelope("missing group message key"))?;
    let content = relay::normalize(message.message.as_ref());
    if content.is_some_and(|m| m.protocol_message.is_some()) {
        if let Some(event) = member_tag(message, metadata) {
            emit(event);
        }
        return Ok(());
    }
    if content
        .is_some_and(|m| m.reaction_message.is_some() || m.enc_event_response_message.is_some())
    {
        return Ok(());
    }
    use proto::web_message_info::StubType;
    let Some(kind) = message
        .message_stub_type
        .and_then(|t| StubType::try_from(t).ok())
    else {
        return Ok(());
    };
    let id = key
        .remote_jid
        .clone()
        .ok_or(Error::Envelope("missing group JID"))?;
    let author = Author {
        jid: key.participant.clone(),
        pn: metadata.and_then(|m| m.participant_alt.clone()),
        username: metadata.and_then(|m| m.participant_username.clone()),
    };
    let fields = &message.message_stub_parameters;
    let first = fields.first().cloned();
    let action = match kind {
        StubType::GroupParticipantChangeNumber => Some(ParticipantAction::Modify),
        StubType::GroupParticipantLeave | StubType::GroupParticipantRemove => {
            Some(ParticipantAction::Remove)
        }
        StubType::GroupParticipantAdd
        | StubType::GroupParticipantInvite
        | StubType::GroupParticipantAddRequestJoin => Some(ParticipantAction::Add),
        StubType::GroupParticipantDemote => Some(ParticipantAction::Demote),
        StubType::GroupParticipantPromote => Some(ParticipantAction::Promote),
        _ => None,
    };
    if let Some(action) = action {
        let participants = parse_participants(fields)?;
        if action == ParticipantAction::Add && includes_me(&participants, me, me_lid)? {
            chat.read_only = Some(false);
        }
        emit(GroupEvent::Participants {
            id,
            author,
            action,
            participants: participants.clone(),
        });
        if action == ParticipantAction::Remove && includes_me(&participants, me, me_lid)? {
            chat.read_only = Some(true);
        }
        return Ok(());
    }
    let change = match kind {
        StubType::GroupChangeAnnounce => Some(Change::Announce(
            first.as_deref().is_some_and(|s| s == "true" || s == "on"),
        )),
        StubType::GroupChangeRestrict => Some(Change::Restrict(
            first.as_deref().is_some_and(|s| s == "true" || s == "on"),
        )),
        StubType::GroupChangeSubject => {
            chat.name = Some(first.clone());
            Some(Change::Subject(first))
        }
        StubType::GroupChangeDescription => {
            chat.description = Some(first.clone());
            Some(Change::Description(first))
        }
        StubType::GroupChangeInviteLink => Some(Change::InviteCode(first)),
        StubType::GroupMemberAddMode => Some(Change::MemberAddMode(
            first.as_deref() == Some("all_member_add"),
        )),
        StubType::GroupMembershipJoinApprovalMode => {
            Some(Change::JoinApprovalMode(first.as_deref() == Some("on")))
        }
        StubType::GroupMembershipJoinApprovalRequestNonAdminAdd => {
            let p: Value = source_json(serde_json::from_str(
                fields
                    .first()
                    .ok_or(Error::Envelope("missing join participant"))?,
            )?);
            if p.is_null() {
                return Err(Error::Envelope("null join participant"));
            }
            emit(GroupEvent::JoinRequest {
                id,
                author,
                participant: p.get("lid").cloned(),
                participant_pn: p.get("pn").cloned(),
                participant_username: p.get("username").cloned(),
                parent_group_jid: p.get("parentGroupJid").cloned(),
                suppress_system_message: p.get("suppressSystemMessage").cloned(),
                action: fields.get(1).cloned(),
                method: fields.get(2).cloned(),
            });
            return Ok(());
        }
        _ => None,
    };
    if let Some(change) = change {
        emit(GroupEvent::Changed { id, author, change });
    }
    Ok(())
}
