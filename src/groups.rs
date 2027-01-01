//! Group metadata and management IQs translated from the upstream groups socket.
use crate::{
    binary::{BinaryNode, NodeContent},
    jid::{self, Jid},
};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{text}")]
    Response {
        code: u16,
        text: String,
        node: Box<BinaryNode>,
    },
    /// A request the caller got wrong, refused before anything is sent (400).
    #[error("{0}")]
    Invalid(&'static str),
    /// A group property update the server answered with a state other than
    /// `ACTIVE` (upstream's 405, with the answer as its `data`).
    #[error("group property update failed, group is in {state} state")]
    NotActive {
        state: String,
        data: serde_json::Value,
    },
}
impl Error {
    pub fn status_code(&self) -> u16 {
        match self {
            Self::Response { code, .. } => *code,
            Self::Invalid(_) => 400,
            Self::NotActive { .. } => 405,
        }
    }
}
/// Who may send the group's recent messages to new members (upstream
/// 7.3.1's `GroupMemberShareHistoryMode` as `groupCreate` and
/// `groupMemberShareHistoryMode` take it, 8146c17d).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberShareHistoryMode {
    AdminShare,
    AllMemberShare,
}
impl MemberShareHistoryMode {
    /// As `<member_share_group_history_mode>` names it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AdminShare => "admin_share",
            Self::AllMemberShare => "all_member_share",
        }
    }
    /// As the MEX mutation names it.
    pub fn mutation_value(self) -> &'static str {
        match self {
            Self::AdminShare => "ADMIN_SHARE",
            Self::AllMemberShare => "ALL_MEMBER_SHARE",
        }
    }
    /// Upstream's `mode === 'all_member_share' ? ... : 'ADMIN_SHARE'`:
    /// anything else is admin share.
    pub fn from_upstream(mode: &str) -> Self {
        if mode == "all_member_share" {
            Self::AllMemberShare
        } else {
            Self::AdminShare
        }
    }
}
/// Upstream's `GroupCreateOptions`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CreateOptions {
    /// Sent as `<member_share_group_history_mode>` inside `<create>`, only
    /// when set (WAWebGroupCreateJob).
    pub member_share_group_history_mode: Option<MemberShareHistoryMode>,
}
/// WAWebMexUpdateGroupPropertyJobMutation, the persisted query WA Web
/// changes a group property with.
pub const GROUP_UPDATE_PROPERTY_QUERY_ID: &str = "9418211574894172";
pub const GROUP_UPDATE_PROPERTY_PATH: &str = "xwa2_group_update_property";
/// The variables of `groupMemberShareHistoryMode`'s mutation.
pub fn member_share_history_mode_variables(
    jid: &str,
    mode: MemberShareHistoryMode,
) -> serde_json::Value {
    serde_json::json!({
        "group_id": jid,
        "update": {"member_share_group_history_mode": mode.mutation_value()},
    })
}
/// WAWebMexUpdateGroupPropertyJob: any state other than `ACTIVE` is a failure.
pub fn check_property_update(result: &serde_json::Value) -> Result<(), Error> {
    let state = result.as_object().and_then(|r| r.get("state"));
    match state {
        Some(state) if crate::newsletters::truthy(state) && state != "ACTIVE" => {
            Err(Error::NotActive {
                state: crate::newsletters::js_string(state),
                data: result.clone(),
            })
        }
        _ => Ok(()),
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AddressingMode {
    #[default]
    Pn,
    Lid,
}
/// A present numeric attribute; `None` represents the source's NaN/non-finite value.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Number(pub Option<f64>);
fn deserialize_number<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Number>, D::Error> {
    Option::<f64>::deserialize(deserializer).map(|value| Some(Number(value)))
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Participant {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phone_number: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    pub admin: Option<String>,
    /// The member's `error` attribute, when the answer has one (upstream
    /// v7.4.0, #3395).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// When they joined, in seconds (`join_time`; upstream v7.4.0, #3395).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_number"
    )]
    pub join_time: Option<Number>,
    /// `HISTORY_SENT` or `HISTORY_NOT_SENT`: whether they were sent the
    /// group's recent messages (upstream v7.4.0, #3395).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_sent_state: Option<String>,
}
/// A limit on how the group may grow (`<growth_locked>`, upstream v7.4.0,
/// #3395): its kind and when it ends, in seconds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GrowthLock {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(serialize_with = "js_whole")]
    pub expiration: Number,
}
/// A number as JavaScript writes it: `7`, not `7.0`; NaN is `null`.
fn js_whole<S: serde::Serializer>(value: &Number, serializer: S) -> Result<S::Ok, S::Error> {
    serde::Serialize::serialize(&value.0.map(crate::proto_json::js_number), serializer)
}
/// `null` kept apart from a missing field: `Some(None)` is upstream's `null`.
fn deserialize_present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<Option<T>>, D::Error> {
    Option::<T>::deserialize(deserializer).map(Some)
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Metadata {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notify: Option<String>,
    pub addressing_mode: AddressingMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject_owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject_owner_pn: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject_owner_username: Option<String>,
    /// `None` when the attribute is missing or empty; `Some(Number(None))`
    /// for upstream's NaN (upstream 326b5e10, taken early in R33).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_number"
    )]
    pub subject_time: Option<Number>,
    /// Missing or non-numeric wire attributes correspond to upstream NaN.
    pub size: Option<f64>,
    /// As [`Self::subject_time`].
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_number"
    )]
    pub creation: Option<Number>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_pn: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_username: Option<String>,
    #[serde(rename = "owner_country_code", skip_serializing_if = "Option::is_none")]
    pub owner_country_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desc: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desc_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desc_owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desc_owner_pn: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desc_owner_username: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_number"
    )]
    pub desc_time: Option<Number>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub linked_parent: Option<String>,
    /// The parent community's name, as `<linked_parent subject>` gives it
    /// (upstream v7.4.0, #3395).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked_parent_subject: Option<String>,
    /// `Some(true)` when our own request to join is waiting for an admin
    /// (`<membership_approval_request>`, upstream v7.4.0, #3395).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join_request_pending: Option<bool>,
    pub restrict: bool,
    pub announce: bool,
    /// Whether members may report messages to the group's admins
    /// (`<allow_admin_reports/>`, upstream 7.3.0, 9a48f2a4). `None` for
    /// community metadata, which upstream doesn't read it for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_admin_reports: Option<bool>,
    pub is_community: bool,
    pub is_community_announce: bool,
    /// Whether WhatsApp has suspended the group (`<suspended/>`, upstream 7.3.0).
    /// `None` for community metadata, which upstream doesn't read it for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspended: Option<bool>,
    pub join_approval_mode: bool,
    pub member_add_mode: bool,
    /// Who may share the group's recent messages with new members:
    /// `admin_share` or `all_member_share` (`<member_share_group_history_mode>`,
    /// upstream 7.2.0, 8146c17d); only when the group says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_share_group_history_mode: Option<String>,
    /// Upstream v7.4.0 (#3395): a community's number of groups
    /// (`<parent num_sub_groups>`) and whether joining its groups needs an
    /// admin's approval by default.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_number"
    )]
    pub subgroup_count: Option<Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_join_approval: Option<bool>,
    /// Upstream v7.4.0 (#3395): the group's restrictions and settings. `None`
    /// for community metadata, which upstream doesn't read them for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing_participant_identification: Option<bool>,
    /// `Some(true)` when the answer has `<group_join_context>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_join_context: Option<bool>,
    /// `admin_link` or `all_member_link`: who may share the invite link.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_link_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_frequently_forwarded: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_non_admin_sub_group_creation: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hidden_group: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_general_chat: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_add_disabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_safety_check: Option<bool>,
    /// `Some(None)` is upstream's `null`: the group isn't growth-locked.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub growth_lock: Option<Option<GrowthLock>>,
    /// What turned disappearing messages on (`<ephemeral trigger>`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_number"
    )]
    pub ephemeral_trigger: Option<Number>,
    pub participants: Vec<Participant>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_number"
    )]
    pub ephemeral_duration: Option<Number>,
}
fn attr(node: &BinaryNode, key: &str) -> Option<String> {
    node.attrs.get(key).cloned()
}
fn nonempty(node: &BinaryNode, key: &str) -> Option<String> {
    attr(node, key).filter(|s| !s.is_empty())
}
fn normalized(node: &BinaryNode, key: &str) -> Option<String> {
    nonempty(node, key).map(|s| jid::normalized_user(&s))
}
fn numeric(node: &BinaryNode, key: &str) -> Option<f64> {
    node.attrs.get(key).and_then(|s| {
        let n = crate::privacy::number(s);
        n.is_finite().then_some(n)
    })
}
pub fn extract_metadata(result: &BinaryNode) -> Result<Metadata, Error> {
    let Some(group) = result.child("group") else {
        if let Some(error) = result.child("error") {
            return Err(Error::Response {
                code: numeric(error, "code")
                    .filter(|c| *c >= 0.0 && *c <= f64::from(u16::MAX))
                    .map(|c| c as u16)
                    .unwrap_or(500),
                text: nonempty(error, "text")
                    .unwrap_or_else(|| "group metadata query failed".into()),
                node: Box::new(error.clone()),
            });
        }
        return Err(Error::Response {
            code: 500,
            text: "Invalid group metadata response: missing <group> node".into(),
            node: Box::new(result.clone()),
        });
    };
    extract_group(group)
}
/// Metadata of one `<group>` node.
pub fn extract_group(group: &BinaryNode) -> Result<Metadata, Error> {
    let id = nonempty(group, "id").ok_or_else(|| Error::Response {
        code: 500,
        text: "Invalid group metadata response: missing group id".into(),
        node: Box::new(group.clone()),
    })?;
    let description = group.child("description");
    let participants = group
        .children("participant")
        .map(|node| {
            let id = attr(node, "jid");
            // Upstream master #3284: hosted LIDs and numbers count too.
            let lid_jid = |jid: &str| {
                Jid::parse(jid).is_some_and(|j| j.is_lid_user() || j.is_hosted_lid_user())
            };
            let pn_jid = |jid: &str| {
                Jid::parse(jid).is_some_and(|j| j.is_pn_user() || j.is_hosted_pn_user())
            };
            let phone_number = attr(node, "phone_number")
                .filter(|pn| id.as_deref().is_some_and(lid_jid) && pn_jid(pn));
            let lid =
                attr(node, "lid").filter(|lid| id.as_deref().is_some_and(pn_jid) && lid_jid(lid));
            Participant {
                id,
                phone_number,
                lid,
                username: nonempty(node, "participant_username")
                    .or_else(|| nonempty(node, "username")),
                admin: nonempty(node, "type"),
                // Upstream v7.4.0 (#3395).
                error: nonempty(node, "error"),
                join_time: nonempty(node, "join_time").map(|_| Number(numeric(node, "join_time"))),
                history_sent_state: match node.attrs.get("group_history_sent").map(String::as_str) {
                    Some("true") => Some("HISTORY_SENT".into()),
                    Some("false") => Some("HISTORY_NOT_SENT".into()),
                    _ => None,
                },
            }
        })
        .collect::<Vec<_>>();
    Ok(Metadata {
        id: if id.contains('@') {
            id
        } else {
            format!("{id}@g.us")
        },
        notify: attr(group, "notify"),
        addressing_mode: if group
            .attrs
            .get("addressing_mode")
            .is_some_and(|s| s == "lid")
        {
            AddressingMode::Lid
        } else {
            AddressingMode::Pn
        },
        subject: attr(group, "subject"),
        subject_owner: attr(group, "s_o"),
        subject_owner_pn: attr(group, "s_o_pn"),
        subject_owner_username: attr(group, "s_o_username"),
        // `attrs.s_t ? +attrs.s_t : undefined` (an empty one is none).
        subject_time: nonempty(group, "s_t").map(|_| Number(numeric(group, "s_t"))),
        size: if nonempty(group, "size").is_some() {
            numeric(group, "size")
        } else {
            Some(participants.len() as f64)
        },
        creation: nonempty(group, "creation").map(|_| Number(numeric(group, "creation"))),
        owner: normalized(group, "creator"),
        owner_pn: normalized(group, "creator_pn"),
        owner_username: nonempty(group, "creator_username"),
        owner_country_code: attr(group, "creator_country_code"),
        desc: description.and_then(|d| d.child_string("body")),
        desc_id: description.and_then(|d| attr(d, "id")),
        desc_owner: description.and_then(|d| normalized(d, "participant")),
        desc_owner_pn: description.and_then(|d| normalized(d, "participant_pn")),
        desc_owner_username: description.and_then(|d| nonempty(d, "participant_username")),
        desc_time: description
            .filter(|d| nonempty(d, "t").is_some())
            .map(|d| Number(numeric(d, "t"))),
        linked_parent: group
            .child("linked_parent")
            .and_then(|n| nonempty(n, "jid")),
        linked_parent_subject: group
            .child("linked_parent")
            .and_then(|n| attr(n, "subject")),
        join_request_pending: group
            .child("membership_approval_request")
            .map(|_| true),
        restrict: group.child("locked").is_some(),
        announce: group.child("announcement").is_some(),
        allow_admin_reports: Some(group.child("allow_admin_reports").is_some()),
        is_community: group.child("parent").is_some(),
        is_community_announce: group.child("default_sub_group").is_some(),
        suspended: Some(group.child("suspended").is_some()),
        join_approval_mode: group.child("membership_approval_mode").is_some(),
        member_add_mode: group.child_string("member_add_mode").as_deref() == Some("all_member_add"),
        member_share_group_history_mode: group
            .child_string("member_share_group_history_mode")
            .filter(|mode| !mode.is_empty()),
        subgroup_count: group
            .child("parent")
            .filter(|p| nonempty(p, "num_sub_groups").is_some())
            .map(|p| Number(numeric(p, "num_sub_groups"))),
        default_join_approval: group
            .child("parent")
            .and_then(|p| nonempty(p, "default_membership_approval_mode"))
            .map(|mode| mode == "request_required"),
        missing_participant_identification: Some(
            group.child("missing_participant_identification").is_some(),
        ),
        group_join_context: group.child("group_join_context").map(|_| true),
        member_link_mode: group
            .child_string("member_link_mode")
            .filter(|mode| mode == "admin_link" || mode == "all_member_link"),
        no_frequently_forwarded: Some(group.child("no_frequently_forwarded").is_some()),
        allow_non_admin_sub_group_creation: Some(
            group.child("allow_non_admin_sub_group_creation").is_some(),
        ),
        hidden_group: Some(group.child("hidden_group").is_some()),
        is_general_chat: Some(group.child("general_chat").is_some()),
        auto_add_disabled: Some(group.child("auto_add_disabled").is_some()),
        group_safety_check: Some(group.child("group_safety_check").is_some()),
        growth_lock: Some(group.child("growth_locked").and_then(|lock| {
            let kind = nonempty(lock, "type")?;
            nonempty(lock, "expiration")?;
            Some(GrowthLock {
                kind,
                expiration: Number(numeric(lock, "expiration")),
            })
        })),
        ephemeral_trigger: group
            .child("ephemeral")
            .filter(|n| nonempty(n, "trigger").is_some())
            .map(|n| Number(numeric(n, "trigger"))),
        participants,
        ephemeral_duration: group
            .child("ephemeral")
            .filter(|n| nonempty(n, "expiration").is_some())
            .map(|n| Number(numeric(n, "expiration"))),
    })
}
/// A message members reported to the group's admins, with who reported it
/// (upstream 7.3.0's `GroupAdminReport`, 9a48f2a4).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminReport {
    pub message_id: String,
    pub reporters: Vec<AdminReporter>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdminReporter {
    pub jid: String,
    /// Seconds, as JavaScript's `Number(timestamp) || 0`: 0 when missing or
    /// not a number.
    #[serde(serialize_with = "js_number")]
    pub timestamp: f64,
}
/// A whole number as a JSON integer, as JavaScript writes it.
fn js_number<S: serde::Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
    serde::Serialize::serialize(&crate::proto_json::js_number(*value), serializer)
}
/// Upstream's `extractGroupAdminReports`: the `<report>`s of the answer's
/// `<reports>`, skipping those without a `message_id` and reporters without
/// a `jid`.
pub fn extract_admin_reports(result: &BinaryNode) -> Vec<AdminReport> {
    let Some(reports) = result.child("reports") else {
        return vec![];
    };
    reports
        .children("report")
        .filter_map(|report| {
            Some(AdminReport {
                message_id: nonempty(report, "message_id")?,
                reporters: report
                    .children("reporter")
                    .filter_map(|reporter| {
                        Some(AdminReporter {
                            jid: nonempty(reporter, "jid")?,
                            timestamp: reporter
                                .attrs
                                .get("timestamp")
                                .map(|t| crate::privacy::number(t))
                                .filter(|t| !t.is_nan() && *t != 0.0)
                                .unwrap_or(0.0),
                        })
                    })
                    .collect(),
            })
        })
        .collect()
}
pub fn extract_participating(result: &BinaryNode) -> Result<IndexMap<String, Metadata>, Error> {
    let mut groups = IndexMap::new();
    if let Some(node) = result.child("groups") {
        for group in node.children("group") {
            let metadata = extract_group(group)?;
            groups.insert(metadata.id.clone(), metadata);
        }
    }
    Ok(groups)
}
#[derive(Debug, Clone, Copy)]
pub enum ParticipantAction {
    Add,
    Remove,
    Promote,
    Demote,
    Modify,
}
impl ParticipantAction {
    pub fn tag(self) -> &'static str {
        match self {
            Self::Add => "add",
            Self::Remove => "remove",
            Self::Promote => "promote",
            Self::Demote => "demote",
            Self::Modify => "modify",
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub enum RequestAction {
    Approve,
    Reject,
}
impl RequestAction {
    pub fn tag(self) -> &'static str {
        match self {
            Self::Approve => "approve",
            Self::Reject => "reject",
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub enum Setting {
    Announcement,
    NotAnnouncement,
    Locked,
    Unlocked,
}
impl Setting {
    pub fn tag(self) -> &'static str {
        match self {
            Self::Announcement => "announcement",
            Self::NotAnnouncement => "not_announcement",
            Self::Locked => "locked",
            Self::Unlocked => "unlocked",
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub enum MemberAddMode {
    AdminAdd,
    AllMemberAdd,
}
impl MemberAddMode {
    pub fn text(self) -> &'static str {
        match self {
            Self::AdminAdd => "admin_add",
            Self::AllMemberAdd => "all_member_add",
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub enum JoinApprovalMode {
    On,
    Off,
}
impl JoinApprovalMode {
    pub fn text(self) -> &'static str {
        match self {
            Self::On => "on",
            Self::Off => "off",
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub enum QueryType {
    Get,
    Set,
}
pub fn query(jid: &str, kind: QueryType, content: Vec<BinaryNode>) -> BinaryNode {
    BinaryNode::new("iq")
        .attr(
            "type",
            match kind {
                QueryType::Get => "get",
                QueryType::Set => "set",
            },
        )
        .attr("xmlns", "w:g2")
        .attr("to", jid)
        .with_content(NodeContent::Children(content))
}
pub fn participant_nodes(participants: &[String]) -> Vec<BinaryNode> {
    participants
        .iter()
        .map(|jid| BinaryNode::new("participant").attr("jid", jid))
        .collect()
}
pub fn description_node(description: Option<&str>, previous: Option<&str>, id: &str) -> BinaryNode {
    let mut node = BinaryNode::new("description");
    if let Some(description) = description.filter(|s| !s.is_empty()) {
        node = node.attr("id", id).with_content(NodeContent::Children(vec![
            BinaryNode::new("body")
                .with_content(NodeContent::Bytes(description.as_bytes().to_vec())),
        ]));
    } else {
        node = node.attr("delete", "true");
    }
    if let Some(previous) = previous.filter(|s| !s.is_empty()) {
        node = node.attr("prev", previous);
    }
    node
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParticipantResult {
    pub status: String,
    /// The participant's LID in a `lid` group.
    pub jid: Option<String>,
    /// The participant's phone number JID, when the server sends it.
    pub phone_number: Option<String>,
    pub content: Option<BinaryNode>,
}
pub fn participant_results(
    result: Option<&BinaryNode>,
    include_content: bool,
) -> Vec<ParticipantResult> {
    result
        .into_iter()
        .flat_map(|n| n.children("participant"))
        .map(|node| ParticipantResult {
            status: nonempty(node, "error").unwrap_or_else(|| "200".into()),
            jid: attr(node, "jid"),
            phone_number: nonempty(node, "phone_number"),
            content: include_content.then(|| node.clone()),
        })
        .collect()
}

/// The group IQs upstream's `groups.ts` sends and the parts of their replies
/// it reads, as pure functions: the socket sends them and adds the I/O
/// (fresh IDs, metadata lookups, events). Communities reuse most of them.
pub mod request {
    use super::{
        JoinApprovalMode, MemberAddMode, ParticipantAction, QueryType, RequestAction, Setting,
        description_node, participant_nodes, query,
    };
    use crate::binary::{BinaryNode, NodeContent};
    use indexmap::IndexMap;

    fn children(tag: &str, children: Vec<BinaryNode>) -> BinaryNode {
        BinaryNode::new(tag).with_content(NodeContent::Children(children))
    }

    /// `groupMetadata` (and `communityMetadata`).
    pub fn metadata(jid: &str) -> BinaryNode {
        query(
            jid,
            QueryType::Get,
            vec![BinaryNode::new("query").attr("request", "interactive")],
        )
    }

    /// `groupFetchAllParticipating` (and the community one).
    pub fn fetch_all_participating() -> BinaryNode {
        BinaryNode::new("iq")
            .attr("to", "@g.us")
            .attr("xmlns", "w:g2")
            .attr("type", "get")
            .with_content(NodeContent::Children(vec![children(
                "participating",
                vec![
                    BinaryNode::new("participants"),
                    BinaryNode::new("description"),
                ],
            )]))
    }

    /// `groupCreate`, with the message ID upstream generates as `key`.
    pub fn create(subject: &str, participants: &[String], key: &str) -> BinaryNode {
        create_with(subject, participants, key, &Default::default())
    }
    /// `groupCreate` with its options (upstream 7.3.1, 8146c17d): who may
    /// share the group's history, only when set.
    pub fn create_with(
        subject: &str,
        participants: &[String],
        key: &str,
        options: &super::CreateOptions,
    ) -> BinaryNode {
        let mut content = participant_nodes(participants);
        if let Some(mode) = options.member_share_group_history_mode {
            content.push(
                BinaryNode::new("member_share_group_history_mode")
                    .with_content(NodeContent::Text(mode.as_str().into())),
            );
        }
        query(
            "@g.us",
            QueryType::Set,
            vec![
                BinaryNode::new("create")
                    .attr("subject", subject)
                    .attr("key", key)
                    .with_content(NodeContent::Children(content)),
            ],
        )
    }

    /// `groupLeave`; communities leave with `kind` `community`.
    pub fn leave(id: &str, kind: &str) -> BinaryNode {
        query(
            "@g.us",
            QueryType::Set,
            vec![children(
                "leave",
                vec![BinaryNode::new(kind).attr("id", id)],
            )],
        )
    }

    pub fn update_subject(jid: &str, subject: &str) -> BinaryNode {
        query(
            jid,
            QueryType::Set,
            vec![
                BinaryNode::new("subject")
                    .with_content(NodeContent::Bytes(subject.as_bytes().to_vec())),
            ],
        )
    }

    pub fn request_participants_list(jid: &str) -> BinaryNode {
        query(
            jid,
            QueryType::Get,
            vec![BinaryNode::new("membership_approval_requests")],
        )
    }

    /// The attributes of each pending join request in the reply.
    pub fn approval_requests(result: &BinaryNode) -> Vec<IndexMap<String, String>> {
        result
            .child("membership_approval_requests")
            .into_iter()
            .flat_map(|n| n.children("membership_approval_request"))
            .map(|n| n.attrs.clone())
            .collect()
    }

    pub fn request_participants_update(
        jid: &str,
        participants: &[String],
        action: RequestAction,
    ) -> BinaryNode {
        query(
            jid,
            QueryType::Set,
            vec![children(
                "membership_requests_action",
                vec![children(action.tag(), participant_nodes(participants))],
            )],
        )
    }

    /// `groupParticipantsUpdate`. A community removal also removes the member
    /// from its linked groups (`linked_groups`).
    pub fn participants_update(
        jid: &str,
        participants: &[String],
        action: ParticipantAction,
        linked_groups: bool,
    ) -> BinaryNode {
        let mut node = BinaryNode::new(action.tag());
        if linked_groups && matches!(action, ParticipantAction::Remove) {
            node = node.attr("linked_groups", "true");
        }
        query(
            jid,
            QueryType::Set,
            vec![node.with_content(NodeContent::Children(participant_nodes(participants)))],
        )
    }

    /// `groupUpdateDescription`: `previous` is the current description's ID,
    /// `id` a fresh one (unused when the description is removed).
    pub fn update_description(
        jid: &str,
        description: Option<&str>,
        previous: Option<&str>,
        id: &str,
    ) -> BinaryNode {
        query(
            jid,
            QueryType::Set,
            vec![description_node(description, previous, id)],
        )
    }

    /// `groupInviteCode` (`revoke` false) and `groupRevokeInvite` (true).
    pub fn invite_code(jid: &str, revoke: bool) -> BinaryNode {
        let kind = if revoke {
            QueryType::Set
        } else {
            QueryType::Get
        };
        query(jid, kind, vec![BinaryNode::new("invite")])
    }

    /// The code in an invite-code reply.
    pub fn code(result: &BinaryNode) -> Option<String> {
        result
            .child("invite")
            .and_then(|n| n.attrs.get("code"))
            .cloned()
    }

    /// `groupAcceptInvite` (and the community one).
    pub fn accept_invite(code: &str) -> BinaryNode {
        query(
            "@g.us",
            QueryType::Set,
            vec![BinaryNode::new("invite").attr("code", code)],
        )
    }

    /// The JID joined, from the reply's `group` (or `community`) child.
    pub fn joined(result: &BinaryNode, kind: &str) -> Option<String> {
        result.child(kind).and_then(|n| n.attrs.get("jid")).cloned()
    }

    /// `groupAcceptInviteV4`'s IQ: `admin` is whoever sent the invite. A group
    /// JID missing from the invite leaves out `to`, as upstream's undefined does.
    pub fn accept_invite_v4(
        group: Option<&str>,
        code: Option<&str>,
        expiration: i64,
        admin: Option<&str>,
    ) -> BinaryNode {
        let mut accept = BinaryNode::new("accept");
        if let Some(code) = code {
            accept = accept.attr("code", code);
        }
        accept = accept.attr("expiration", expiration.to_string());
        if let Some(admin) = admin {
            accept = accept.attr("admin", admin);
        }
        let mut iq = query("", QueryType::Set, vec![accept]);
        match group {
            Some(group) => iq.attrs.insert("to".into(), group.to_owned()),
            None => iq.attrs.shift_remove("to"),
        };
        iq
    }

    pub fn revoke_invite_v4(jid: &str, invited: &str) -> BinaryNode {
        query(
            jid,
            QueryType::Set,
            vec![children(
                "revoke",
                vec![BinaryNode::new("participant").attr("jid", invited)],
            )],
        )
    }

    pub fn get_invite_info(code: &str) -> BinaryNode {
        query(
            "@g.us",
            QueryType::Get,
            vec![BinaryNode::new("invite").attr("code", code)],
        )
    }

    /// `groupToggleEphemeral`: 0 turns disappearing messages off.
    pub fn toggle_ephemeral(jid: &str, expiration: u64) -> BinaryNode {
        let node = if expiration == 0 {
            BinaryNode::new("not_ephemeral")
        } else {
            BinaryNode::new("ephemeral").attr("expiration", expiration.to_string())
        };
        query(jid, QueryType::Set, vec![node])
    }

    pub fn setting_update(jid: &str, setting: Setting) -> BinaryNode {
        query(jid, QueryType::Set, vec![BinaryNode::new(setting.tag())])
    }

    /// `groupAllowAdminReports` (upstream 7.3.0, 9a48f2a4 and fe954779).
    pub fn allow_admin_reports(jid: &str, allow: bool) -> BinaryNode {
        query(
            jid,
            QueryType::Set,
            vec![BinaryNode::new(if allow {
                "allow_admin_reports"
            } else {
                "not_allow_admin_reports"
            })],
        )
    }

    /// `groupFetchAdminReports`.
    pub fn fetch_admin_reports(jid: &str) -> BinaryNode {
        query(jid, QueryType::Get, vec![BinaryNode::new("reports")])
    }

    /// `groupReportMessageToAdmins`.
    pub fn report_message_to_admins(jid: &str, message_id: &str) -> BinaryNode {
        query(
            jid,
            QueryType::Set,
            vec![children(
                "reports",
                vec![BinaryNode::new("report").attr("message_id", message_id)],
            )],
        )
    }

    pub fn member_add_mode(jid: &str, mode: MemberAddMode) -> BinaryNode {
        query(
            jid,
            QueryType::Set,
            vec![
                BinaryNode::new("member_add_mode")
                    .with_content(NodeContent::Text(mode.text().into())),
            ],
        )
    }

    /// `groupJoinApprovalMode`; communities use `kind` `community_join`, groups
    /// `group_join`.
    pub fn join_approval_mode(jid: &str, mode: JoinApprovalMode, kind: &str) -> BinaryNode {
        query(
            jid,
            QueryType::Set,
            vec![children(
                "membership_approval_mode",
                vec![BinaryNode::new(kind).attr("state", mode.text())],
            )],
        )
    }
}
