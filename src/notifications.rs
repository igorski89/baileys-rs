//! Group, picture, account-sync and contacts notification parsing with generated stub messages.
use crate::{
    binary::{BinaryNode, NodeContent},
    groups, jid, proto,
};
use proto::web_message_info::StubType;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Upstream dereferences the first child of these notifications unconditionally.
    #[error("notification has no child node")]
    MissingChild,
    #[error(transparent)]
    Group(#[from] groups::Error),
}
/// A created group with the acting participant, published as groups.upsert.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupUpsert {
    pub metadata: groups::Metadata,
    pub author: Option<String>,
    pub author_pn: Option<String>,
    pub author_username: Option<String>,
}
impl GroupUpsert {
    /// The chats.upsert entry for the new group. Creation is a JS number
    /// upstream; a value a uint64 cannot hold is kept as a runtime field.
    pub fn chat(&self) -> crate::history::Chat {
        let mut chat = crate::history::Chat {
            conversation: proto::Conversation {
                id: self.metadata.id.clone(),
                name: self.metadata.subject.clone(),
                ..Default::default()
            },
            last_message_recv_timestamp: None,
            runtime_fields: Default::default(),
        };
        // A missing creation leaves the field out, as undefined does.
        let Some(groups::Number(creation)) = self.metadata.creation else {
            return chat;
        };
        match creation {
            Some(time) if time >= 0.0 && time.fract() == 0.0 && time < 2f64.powi(64) => {
                chat.conversation.conversation_timestamp = Some(time as u64)
            }
            time => {
                chat.runtime_fields.insert(
                    "conversationTimestamp".into(),
                    time.and_then(serde_json::Number::from_f64)
                        .map_or(serde_json::Value::Null, Into::into),
                );
            }
        }
        chat
    }
}
/// The stored form of an account's default disappearing mode. Credentials
/// hold integers, so a NaN or out-of-range source value has no stored form.
pub fn disappearing_mode(duration: f64, timestamp: f64) -> crate::auth::DisappearingMode {
    crate::auth::DisappearingMode {
        ephemeral_expiration: (duration.is_finite()
            && duration >= 0.0
            && duration <= u32::MAX as f64)
            .then_some(duration as u32),
        ephemeral_setting_timestamp: timestamp.is_finite().then_some(timestamp as i64),
    }
}
/// The collections a `server_sync` notification asks to resync, once each,
/// in order (upstream 7.2.1, #3019).
pub fn server_sync_collections(node: &BinaryNode) -> Vec<String> {
    let mut names: Vec<String> = vec![];
    for collection in node.children("collection") {
        if let Some(name) = collection.attrs.get("name").filter(|n| !n.is_empty())
            && !names.contains(name)
        {
            names.push(name.clone());
        }
    }
    names
}
#[derive(Debug, Clone, PartialEq)]
pub enum Effect {
    /// chats.upsert followed by groups.upsert for a `create` group notification.
    GroupCreated(Box<GroupUpsert>),
    /// contacts.update with imgUrl `changed` or `removed`.
    Picture { id: String, removed: bool },
    /// The default disappearing timer of an `account_sync` notification
    /// (upstream v7.4.0, #3397): `mode` is stored unless the credentials
    /// already have it or a newer one, and is `None` when the node only says
    /// that the timer changed. `refetch` (the `modify` action) reads the timer
    /// again without holding up the ack.
    DisappearingMode {
        mode: Option<crate::account_notifications::DefaultDisappearingMode>,
        refetch: bool,
    },
    /// `account.notice` for an `account_sync` `<notice>` or `<tos>` (#3397).
    Notices(Vec<crate::account_notifications::AccountNotice>),
    /// What a `contacts` notification asks for (#3397).
    Contacts(crate::account_notifications::ContactsNotification),
    /// blocklist.update for one account_sync item.
    Blocklist { jid: Option<String>, add: bool },
    /// A group change published without a stub message (a suspension).
    Group(Box<crate::messages::group_effects::GroupEvent>),
}
/// A `w:gp2` stub message with the runtime key properties upstream v7.4.0
/// keeps on it (#3395: `participantAlt`, `participantUsername`,
/// `addressingMode`), and the key's usernames to learn before it.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupMessage {
    pub message: proto::WebMessageInfo,
    pub key_metadata: crate::messages::KeyMetadata,
    pub key_usernames: Vec<crate::username::Update>,
}
/// What a `w:gp2` notification does, in upstream v7.4.0's order (#3395).
#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    /// LID-PN pairs to learn: those of every action first, then a created
    /// group's.
    Pairs(Vec<crate::signal::mapping::Mapping>),
    /// Usernames to learn, one `contacts.update` per batch.
    Usernames(Vec<crate::username::Update>),
    Effect(Effect),
    /// A stub message, upserted as `append`.
    Message(Box<GroupMessage>),
    /// An action that could not be read: logged, its siblings still run.
    Failed {
        tag: String,
        error: String,
    },
}
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Notification {
    /// A `w:gp2` notification's work, in order; the other fields are empty
    /// for one (upstream v7.4.0, #3395).
    pub steps: Vec<Step>,
    pub effects: Vec<Effect>,
    /// Stub message for upsertMessage(.., 'append'), with its final key and timestamp.
    pub message: Option<proto::WebMessageInfo>,
    /// Usernames to learn while the notification is processed, one
    /// `contacts.update` per batch (upstream 7.2.4): a created group's
    /// metadata, or the participants of a change.
    pub usernames: Vec<Vec<crate::username::Update>>,
    /// Usernames of the stub message's key, learned after [`Self::effects`]
    /// and before the message is upserted.
    pub key_usernames: Vec<crate::username::Update>,
    /// LID-PN pairs a `w:gp2` notification carries (upstream master #3284),
    /// learned before its effects.
    pub lid_mappings: Vec<crate::signal::mapping::Mapping>,
}
/// Notification types parsed by [`process`].
/// Whether an `<identity>` notification from `from` is about our own primary
/// device. As upstream master #3581 (4a3bb172, `identity-change-handler.ts`):
/// the comparison stays in one namespace, a LID (or hosted LID) `from` against
/// our LID and any other against our id, because a number can share digits
/// with a LID. An empty id counts as absent.
pub fn is_self_primary_identity(from: &str, me_id: Option<&str>, me_lid: Option<&str>) -> bool {
    // Upstream's `isLidUser` and `isHostedLidUser` test the suffix.
    let is_lid = from.ends_with("@lid") || from.ends_with("@hosted.lid");
    let me = if is_lid { me_lid } else { me_id };
    me.is_some_and(|me| !me.is_empty() && crate::jid::are_same_user(from, me))
}

pub fn is_supported(kind: Option<&str>) -> bool {
    matches!(
        kind,
        Some("w:gp2" | "picture" | "account_sync" | "contacts")
    )
}

// Fields assigned by processNotification before handleNotification completes the key.
#[derive(Default)]
struct Partial {
    assigned: bool,
    key_participant: Option<Option<String>>,
    key_participant_alt: Option<Option<String>>,
    participant: Option<String>,
    stub_type: Option<StubType>,
    stub_parameters: Vec<String>,
    message: Option<proto::Message>,
}
impl Partial {
    fn stub(&mut self, kind: StubType, parameters: Vec<String>) {
        self.assigned = true;
        self.stub_type = Some(kind);
        self.stub_parameters = parameters;
    }
}
fn attr(node: &BinaryNode, name: &str) -> Option<String> {
    node.attrs.get(name).cloned()
}
fn truthy(node: &BinaryNode, name: &str) -> Option<String> {
    attr(node, name).filter(|s| !s.is_empty())
}
// protobufjs fromObject applies String() to repeated string elements.
fn string(value: Option<String>) -> String {
    value.unwrap_or_else(|| "undefined".into())
}
fn same_user(first: Option<&str>, second: Option<&str>) -> bool {
    let user = |value: Option<&str>| value.and_then(jid::Jid::parse).map(|jid| jid.user);
    user(first) == user(second)
}
// Buffer/string content toString(); other content is not a scalar.
fn content_string(node: &BinaryNode) -> Option<String> {
    match &node.content {
        Some(NodeContent::Text(text)) => Some(text.clone()),
        Some(NodeContent::Bytes(bytes)) => Some(String::from_utf8_lossy(bytes).into_owned()),
        _ => None,
    }
}
// Long.fromValue(number) reinterpreted as unsigned, as fromObject does for uint64.
pub(crate) fn long(value: f64) -> u64 {
    const TWO_63: f64 = 9_223_372_036_854_775_808.0;
    if value.is_nan() {
        0
    } else if value <= -TWO_63 {
        i64::MIN as u64
    } else if value + 1.0 >= TWO_63 {
        i64::MAX as u64
    } else {
        value.trunc() as i64 as u64
    }
}
/// protococktail's `fromObject` of a uint64 from a number (v7.4.0,
/// long.js `Long.fromNumber(v, true)`): NaN and negatives are 0, 2^64 and
/// above the largest value, the rest truncated.
pub(crate) fn unsigned_long(value: f64) -> u64 {
    if value.is_nan() || value < 0.0 {
        0
    } else if value >= 18_446_744_073_709_551_616.0 {
        u64::MAX
    } else {
        value.trunc() as u64
    }
}
// JavaScript ToUint32, used by fromObject's `>>> 0`.
fn uint32(value: f64) -> u32 {
    if !value.is_finite() {
        return 0;
    }
    value.trunc().rem_euclid(4_294_967_296.0) as u32
}
/// Upstream v7.4.0's `sameAddress`: both present, the same kind of address
/// (a LID or hosted LID against one, anything else against the rest) and
/// the same user.
fn same_address(a: Option<&str>, b: Option<&str>) -> bool {
    let (Some(a), Some(b)) = (a.filter(|s| !s.is_empty()), b.filter(|s| !s.is_empty())) else {
        return false;
    };
    let lid =
        |jid: &str| jid::Jid::parse(jid).is_some_and(|j| j.is_lid_user() || j.is_hosted_lid_user());
    lid(a) == lid(b) && jid::are_same_user(a, b)
}
fn lid_jid(value: Option<&str>) -> bool {
    value
        .and_then(jid::Jid::parse)
        .is_some_and(|j| j.is_lid_user() || j.is_hosted_lid_user())
}
fn pn_jid(value: Option<&str>) -> bool {
    value
        .and_then(jid::Jid::parse)
        .is_some_and(|j| j.is_pn_user() || j.is_hosted_pn_user())
}
/// JavaScript's `Number(text)`; `None` is NaN.
fn number(text: &str) -> Option<f64> {
    let n = crate::privacy::number(text);
    (!n.is_nan()).then_some(n)
}
/// Upstream v7.4.0's `getParticipantUsernames`: the username of each node
/// that has one, keyed by its LID when it gives one.
fn participant_usernames<'a>(
    nodes: impl IntoIterator<Item = &'a BinaryNode>,
) -> Vec<crate::username::Update> {
    nodes
        .into_iter()
        .filter_map(|node| {
            let username =
                truthy(node, "participant_username").or_else(|| truthy(node, "username"))?;
            let lid = attr(node, "lid").filter(|lid| lid_jid(Some(lid)));
            Some(crate::username::Update::new(
                lid.or_else(|| attr(node, "jid")).as_deref(),
                Some(&username),
            ))
        })
        .collect()
}
/// A participant of a `w:gp2` action as upstream v7.4.0 publishes it:
/// in the stub parameters and in `community-participants.update`.
fn participant_value(p: &BinaryNode, admin: bool, reason: Option<&String>) -> serde_json::Value {
    let id = attr(p, "jid");
    let phone = attr(p, "phone_number");
    let lid = attr(p, "lid");
    let mut value = serde_json::Map::new();
    value.insert("id".into(), id.clone().into());
    if lid_jid(id.as_deref()) && pn_jid(phone.as_deref()) {
        value.insert("phoneNumber".into(), phone.into());
    }
    if pn_jid(id.as_deref()) && lid_jid(lid.as_deref()) {
        value.insert("lid".into(), lid.into());
    }
    if let Some(username) = truthy(p, "participant_username").or_else(|| truthy(p, "username")) {
        value.insert("username".into(), username.into());
    }
    if admin {
        value.insert("admin".into(), truthy(p, "type").into());
    }
    if let Some(time) = truthy(p, "join_time") {
        value.insert(
            "joinTime".into(),
            number(&time).map_or(serde_json::Value::Null, crate::proto_json::js_number),
        );
    }
    if let Some(state) = attr(p, "group_history_sent_state") {
        value.insert("historySentState".into(), state.into());
    }
    if let Some(reason) = reason {
        value.insert("reason".into(), reason.clone().into());
    }
    serde_json::Value::Object(value)
}
/// What one action of a `w:gp2` notification adds to the notification's
/// stub messages.
#[derive(Default)]
struct Stub {
    key_participant: Option<Option<String>>,
    key_participant_alt: Option<Option<String>>,
    stub_type: Option<StubType>,
    stub_parameters: Option<Vec<String>>,
    message: Option<proto::Message>,
}
impl Stub {
    fn of(kind: StubType, parameters: Vec<String>) -> Self {
        Self {
            stub_type: Some(kind),
            stub_parameters: Some(parameters),
            ..Default::default()
        }
    }
}
/// The stub message of a `w:gp2` action, completed as upstream v7.4.0's
/// `appendNotification` does: `index` 0 keeps the wire id, later stubs of
/// the same notification get `-1`, `-2`, …
fn group_stub(
    node: &BinaryNode,
    stub: Stub,
    index: usize,
    me_id: &str,
    me_lid: Option<&str>,
) -> Box<GroupMessage> {
    let remote = attr(node, "from");
    let participant = attr(node, "participant");
    let context = crate::messages::addressing_context(node);
    let actor = participant
        .clone()
        .filter(|s| !s.is_empty())
        .or_else(|| remote.clone());
    let alt = context.sender_alt.clone();
    let from_me = same_address(actor.as_deref(), Some(me_id))
        || same_address(actor.as_deref(), me_lid)
        || same_address(alt.as_deref(), Some(me_id))
        || same_address(alt.as_deref(), me_lid);
    // `${id}-${index}`, as a template literal writes a missing id.
    let id = match (attr(node, "id"), index) {
        (id, 0) => id,
        (id, index) => Some(format!("{}-{index}", id.as_deref().unwrap_or("undefined"))),
    };
    let key_participant = stub.key_participant.unwrap_or_else(|| participant.clone());
    let metadata = crate::messages::KeyMetadata {
        participant_alt: stub.key_participant_alt.unwrap_or(alt),
        participant_username: attr(node, "participant_username"),
        addressing_mode: context.addressing_mode,
        ..Default::default()
    };
    let key = proto::MessageKey {
        remote_jid: remote,
        from_me: Some(from_me),
        id,
        participant: key_participant,
    };
    // Only a key with a username teaches one (upstream v7.4.0).
    let key_usernames = if metadata
        .participant_username
        .as_deref()
        .is_some_and(|u| !u.is_empty())
    {
        crate::username::message_key_usernames(&key, &metadata).to_vec()
    } else {
        vec![]
    };
    Box::new(GroupMessage {
        message: proto::WebMessageInfo {
            key: Some(key),
            participant,
            message_timestamp: Some(unsigned_long(
                node.attrs
                    .get("t")
                    .map_or(f64::NAN, |s| crate::privacy::number(s)),
            )),
            message_stub_type: stub.stub_type.map(|kind| kind as i32),
            message_stub_parameters: stub.stub_parameters.unwrap_or_default(),
            message: stub.message,
            push_name: truthy(node, "notify"),
            ..Default::default()
        },
        key_metadata: metadata,
        key_usernames,
    })
}
/// One action of a `w:gp2` notification, as upstream v7.4.0's
/// `handleGroupNotification`: its events, learned usernames and pairs, and
/// stub messages, in the order upstream makes them.
fn group_action(
    full: &BinaryNode,
    child: &BinaryNode,
    steps: &mut Vec<Step>,
    append: &mut dyn FnMut(&mut Vec<Step>, Stub),
) -> Result<(), Error> {
    use crate::messages::group_effects::{
        Author, Change, GroupEvent, GroupUpdate, LinkedGroupChange,
    };
    let acting_lid = attr(full, "participant");
    let acting_pn = attr(full, "participant_pn");
    let acting_username = attr(full, "participant_username");
    let id = attr(full, "from")
        .map(|from| jid::normalized_user(&from))
        .unwrap_or_default();
    let timestamp = full.attrs.get("t").and_then(|t| number(t));
    let author = Author {
        jid: acting_lid.clone(),
        pn: acting_pn.clone(),
        username: acting_username.clone(),
    };
    let event = |steps: &mut Vec<Step>, event: GroupEvent| {
        steps.push(Step::Effect(Effect::Group(Box::new(event))));
    };
    let update = |steps: &mut Vec<Step>, change: Change| {
        steps.push(Step::Effect(Effect::Group(Box::new(GroupEvent::Changed {
            id: id.clone(),
            author: author.clone(),
            change,
        }))));
    };
    let fields = |steps: &mut Vec<Step>, fields: GroupUpdate| {
        update(steps, Change::Fields(Box::new(fields)))
    };
    let usernames = |steps: &mut Vec<Step>, updates: Vec<crate::username::Update>| {
        if !updates.is_empty() {
            steps.push(Step::Usernames(updates));
        }
    };
    let is_actor = |jid: Option<&str>| {
        jid.is_some_and(|j| !j.is_empty())
            && (same_address(jid, acting_lid.as_deref())
                || same_address(jid, acting_pn.as_deref())
                || same_address(jid, full.attrs.get("participant_lid").map(String::as_str)))
    };
    let mut stub = Stub::default();
    match child.tag.as_str() {
        "delete" => event(
            steps,
            GroupEvent::Deleted {
                id: id.clone(),
                timestamp,
                author: acting_lid.clone(),
                reason: attr(child, "reason"),
            },
        ),
        "reports" => event(
            steps,
            GroupEvent::AdminReport {
                id: id.clone(),
                timestamp,
            },
        ),
        "revoke" => {
            for p in child.children("participant") {
                if let (Some(participant), Some(expiration)) =
                    (truthy(p, "jid"), truthy(p, "expiration"))
                {
                    event(
                        steps,
                        GroupEvent::InviteRevoked {
                            id: id.clone(),
                            participant,
                            expiration: number(&expiration),
                            author: acting_lid.clone(),
                        },
                    );
                }
            }
        }
        "link" | "unlink" => {
            let link = child.tag == "link";
            let direction = attr(child, if link { "link_type" } else { "unlink_type" });
            let Some(direction) = direction
                .filter(|d| matches!(d.as_str(), "parent_group" | "sub_group" | "sibling_group"))
            else {
                return Ok(());
            };
            let groups: Vec<LinkedGroupChange> = child
                .children("group")
                .filter_map(|group| {
                    let jid = truthy(group, "jid").filter(|j| j.ends_with("@g.us"))?;
                    Some(LinkedGroupChange {
                        id: jid,
                        subject: attr(group, "subject"),
                        subject_time: truthy(group, "s_t").map(|t| number(&t)),
                        hidden_group: (direction != "parent_group" && link)
                            .then(|| group.child("hidden_group").is_some()),
                    })
                })
                .collect();
            if direction == "parent_group" && (!groups.is_empty() || !link) {
                let parent = if link { groups.first() } else { None };
                fields(
                    steps,
                    GroupUpdate {
                        linked_parent: parent.map(|p| p.id.clone()),
                        linked_parent_subject: parent.and_then(|p| p.subject.clone()),
                        ..Default::default()
                    },
                );
            }
            event(
                steps,
                GroupEvent::CommunityGroups {
                    id: id.clone(),
                    action: child.tag.clone(),
                    direction,
                    groups,
                    reason: attr(child, "unlink_reason"),
                    author: acting_lid.clone(),
                    timestamp,
                },
            );
        }
        "no_frequently_forwarded" | "frequently_forwarded_ok" => fields(
            steps,
            GroupUpdate {
                no_frequently_forwarded: Some(child.tag == "no_frequently_forwarded"),
                ..Default::default()
            },
        ),
        "allow_non_admin_sub_group_creation" | "not_allow_non_admin_sub_group_creation" => fields(
            steps,
            GroupUpdate {
                allow_non_admin_sub_group_creation: Some(
                    child.tag == "allow_non_admin_sub_group_creation",
                ),
                ..Default::default()
            },
        ),
        "growth_locked" => {
            if let (Some(kind), Some(expiration)) =
                (truthy(child, "type"), truthy(child, "expiration"))
            {
                fields(
                    steps,
                    GroupUpdate {
                        growth_lock: Some(Some(groups::GrowthLock {
                            kind,
                            expiration: groups::Number(number(&expiration)),
                        })),
                        ..Default::default()
                    },
                );
            }
        }
        "growth_unlocked" => fields(
            steps,
            GroupUpdate {
                growth_lock: Some(None),
                ..Default::default()
            },
        ),
        "auto_add_disabled" => fields(
            steps,
            GroupUpdate {
                auto_add_disabled: Some(true),
                ..Default::default()
            },
        ),
        "group_safety_check" => fields(
            steps,
            GroupUpdate {
                group_safety_check: Some(true),
                ..Default::default()
            },
        ),
        "missing_participant_identification" => fields(
            steps,
            GroupUpdate {
                missing_participant_identification: Some(true),
                ..Default::default()
            },
        ),
        "groups_dirty" => {
            let mut jids: Vec<String> = vec![];
            for group in child.children("group") {
                if let Some(jid) = truthy(group, "jid").filter(|j| j.ends_with("@g.us"))
                    && !jids.contains(&jid)
                {
                    jids.push(jid);
                }
            }
            if !jids.is_empty() {
                event(steps, GroupEvent::Dirty(jids));
            }
        }
        "create" => {
            let metadata = groups::extract_metadata(child)?;
            usernames(steps, crate::username::group_metadata_usernames(&metadata));
            steps.push(Step::Pairs(crate::socket::lid_learning_group_pairs(
                &metadata,
            )));
            stub = Stub::of(
                StubType::GroupCreate,
                vec![string(metadata.subject.clone())],
            );
            stub.key_participant = Some(metadata.owner.clone());
            stub.key_participant_alt = Some(metadata.owner_pn.clone());
            steps.push(Step::Effect(Effect::GroupCreated(Box::new(GroupUpsert {
                metadata,
                author: acting_lid.clone(),
                author_pn: acting_pn.clone(),
                author_username: acting_username.clone(),
            }))));
        }
        "ephemeral" | "not_ephemeral" => {
            let expiration = truthy(child, "expiration");
            fields(
                steps,
                GroupUpdate {
                    ephemeral_duration: Some(expiration.as_deref().map_or(Some(0.0), number)),
                    ephemeral_trigger: truthy(child, "trigger").map(|t| number(&t)),
                    ..Default::default()
                },
            );
            stub.message = Some(proto::Message {
                protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                    r#type: Some(proto::message::protocol_message::Type::EphemeralSetting as i32),
                    ephemeral_expiration: Some(uint32(
                        expiration.map_or(0.0, |s| crate::privacy::number(&s)),
                    )),
                    ..Default::default()
                })),
                ..Default::default()
            });
        }
        "modify"
        | "linked_group_promote"
        | "linked_group_demote"
        | "promote"
        | "demote"
        | "remove"
        | "add"
        | "leave" => {
            let nodes: Vec<_> = child.children("participant").collect();
            let reason = child.attrs.get("reason");
            let participants: Vec<(&BinaryNode, serde_json::Value)> = nodes
                .iter()
                .filter(|p| truthy(p, "jid").is_some())
                .map(|p| (*p, participant_value(p, child.tag != "modify", reason)))
                .collect();
            usernames(steps, participant_usernames(nodes.iter().copied()));
            if let Some(action) = child.tag.strip_prefix("linked_group_") {
                if !participants.is_empty() {
                    event(
                        steps,
                        GroupEvent::CommunityParticipants {
                            id: id.clone(),
                            linked_group_jid: attr(child, "jid"),
                            author: acting_lid.clone(),
                            action: action.into(),
                            participants: participants.into_iter().map(|(_, v)| v).collect(),
                        },
                    );
                }
                return Ok(());
            }
            let mut kind = match child.tag.as_str() {
                "modify" => StubType::GroupParticipantChangeNumber,
                "promote" => StubType::GroupParticipantPromote,
                "demote" => StubType::GroupParticipantDemote,
                "remove" => StubType::GroupParticipantRemove,
                "add" => StubType::GroupParticipantAdd,
                _ => StubType::GroupParticipantLeave,
            };
            // A sender removing themselves has left the group.
            if child.tag == "remove"
                && let [(_, only)] = participants.as_slice()
            {
                let field = |name: &str| only.get(name).and_then(serde_json::Value::as_str);
                if is_actor(field("id")) || is_actor(field("phoneNumber")) || is_actor(field("lid"))
                {
                    kind = StubType::GroupParticipantLeave;
                }
            }
            stub = Stub::of(
                kind,
                participants
                    .into_iter()
                    .map(|(_, v)| v.to_string())
                    .collect(),
            );
        }
        "subject" => {
            if let (Some(owner), Some(username)) =
                (truthy(child, "s_o"), truthy(child, "s_o_username"))
            {
                usernames(
                    steps,
                    vec![crate::username::Update::new(Some(&owner), Some(&username))],
                );
            }
            let owner = truthy(child, "s_o");
            let time = truthy(child, "s_t");
            if owner.is_some() || time.is_some() {
                // WhatsApp can leave the owner out; an empty field would erase
                // the one the app has, so only a present owner is published.
                fields(
                    steps,
                    GroupUpdate {
                        subject_owner_pn: owner.as_ref().and_then(|_| attr(child, "s_o_pn")),
                        subject_owner_username: owner
                            .as_ref()
                            .and_then(|_| attr(child, "s_o_username")),
                        subject_owner: owner,
                        subject_time: time.map(|t| number(&t)),
                        ..Default::default()
                    },
                );
            }
            stub = Stub::of(
                StubType::GroupChangeSubject,
                vec![string(attr(child, "subject"))],
            );
        }
        "description" => {
            let description = if child.child("delete").is_some() {
                None
            } else {
                child.child("body").and_then(content_string)
            };
            if let Some(desc_id) = truthy(child, "id") {
                fields(
                    steps,
                    GroupUpdate {
                        desc_id: Some(desc_id),
                        desc_time: Some(timestamp),
                        desc_owner: acting_lid.clone(),
                        desc_owner_pn: acting_pn.clone(),
                        desc_owner_username: acting_username.clone(),
                        ..Default::default()
                    },
                );
            }
            stub.stub_type = Some(StubType::GroupChangeDescription);
            stub.stub_parameters = description.filter(|s| !s.is_empty()).map(|d| vec![d]);
        }
        "announcement" | "not_announcement" => {
            stub = Stub::of(
                StubType::GroupChangeAnnounce,
                vec![
                    if child.tag == "announcement" {
                        "on"
                    } else {
                        "off"
                    }
                    .into(),
                ],
            )
        }
        "locked" | "unlocked" => {
            fields(
                steps,
                GroupUpdate {
                    restrict_threshold: attr(child, "threshold"),
                    ..Default::default()
                },
            );
            stub = Stub::of(
                StubType::GroupChangeRestrict,
                vec![if child.tag == "locked" { "on" } else { "off" }.into()],
            );
        }
        // No stub type exists for these settings, so they only update the metadata.
        "allow_admin_reports" | "not_allow_admin_reports" => update(
            steps,
            Change::AllowAdminReports(child.tag == "allow_admin_reports"),
        ),
        "suspended" | "unsuspended" => update(steps, Change::Suspended(child.tag == "suspended")),
        "invite" => {
            stub = Stub::of(
                StubType::GroupChangeInviteLink,
                vec![string(attr(child, "code"))],
            )
        }
        "member_add_mode" => {
            // An empty Buffer is truthy in the source; an empty string is not.
            let mode = match &child.content {
                Some(NodeContent::Text(text)) if text.is_empty() => None,
                Some(NodeContent::Children(children)) => {
                    Some(vec!["[object Object]"; children.len()].join(","))
                }
                _ => content_string(child),
            };
            if let Some(mode) = mode {
                stub = Stub::of(StubType::GroupMemberAddMode, vec![mode]);
            }
        }
        "membership_approval_mode" => {
            if let Some(mode) = child.child("group_join") {
                if let Some(trigger) = truthy(child, "triggered") {
                    fields(
                        steps,
                        GroupUpdate {
                            join_approval_trigger: Some(trigger),
                            ..Default::default()
                        },
                    );
                }
                stub = Stub::of(
                    StubType::GroupMembershipJoinApprovalMode,
                    vec![string(attr(mode, "state"))],
                );
            }
        }
        "membership_approval_request" => event(
            steps,
            GroupEvent::MembershipRequest {
                id: id.clone(),
                method: attr(child, "request_method"),
                parent_group_jid: attr(child, "parent_group_jid"),
                timestamp,
            },
        ),
        "created_membership_requests" | "revoked_membership_requests" => {
            let created = child.tag == "created_membership_requests";
            let requested: Vec<BinaryNode> = if created {
                child.children("requested_user").cloned().collect()
            } else {
                vec![]
            };
            // Older notifications used participant. Only childless creations
            // mean the actor applied.
            let mut entries = if requested.is_empty() {
                child.children("participant").cloned().collect()
            } else {
                requested
            };
            if created
                && child.all_children().is_empty()
                && let Some(lid) = acting_lid.clone().filter(|s| !s.is_empty())
            {
                let mut actor = BinaryNode::new("requested_user").attr("jid", lid);
                if let Some(pn) = acting_pn.clone().filter(|s| !s.is_empty()) {
                    actor = actor.attr("phone_number", pn);
                }
                entries.push(actor);
            }
            usernames(steps, participant_usernames(&entries));
            for entry in &entries {
                let Some(lid) = truthy(entry, "jid") else {
                    continue;
                };
                let actor = is_actor(Some(&lid))
                    || is_actor(entry.attrs.get("phone_number").map(String::as_str))
                    || is_actor(entry.attrs.get("lid").map(String::as_str));
                let mut applicant = serde_json::Map::new();
                applicant.insert("lid".into(), lid.into());
                for (name, value) in [
                    ("pn", attr(entry, "phone_number")),
                    ("username", attr(entry, "username")),
                    ("parentGroupJid", attr(child, "parent_group_jid")),
                ] {
                    if let Some(value) = value {
                        applicant.insert(name.into(), value.into());
                    }
                }
                if let Some(suppress) = child.attrs.get("suppress_sys_msg") {
                    applicant.insert("suppressSystemMessage".into(), (suppress == "true").into());
                }
                let mut parameters = vec![
                    serde_json::Value::Object(applicant).to_string(),
                    if created {
                        "created"
                    } else if actor {
                        "revoked"
                    } else {
                        "rejected"
                    }
                    .into(),
                ];
                if created && let Some(method) = truthy(child, "request_method") {
                    parameters.push(method);
                }
                append(
                    steps,
                    Stub::of(
                        StubType::GroupMembershipJoinApprovalRequestNonAdminAdd,
                        parameters,
                    ),
                );
            }
        }
        _ => (),
    }
    if stub.stub_type.is_some() || stub.message.is_some() {
        append(steps, stub);
    }
    Ok(())
}
/// Upstream v7.4.0's `processGroupNotification`: the pairs of every action
/// first, then each action in order; one that fails is logged and its
/// siblings still run.
fn group_notification(node: &BinaryNode, me_id: &str, me_lid: Option<&str>) -> Vec<Step> {
    use crate::socket::lid_pair as pair;
    let mut pairs = vec![];
    fn get<'a>(n: &'a BinaryNode, name: &str) -> Option<&'a str> {
        n.attrs.get(name).map(String::as_str)
    }
    pair(
        &mut pairs,
        get(node, "participant"),
        get(node, "participant_pn"),
    );
    pair(
        &mut pairs,
        get(node, "participant"),
        get(node, "participant_lid"),
    );
    for child in node.all_children() {
        for p in child.all_children() {
            if p.tag != "participant" && p.tag != "requested_user" {
                continue;
            }
            pair(&mut pairs, get(p, "jid"), get(p, "phone_number"));
            pair(&mut pairs, get(p, "jid"), get(p, "lid"));
        }
    }
    let mut steps = vec![];
    if !pairs.is_empty() {
        steps.push(Step::Pairs(pairs));
    }
    let mut index = 0;
    let mut append = |steps: &mut Vec<Step>, stub: Stub| {
        steps.push(Step::Message(group_stub(node, stub, index, me_id, me_lid)));
        index += 1;
    };
    for child in node.all_children() {
        if let Err(error) = group_action(node, child, &mut steps, &mut append) {
            steps.push(Step::Failed {
                tag: child.tag.clone(),
                error: error.to_string(),
            });
        }
    }
    steps
}
/// Parse one notification as upstream's processNotification and handleNotification
/// do for these types. Other notification types yield an empty result.
pub fn process(
    node: &BinaryNode,
    me_id: &str,
    me_lid: Option<&str>,
) -> Result<Notification, Error> {
    if node.attrs.get("type").is_some_and(|t| t == "w:gp2") {
        return Ok(Notification {
            steps: group_notification(node, me_id, me_lid),
            ..Default::default()
        });
    }
    let mut effects = vec![];
    let usernames = vec![];
    let lid_mappings = vec![];
    let mut msg = Partial::default();
    let child = node.all_children().first();
    let from = node
        .attrs
        .get("from")
        .map(|s| jid::normalized_user(s))
        .unwrap_or_default();
    match node.attrs.get("type").map(String::as_str) {
        Some("picture") => {
            let set = node.child("set");
            let delete = node.child("delete");
            // As WhatsApp Web (upstream 7.2.0, #3021): the chat whose picture
            // changed is the child's jid, `from` is only the sender, and a
            // <request> or <set_avatar> is not a picture change.
            if let Some(change) = set.or(delete) {
                let picture_jid = attr(change, "jid")
                    .map(|jid| crate::jid::normalized_user(&jid))
                    .filter(|jid| !jid.is_empty());
                // Upstream #3535: a child with a hash and no jid names a side
                // contact that isn't resolved here, and `from` is only the
                // sender, so no picture change is reported.
                let hash_only = picture_jid.is_none() && truthy(change, "hash").is_some();
                if let Some(id) = picture_jid
                    .or_else(|| Some(from.clone()).filter(|s| !s.is_empty()))
                    .filter(|_| !hash_only)
                {
                    effects.push(Effect::Picture {
                        id,
                        removed: set.is_none(),
                    });
                }
                if from.ends_with("@g.us") {
                    msg.stub(
                        StubType::GroupChangeIcon,
                        set.map(|n| string(attr(n, "id"))).into_iter().collect(),
                    );
                    msg.participant = attr(change, "author");
                    // Upstream master #3626 (ba520a59): the key's participant is
                    // the author of the change, a removal's included.
                    msg.key_participant = Some(attr(change, "author"));
                }
            }
        }
        Some("contacts") => effects.push(Effect::Contacts(
            crate::account_notifications::parse_contacts_notification(node),
        )),
        // Upstream v7.4.0 (#3397): a notification without a child does nothing.
        Some("account_sync") => {
            let Some(child) = child else {
                return Ok(Notification::default());
            };
            match child.tag.as_str() {
                "disappearing_mode" => effects.push(Effect::DisappearingMode {
                    mode: crate::account_notifications::parse_disappearing_mode(Some(child)),
                    refetch: child.attrs.get("action").is_some_and(|a| a == "modify"),
                }),
                "notice" | "tos" => {
                    let notices = crate::account_notifications::parse_account_notices(child);
                    if !notices.is_empty() {
                        effects.push(Effect::Notices(notices));
                    }
                }
                "blocklist" => {
                    effects.extend(child.children("item").map(|item| Effect::Blocklist {
                        jid: attr(item, "jid"),
                        add: item.attrs.get("action").is_some_and(|s| s == "block"),
                    }))
                }
                _ => (),
            }
        }
        _ => (),
    }
    let mut key_usernames = vec![];
    let message = msg.assigned.then(|| {
        let remote = attr(node, "from");
        let participant = attr(node, "participant");
        // Upstream 7.2.4: the completed key's usernames. Only a created group
        // sets its own participantAlt (the owner's PN); the username is always
        // the acting participant's.
        let key_participant = match &msg.key_participant {
            Some(p) => p.clone(),
            None => participant.clone(),
        };
        let key_participant_alt = match &msg.key_participant_alt {
            Some(alt) => alt.clone(),
            None => crate::messages::addressing_context(node).sender_alt,
        };
        let key = proto::MessageKey {
            remote_jid: remote.clone(),
            participant: key_participant,
            ..Default::default()
        };
        let metadata = crate::messages::KeyMetadata {
            participant_alt: key_participant_alt,
            participant_username: attr(node, "participant_username"),
            ..Default::default()
        };
        key_usernames = crate::username::message_key_usernames(&key, &metadata).to_vec();
        let sender = participant
            .clone()
            .filter(|s| !s.is_empty())
            .or_else(|| remote.clone());
        proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                from_me: Some(same_user(sender.as_deref(), Some(me_id))),
                id: attr(node, "id"),
                participant: match msg.key_participant {
                    Some(participant) => participant,
                    None => participant.clone(),
                },
                remote_jid: remote,
            }),
            participant: msg.participant.or(participant),
            message_timestamp: Some(long(
                node.attrs
                    .get("t")
                    .map_or(f64::NAN, |s| crate::privacy::number(s)),
            )),
            message_stub_type: msg.stub_type.map(|kind| kind as i32),
            message_stub_parameters: msg.stub_parameters,
            message: msg.message,
            ..Default::default()
        }
    });
    Ok(Notification {
        steps: vec![],
        effects,
        message,
        usernames,
        key_usernames,
        lid_mappings,
    })
}
