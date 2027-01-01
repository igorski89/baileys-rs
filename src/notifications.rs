//! Group, picture and account-sync notification parsing with generated stub messages.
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
    /// creds.update replacing the default disappearing mode. Non-numeric source
    /// attributes are NaN, as upstream's unary plus produces.
    DisappearingMode { duration: f64, timestamp: f64 },
    /// blocklist.update for one account_sync item.
    Blocklist { jid: Option<String>, add: bool },
    /// A group change published without a stub message (a suspension).
    Group(Box<crate::messages::group_effects::GroupEvent>),
}
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Notification {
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
    matches!(kind, Some("w:gp2" | "picture" | "account_sync"))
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
/// A participant as the stub parameters of group changes carry it.
fn participant_json(p: &BinaryNode, admin: bool) -> String {
    let id = attr(p, "jid");
    // Upstream master #3284: hosted LIDs and numbers count too.
    let lid_user = |v: &Option<String>| {
        v.as_deref()
            .and_then(jid::Jid::parse)
            .is_some_and(|j| j.is_lid_user() || j.is_hosted_lid_user())
    };
    let pn_user = |v: &Option<String>| {
        v.as_deref()
            .and_then(jid::Jid::parse)
            .is_some_and(|j| j.is_pn_user() || j.is_hosted_pn_user())
    };
    let phone = attr(p, "phone_number");
    let lid = attr(p, "lid");
    let mut value = serde_json::Map::new();
    if let Some(id) = &id {
        value.insert("id".into(), id.clone().into());
    }
    if lid_user(&id) && pn_user(&phone) {
        value.insert("phoneNumber".into(), phone.into());
    }
    if pn_user(&id) && lid_user(&lid) {
        value.insert("lid".into(), lid.into());
    }
    if let Some(username) = truthy(p, "participant_username").or_else(|| truthy(p, "username")) {
        value.insert("username".into(), username.into());
    }
    if admin {
        value.insert("admin".into(), truthy(p, "type").into());
    }
    serde_json::Value::Object(value).to_string()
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
// JavaScript ToUint32, used by fromObject's `>>> 0`.
fn uint32(value: f64) -> u32 {
    if !value.is_finite() {
        return 0;
    }
    value.trunc().rem_euclid(4_294_967_296.0) as u32
}
fn group(
    full: &BinaryNode,
    child: Option<&BinaryNode>,
    msg: &mut Partial,
    effects: &mut Vec<Effect>,
    usernames: &mut Vec<Vec<crate::username::Update>>,
    pairs: &mut Vec<crate::signal::mapping::Mapping>,
) -> Result<(), Error> {
    use crate::socket::lid_pair as pair;
    let Some(child) = child else { return Ok(()) };
    let acting_lid = attr(full, "participant");
    let acting_pn = attr(full, "participant_pn");
    let affected = child.child("participant");
    // Upstream master #3284: the pairs of the acting participant, the affected
    // one and, below, of every listed participant and a created group.
    pair(pairs, acting_lid.as_deref(), acting_pn.as_deref());
    pair(
        pairs,
        acting_lid.as_deref(),
        full.attrs.get("participant_lid").map(String::as_str),
    );
    if let Some(affected) = affected {
        let jid = affected.attrs.get("jid").map(String::as_str);
        pair(
            pairs,
            jid,
            affected.attrs.get("phone_number").map(String::as_str),
        );
        pair(pairs, jid, affected.attrs.get("lid").map(String::as_str));
    }
    let listed = |pairs: &mut Vec<crate::signal::mapping::Mapping>| {
        for p in child.children("participant") {
            let jid = p.attrs.get("jid").map(String::as_str);
            pair(pairs, jid, p.attrs.get("phone_number").map(String::as_str));
            pair(pairs, jid, p.attrs.get("lid").map(String::as_str));
        }
    };
    let affected_lid = affected
        .and_then(|p| truthy(p, "jid"))
        .or_else(|| acting_lid.clone());
    let affected_pn = affected
        .and_then(|p| truthy(p, "phone_number"))
        .or_else(|| acting_pn.clone());
    let request = || {
        let mut value = serde_json::Map::new();
        if let Some(lid) = &affected_lid {
            value.insert("lid".into(), lid.clone().into());
        }
        if let Some(pn) = &affected_pn {
            value.insert("pn".into(), pn.clone().into());
        }
        serde_json::Value::Object(value).to_string()
    };
    match child.tag.as_str() {
        "create" => {
            let metadata = groups::extract_metadata(child)?;
            pairs.extend(crate::socket::lid_learning_group_pairs(&metadata));
            msg.stub(
                StubType::GroupCreate,
                vec![string(metadata.subject.clone())],
            );
            msg.key_participant = Some(metadata.owner.clone());
            msg.key_participant_alt = Some(metadata.owner_pn.clone());
            usernames.push(crate::username::group_metadata_usernames(&metadata));
            effects.push(Effect::GroupCreated(Box::new(GroupUpsert {
                metadata,
                author: acting_lid,
                author_pn: acting_pn,
                author_username: attr(full, "participant_username"),
            })));
        }
        "ephemeral" | "not_ephemeral" => {
            msg.assigned = true;
            msg.message = Some(proto::Message {
                protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                    r#type: Some(proto::message::protocol_message::Type::EphemeralSetting as i32),
                    ephemeral_expiration: Some(uint32(
                        truthy(child, "expiration").map_or(0.0, |s| crate::privacy::number(&s)),
                    )),
                    ..Default::default()
                })),
                ..Default::default()
            });
        }
        // Upstream 7.2.3 (#3123): JSON like the other participant changes, without admin.
        "modify" => {
            listed(pairs);
            msg.stub(
                StubType::GroupParticipantChangeNumber,
                child
                    .children("participant")
                    .map(|p| participant_json(p, false))
                    .collect(),
            )
        }
        "promote" | "demote" | "remove" | "add" | "leave" => {
            let mut kind = match child.tag.as_str() {
                "promote" => StubType::GroupParticipantPromote,
                "demote" => StubType::GroupParticipantDemote,
                "remove" => StubType::GroupParticipantRemove,
                "add" => StubType::GroupParticipantAdd,
                _ => StubType::GroupParticipantLeave,
            };
            listed(pairs);
            let participants: Vec<_> = child.children("participant").collect();
            // Keyed by the LID when the stanza gives one, like message keys.
            usernames.push(
                participants
                    .iter()
                    .map(|p| {
                        let id = attr(p, "jid");
                        let lid = attr(p, "lid").filter(|lid| {
                            lid.ends_with("@lid")
                                && id
                                    .as_ref()
                                    .is_some_and(|id| id.ends_with("@s.whatsapp.net"))
                        });
                        crate::username::Update::new(
                            lid.or(id).as_deref(),
                            truthy(p, "participant_username")
                                .or_else(|| truthy(p, "username"))
                                .as_deref(),
                        )
                    })
                    .collect(),
            );
            // A sender removing themselves has left the group.
            if child.tag == "remove"
                && let [only] = participants.as_slice()
            {
                let id = attr(only, "jid");
                if same_user(id.as_deref(), acting_lid.as_deref())
                    || same_user(id.as_deref(), acting_pn.as_deref())
                {
                    kind = StubType::GroupParticipantLeave;
                }
            }
            let parameters = participants
                .into_iter()
                .map(|p| participant_json(p, true))
                .collect();
            msg.stub(kind, parameters);
        }
        "subject" => msg.stub(
            StubType::GroupChangeSubject,
            vec![string(attr(child, "subject"))],
        ),
        "description" => msg.stub(
            StubType::GroupChangeDescription,
            child
                .child("body")
                .and_then(content_string)
                .filter(|s| !s.is_empty())
                .into_iter()
                .collect(),
        ),
        "announcement" | "not_announcement" => msg.stub(
            StubType::GroupChangeAnnounce,
            vec![
                if child.tag == "announcement" {
                    "on"
                } else {
                    "off"
                }
                .into(),
            ],
        ),
        "locked" | "unlocked" => msg.stub(
            StubType::GroupChangeRestrict,
            vec![if child.tag == "locked" { "on" } else { "off" }.into()],
        ),
        // WA Web maps both to a SUSPEND action that only updates the stored
        // metadata, with no system message (upstream 7.3.0, 9cfb8c5b).
        "suspended" | "unsuspended" => {
            use crate::messages::group_effects::{Author, Change, GroupEvent};
            effects.push(Effect::Group(Box::new(GroupEvent::Changed {
                id: attr(full, "from")
                    .map(|from| jid::normalized_user(&from))
                    .unwrap_or_default(),
                author: Author {
                    jid: acting_lid.clone(),
                    pn: acting_pn.clone(),
                    username: attr(full, "participant_username"),
                },
                change: Change::Suspended(child.tag == "suspended"),
            })));
        }
        // No stub type exists for this setting, so it only updates the
        // metadata; empty author fields are left out (upstream 7.3.0, 2b2a63ca).
        "allow_admin_reports" | "not_allow_admin_reports" => {
            use crate::messages::group_effects::{Author, Change, GroupEvent};
            let present = |value: Option<String>| value.filter(|s| !s.is_empty());
            effects.push(Effect::Group(Box::new(GroupEvent::Changed {
                id: attr(full, "from")
                    .map(|from| jid::normalized_user(&from))
                    .unwrap_or_default(),
                author: Author {
                    jid: present(acting_lid.clone()),
                    pn: present(acting_pn.clone()),
                    username: present(attr(full, "participant_username")),
                },
                change: Change::AllowAdminReports(child.tag == "allow_admin_reports"),
            })));
        }
        "invite" => msg.stub(
            StubType::GroupChangeInviteLink,
            vec![string(attr(child, "code"))],
        ),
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
                msg.stub(StubType::GroupMemberAddMode, vec![mode]);
            }
        }
        "membership_approval_mode" => {
            if let Some(mode) = child.child("group_join") {
                msg.stub(
                    StubType::GroupMembershipJoinApprovalMode,
                    vec![string(attr(mode, "state"))],
                );
            }
        }
        "created_membership_requests" => msg.stub(
            StubType::GroupMembershipJoinApprovalRequestNonAdminAdd,
            vec![
                request(),
                "created".into(),
                string(attr(child, "request_method")),
            ],
        ),
        "revoked_membership_requests" => {
            // Upstream master #3284: also by the requester's own number, as
            // the affected PN falls back to the acting one.
            let requester_pn = affected.and_then(|p| {
                truthy(p, "phone_number").or_else(|| {
                    truthy(p, "jid").filter(|jid| {
                        jid::Jid::parse(jid)
                            .is_some_and(|j| j.is_pn_user() || j.is_hosted_pn_user())
                    })
                })
            });
            let denied = same_user(affected_lid.as_deref(), acting_lid.as_deref())
                || (requester_pn.is_some()
                    && same_user(requester_pn.as_deref(), acting_pn.as_deref()));
            msg.stub(
                StubType::GroupMembershipJoinApprovalRequestNonAdminAdd,
                vec![
                    request(),
                    if denied { "revoked" } else { "rejected" }.into(),
                ],
            );
        }
        _ => (),
    }
    Ok(())
}
/// Parse one notification as upstream's processNotification and handleNotification
/// do for these types. Other notification types yield an empty result.
pub fn process(node: &BinaryNode, me_id: &str) -> Result<Notification, Error> {
    let mut effects = vec![];
    let mut usernames = vec![];
    let mut lid_mappings = vec![];
    let mut msg = Partial::default();
    let child = node.all_children().first();
    let from = node
        .attrs
        .get("from")
        .map(|s| jid::normalized_user(s))
        .unwrap_or_default();
    match node.attrs.get("type").map(String::as_str) {
        Some("w:gp2") => group(
            node,
            child,
            &mut msg,
            &mut effects,
            &mut usernames,
            &mut lid_mappings,
        )?,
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
        Some("account_sync") => {
            let child = child.ok_or(Error::MissingChild)?;
            let number = |name: &str| {
                child
                    .attrs
                    .get(name)
                    .map_or(f64::NAN, |s| crate::privacy::number(s))
            };
            match child.tag.as_str() {
                "disappearing_mode" => effects.push(Effect::DisappearingMode {
                    duration: number("duration"),
                    timestamp: number("t"),
                }),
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
            // The author's push name, as upstream 7.2.1 (#3070): for a join
            // request it is the only name the requester comes with.
            push_name: (node.attrs.get("type").is_some_and(|s| s == "w:gp2"))
                .then(|| truthy(node, "notify"))
                .flatten(),
            ..Default::default()
        }
    });
    Ok(Notification {
        effects,
        message,
        usernames,
        key_usernames,
        lid_mappings,
    })
}
