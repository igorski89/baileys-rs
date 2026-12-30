//! Message receipt grouping and acknowledgement stanza construction.
use crate::{
    binary::{BinaryNode, NodeContent},
    proto,
};
use indexmap::IndexMap;
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("missing ids in receipt")]
    MissingIds,
    #[error("missing receipt sender")]
    MissingFrom,
}
impl Error {
    pub fn status_code(&self) -> u16 {
        500
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Type {
    Read,
    ReadSelf,
    HistorySync,
    PeerMessage,
    Sender,
    Inactive,
    Played,
}
impl Type {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::ReadSelf => "read-self",
            Self::HistorySync => "hist_sync",
            Self::PeerMessage => "peer_msg",
            Self::Sender => "sender",
            Self::Inactive => "inactive",
            Self::Played => "played",
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Group {
    pub jid: Option<String>,
    pub participant: Option<String>,
    pub message_ids: Vec<Option<String>>,
}
/// Preserve first-seen order, duplicates and the upstream colon-delimited grouping key.
/// Missing fields are retained so the binary encoder can omit undefined attributes.
pub fn aggregate(keys: &[proto::MessageKey]) -> Vec<Group> {
    let mut groups = IndexMap::<String, Group>::new();
    for key in keys.iter().filter(|key| key.from_me != Some(true)) {
        let composite = format!(
            "{}:{}",
            key.remote_jid.as_deref().unwrap_or("undefined"),
            key.participant.as_deref().unwrap_or("")
        );
        let group = groups.entry(composite).or_insert_with(|| Group {
            jid: key.remote_jid.clone(),
            participant: key.participant.clone(),
            message_ids: vec![],
        });
        group.message_ids.push(key.id.clone());
    }
    groups.into_values().collect()
}
pub fn receipt(group: &Group, kind: Option<Type>, timestamp: u64) -> Result<BinaryNode, Error> {
    let first = group.message_ids.first().ok_or(Error::MissingIds)?;
    let mut node = BinaryNode::new("receipt");
    if let Some(id) = first {
        node.attrs.insert("id".into(), id.clone());
    }
    if matches!(kind, Some(Type::Read | Type::ReadSelf)) {
        node.attrs.insert("t".into(), timestamp.to_string());
    }
    if kind == Some(Type::Sender)
        && group
            .jid
            .as_deref()
            .is_some_and(crate::messages::incoming::is_one_to_one)
    {
        if let Some(jid) = &group.jid {
            node.attrs
                .insert("recipient".into(), crate::jid::normalized_user(jid));
        }
        if let Some(participant) = &group.participant {
            node.attrs.insert("to".into(), participant.clone());
        }
    } else {
        if let Some(jid) = &group.jid {
            node.attrs.insert("to".into(), jid.clone());
        }
        if let Some(participant) = group.participant.as_ref().filter(|s| !s.is_empty()) {
            node.attrs.insert("participant".into(), participant.clone());
        }
    }
    if let Some(kind) = kind {
        node.attrs.insert("type".into(), kind.as_str().into());
    }
    if group.message_ids.len() > 1 {
        node.content = Some(NodeContent::Children(vec![
            BinaryNode::new("list").with_content(NodeContent::Children(
                group.message_ids[1..]
                    .iter()
                    .map(|id| {
                        let mut item = BinaryNode::new("item");
                        if let Some(id) = id {
                            item.attrs.insert("id".into(), id.clone());
                        }
                        item
                    })
                    .collect(),
            )),
        ]));
    }
    Ok(node)
}
pub fn acknowledgement(node: &BinaryNode, error_code: Option<u32>, me: Option<&str>) -> BinaryNode {
    let mut ack = BinaryNode::new("ack");
    for (output, input) in [("id", "id"), ("to", "from")] {
        if let Some(value) = node.attrs.get(input) {
            ack.attrs.insert(output.into(), value.clone());
        }
    }
    ack.attrs.insert("class".into(), node.tag.clone());
    if let Some(code) = error_code.filter(|code| *code != 0) {
        ack.attrs.insert("error".into(), code.to_string());
    }
    for field in ["participant", "recipient", "type"] {
        if let Some(value) = node.attrs.get(field).filter(|s| !s.is_empty()) {
            ack.attrs.insert(field.into(), value.clone());
        }
    }
    if node.tag == "message"
        && let Some(me) = me.filter(|s| !s.is_empty())
    {
        ack.attrs.insert("from".into(), me.into());
    }
    ack
}
pub fn reject_call(me: &str, id: &str, from: &str) -> BinaryNode {
    BinaryNode::new("call")
        .attr("from", me)
        .attr("to", from)
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("reject")
                .attr("call-id", id)
                .attr("call-creator", from)
                .attr("count", "0"),
        ]))
}

#[derive(Debug, Clone, PartialEq)]
pub struct MessageUpdate {
    pub key: proto::MessageKey,
    pub status: proto::web_message_info::Status,
}
/// JavaScript's `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
#[derive(Debug, Clone, PartialEq)]
pub struct UserUpdate {
    pub key: proto::MessageKey,
    pub user_jid: String,
    pub receipt_timestamp: Option<f64>,
    pub read_timestamp: Option<f64>,
    pub played_timestamp: Option<f64>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct Incoming {
    pub key: proto::MessageKey,
    pub ids: Vec<Option<String>>,
    pub messages: Vec<MessageUpdate>,
    pub users: Vec<UserUpdate>,
    pub retry: bool,
    /// Usernames an aggregated receipt's `<user>`s carry (upstream master
    /// ad4b9dd9), learned with its updates.
    pub usernames: Vec<crate::username::Update>,
}
pub fn status(kind: Option<&str>) -> Option<proto::web_message_info::Status> {
    use proto::web_message_info::Status;
    match kind {
        None | Some("delivery") => Some(Status::DeliveryAck),
        Some("sender") => Some(Status::ServerAck),
        Some("played" | "played-self") => Some(Status::Played),
        Some("read" | "read-self") => Some(Status::Read),
        _ => None,
    }
}
/// Incoming events preserve JavaScript number coercion, including non-finite group times.
/// Group and status receipts keep 7.3.1's fields; see [`incoming_with`].
pub fn incoming(node: &BinaryNode, me: &str, me_lid: Option<&str>) -> Result<Incoming, Error> {
    incoming_with(node, me, me_lid, false)
}
/// [`incoming`], with `fields_by_status` (`socket::Config::receipt_fields_by_status`):
/// a group or status receipt names its time by status as upstream master
/// ad4b9dd9 does (a played receipt is `playedTimestamp`, not 7.3.1's
/// `readTimestamp`), and a sender receipt or one without a whole positive
/// time gives no receipt update.
pub fn incoming_with(
    node: &BinaryNode,
    me: &str,
    me_lid: Option<&str>,
    fields_by_status: bool,
) -> Result<Incoming, Error> {
    let from = node.attrs.get("from").ok_or(Error::MissingFrom)?;
    let participant = node.attrs.get("participant").cloned();
    let recipient = node.attrs.get("recipient").cloned();
    let kind = node.attrs.get("type").map(String::as_str);
    let identity = if from.contains("lid") {
        me_lid.unwrap_or("")
    } else {
        me
    };
    let mine = crate::jid::are_same_user(
        participant
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(from),
        identity,
    );
    let remote = if !mine || from.ends_with("@g.us") {
        Some(from.clone())
    } else {
        recipient.clone()
    };
    let from_me = recipient.as_ref().is_none_or(|s| s.is_empty())
        || (matches!(kind, Some("retry" | "sender")) && mine);
    let key = proto::MessageKey {
        remote_jid: remote.clone(),
        id: Some(String::new()),
        from_me: Some(from_me),
        participant,
    };
    let mut ids = vec![node.attrs.get("id").cloned()];
    // Upstream master ad4b9dd9: the extra ids are the items of `<list>`, not
    // of whichever child comes first.
    if !node.all_children().is_empty()
        && let Some(list) = node.child("list")
    {
        ids.extend(
            list.children("item")
                .filter_map(|n| n.attrs.get("id").filter(|id| !id.is_empty()))
                .map(|id| Some(id.clone())),
        );
    }
    let mut result = Incoming {
        key,
        ids,
        messages: vec![],
        users: vec![],
        retry: kind == Some("retry"),
        usernames: vec![],
    };
    // Upstream master ad4b9dd9: an aggregated group or status receipt names
    // the message and each user in `<participants>`; the envelope id only
    // acknowledges the batch.
    if let Some(participants) = node.child("participants") {
        if remote
            .as_deref()
            .is_some_and(|jid| jid.ends_with("@g.us") || jid == crate::jid::STORIES_JID)
        {
            aggregated_receipts(
                remote.as_deref().unwrap_or_default(),
                participants,
                kind,
                &mut result,
            );
        }
        return Ok(result);
    }
    if let Some(status) = status(kind)
        && (status as i32 >= proto::web_message_info::Status::ServerAck as i32 || !mine)
    {
        let group = remote
            .as_deref()
            .is_some_and(|jid| jid.ends_with("@g.us") || jid == crate::jid::STORIES_JID);
        if group && !fields_by_status {
            // 7.3.1: a delivery receipt is `receiptTimestamp`, every other
            // one `readTimestamp`, with JavaScript's number of the time.
            if let Some(participant) = result.key.participant.as_deref().filter(|s| !s.is_empty()) {
                let user = crate::jid::Jid::parse(participant)
                    .map(|j| j.normalized())
                    .unwrap_or_default();
                let timestamp = node
                    .attrs
                    .get("t")
                    .map(|t| crate::privacy::number(t))
                    .unwrap_or(f64::NAN);
                let delivery = status == proto::web_message_info::Status::DeliveryAck;
                for id in &result.ids {
                    let mut key = result.key.clone();
                    key.id = id.clone();
                    result.users.push(UserUpdate {
                        key,
                        user_jid: user.clone(),
                        receipt_timestamp: delivery.then_some(timestamp),
                        read_timestamp: (!delivery).then_some(timestamp),
                        played_timestamp: None,
                    });
                }
            }
        } else if group {
            // Upstream master ad4b9dd9: as for a chat, the field follows the
            // status (a played receipt is `playedTimestamp`), and a receipt
            // without a whole positive time, or a sender receipt, has none.
            if let Some(participant) = result.key.participant.as_deref().filter(|s| !s.is_empty())
                && let Some(time) = safe_time(node.attrs.get("t"))
            {
                let user = crate::jid::Jid::parse(participant)
                    .map(|j| j.normalized())
                    .unwrap_or_default();
                for id in &result.ids {
                    let mut key = result.key.clone();
                    key.id = id.clone();
                    if let Some(update) = user_update(key, user.clone(), status, time) {
                        result.users.push(update);
                    }
                }
            }
        } else {
            // The receipt's time is not the message's send time, so it goes in a
            // receipt update (upstream 7.2.0, #3023).
            use proto::web_message_info::Status;
            let time = node
                .attrs
                .get("t")
                .map(|t| crate::privacy::number(t))
                .filter(|t| *t > 0.0 && t.fract() == 0.0 && *t <= MAX_SAFE_INTEGER);
            let user_jid = crate::jid::normalized_user(from);
            for id in &result.ids {
                let mut key = result.key.clone();
                key.id = id.clone();
                if let Some(time) = time
                    && matches!(status, Status::DeliveryAck | Status::Read | Status::Played)
                {
                    result.users.push(UserUpdate {
                        key: key.clone(),
                        user_jid: user_jid.clone(),
                        receipt_timestamp: (status == Status::DeliveryAck).then_some(time),
                        read_timestamp: (status == Status::Read).then_some(time),
                        played_timestamp: (status == Status::Played).then_some(time),
                    });
                }
                result.messages.push(MessageUpdate { key, status });
            }
        }
    }
    Ok(result)
}

/// A whole positive time within JavaScript's safe integers.
fn safe_time(t: Option<&String>) -> Option<f64> {
    t.map(|t| crate::privacy::number(t))
        .filter(|t| *t > 0.0 && t.fract() == 0.0 && *t <= MAX_SAFE_INTEGER)
}
/// Upstream master's `receiptTimestampField`: delivery, read and played
/// receipts have a time field; others none.
fn user_update(
    key: proto::MessageKey,
    user_jid: String,
    status: proto::web_message_info::Status,
    time: f64,
) -> Option<UserUpdate> {
    use proto::web_message_info::Status;
    matches!(status, Status::DeliveryAck | Status::Read | Status::Played).then(|| UserUpdate {
        key,
        user_jid,
        receipt_timestamp: (status == Status::DeliveryAck).then_some(time),
        read_timestamp: (status == Status::Read).then_some(time),
        played_timestamp: (status == Status::Played).then_some(time),
    })
}
/// Upstream master ad4b9dd9's `aggregateReceipts`.
fn aggregated_receipts(
    remote: &str,
    participants: &BinaryNode,
    kind: Option<&str>,
    result: &mut Incoming,
) {
    let by_message = participants.attrs.contains_key("message_id");
    let Some(id) = participants
        .attrs
        .get("message_id")
        .or_else(|| participants.attrs.get("key"))
    else {
        return;
    };
    for user in participants.children("user") {
        let Some(jid) = user.attrs.get("jid") else {
            continue;
        };
        let Some(status) = status(if by_message {
            user.attrs.get("type").map(String::as_str)
        } else {
            kind
        }) else {
            continue;
        };
        let Some(time) = safe_time(user.attrs.get("t")) else {
            continue;
        };
        let Some(parsed) = crate::jid::Jid::parse(jid).filter(|j| {
            !j.user.is_empty()
                && (j.is_lid_user()
                    || j.is_hosted_lid_user()
                    || j.is_pn_user()
                    || j.is_hosted_pn_user())
        }) else {
            continue;
        };
        let key = proto::MessageKey {
            remote_jid: Some(remote.into()),
            from_me: Some(true),
            id: Some(id.clone()),
            participant: None,
        };
        let user_jid = parsed.normalized();
        let Some(update) = user_update(key, user_jid.clone(), status, time) else {
            continue;
        };
        if let Some(username) = user.attrs.get("participant_username") {
            result.usernames.push(crate::username::Update::new(
                Some(&user_jid),
                Some(username),
            ));
        }
        result.users.push(update);
    }
}
