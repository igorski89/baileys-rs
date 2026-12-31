//! WhatsApp Business chat assignments (upstream 7.2.2+, #3110, as in 7.3.1's
//! `Utils/chat-assignment.ts`): the agents (devices that can take a chat) and
//! which agent each chat is assigned to, synced in the `regular` collection
//! under the `deviceAgent` and `agentChatAssignment` indexes.
use super::{ChatMutation, Error};
use crate::{
    auth::{ChatAssignments, Contact, StoredAgent},
    proto::syncd_mutation::SyncdOperation,
};
use futures_util::future::BoxFuture;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

/// A device that can take responsibility for WhatsApp Business chats
/// (upstream's `BusinessAgent`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BusinessAgent {
    pub id: String,
    pub name: String,
    /// Zero is the primary device; -1 means the device is unknown.
    pub device_id: i64,
    pub deleted: bool,
    pub is_me: bool,
}
/// Upstream's `agent.update`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BusinessAgentUpdate {
    #[serde(flatten)]
    pub agent: BusinessAgent,
    /// A hard removal drops the agent from `get_agents`.
    pub removed: bool,
}
/// Upstream's `chat-assignment.update`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatAssignmentUpdate {
    pub jid: String,
    /// An empty string clears the assignment.
    pub agent_id: String,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssignmentUpdate {
    Agent(BusinessAgentUpdate),
    Chat(ChatAssignmentUpdate),
}
impl AssignmentUpdate {
    /// The chat JID or the agent ID.
    fn key(&self) -> &str {
        match self {
            Self::Agent(update) => &update.agent.id,
            Self::Chat(update) => &update.jid,
        }
    }
}

/// What the assignment code needs from the socket: the LID mapping store
/// (read only, never USync, as upstream's `useUSync: false`) and the
/// account's own contact.
pub trait AssignmentSource: Send + Sync {
    fn lid_for_pn<'a>(&'a self, pn: &'a str) -> BoxFuture<'a, Result<Option<String>, Error>>;
    fn pn_for_lid<'a>(&'a self, lid: &'a str) -> BoxFuture<'a, Result<Option<String>, Error>>;
    fn me(&self) -> BoxFuture<'_, Result<Option<Contact>, Error>>;
}
/// No mappings and no account; the default of a bare [`super::Synchronizer`].
pub struct NoAssignmentSource;
impl AssignmentSource for NoAssignmentSource {
    fn lid_for_pn<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, Error>> {
        Box::pin(async { Ok(None) })
    }
    fn pn_for_lid<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, Error>> {
        Box::pin(async { Ok(None) })
    }
    fn me(&self) -> BoxFuture<'_, Result<Option<Contact>, Error>> {
        Box::pin(async { Ok(None) })
    }
}

/// Upstream's `jidDecode`, which (unlike [`crate::jid::Jid::parse`]) takes any
/// device text: the user, the server and the device text.
fn decode(jid: &str) -> Option<(&str, &str, Option<&str>)> {
    let (combined, server) = jid.split_once('@')?;
    let mut parts = combined.split(':');
    let user_agent = parts.next().unwrap_or_default();
    let device = parts.next();
    let user = user_agent.split('_').next().unwrap_or_default();
    Some((user, server, device))
}
/// Upstream's `jidNormalizedUser`: the user at its server, `c.us` read as
/// `s.whatsapp.net`; empty for text without `@`.
pub fn normalized_chat(jid: &str) -> String {
    match decode(jid) {
        Some((user, server, _)) => format!(
            "{user}@{}",
            if server == "c.us" {
                "s.whatsapp.net"
            } else {
                server
            }
        ),
        None => String::new(),
    }
}
/// JavaScript's white space (`\s`, `trim`): Unicode's, but with U+FEFF and
/// without U+0085.
pub(crate) fn js_space(c: char) -> bool {
    (c.is_whitespace() && c != '\u{85}') || c == '\u{feff}'
}
/// Upstream's `chatJid`: one `@` with text and no white space on either side
/// and a user, normalized; `None` for anything else.
pub fn chat_jid(jid: &str) -> Option<String> {
    let (user, server) = jid.split_once('@')?;
    let valid = |part: &str| !part.is_empty() && !part.contains('@') && !part.contains(js_space);
    if !valid(user) || !valid(server) || decode(jid)?.0.is_empty() {
        return None;
    }
    Some(normalized_chat(jid))
}
/// Upstream's `agentIdOf`: the agent ID, refused (400) when blank.
pub fn agent_id_of(id: &str) -> Result<&str, Error> {
    if id.trim_matches(js_space).is_empty() {
        return Err(Error::Modification("Missing business agent ID"));
    }
    Ok(id)
}
fn is_pn_user(jid: &str) -> bool {
    jid.ends_with("@s.whatsapp.net")
}
fn is_lid_user(jid: &str) -> bool {
    jid.ends_with("@lid")
}
/// Upstream's `alternateChat`: the chat's other address from the LID mapping
/// store, normalized (the store returns device addresses).
pub async fn alternate_chat(
    jid: &str,
    source: &dyn AssignmentSource,
) -> Result<Option<String>, Error> {
    let alternate = if is_pn_user(jid) {
        source.lid_for_pn(jid).await?
    } else if is_lid_user(jid) {
        source.pn_for_lid(jid).await?
    } else {
        None
    };
    Ok(alternate
        .filter(|alternate| !alternate.is_empty())
        .map(|alternate| normalized_chat(&alternate))
        .filter(|alternate| !alternate.is_empty()))
}
/// A chat can be stored under both addresses if it was assigned before their
/// mapping was known. Entries are kept in the order they were written, so the
/// last one is current.
async fn current_entry(
    chats: &IndexMap<String, String>,
    jid: &str,
    source: &dyn AssignmentSource,
) -> Result<String, Error> {
    let position = |jid: &str| chats.get_index_of(jid).map_or(-1, |i| i as i64);
    Ok(match alternate_chat(jid, source).await? {
        Some(alternate) if position(&alternate) > position(jid) => alternate,
        _ => jid.to_owned(),
    })
}
/// Upstream's `assignedAgent`: the agent ID stored for the chat's current entry.
pub async fn assigned_agent(
    chats: &IndexMap<String, String>,
    jid: &str,
    source: &dyn AssignmentSource,
) -> Result<Option<String>, Error> {
    Ok(chats
        .get(&current_entry(chats, jid, source).await?)
        .cloned())
}
/// Upstream's `assignedChats`: the chats whose current entry names the agent.
pub async fn assigned_chats(
    chats: &IndexMap<String, String>,
    agent_id: &str,
    source: &dyn AssignmentSource,
) -> Result<Vec<String>, Error> {
    let mut current = vec![];
    for (jid, agent) in chats {
        if agent == agent_id && current_entry(chats, jid, source).await? == *jid {
            current.push(jid.clone());
        }
    }
    Ok(current)
}
/// Upstream's `describeAgent`: the primary device takes the account's name, and
/// the agent of this device is marked as ours.
pub fn describe_agent(agent: &StoredAgent, me: Option<&Contact>) -> BusinessAgent {
    let nonempty = |s: &Option<String>| s.clone().filter(|s| !s.is_empty());
    let name = match me {
        Some(me) if agent.device_id == 0 => nonempty(&me.name)
            .or_else(|| nonempty(&me.verified_name))
            .unwrap_or_else(|| agent.name.clone()),
        _ => agent.name.clone(),
    };
    // `jidDecode(me.id).device ?? 0`; a device that is not a number never matches.
    let own = me.and_then(|me| decode(&me.id)).map(|(_, _, device)| {
        match device.filter(|d| !d.is_empty()) {
            None => Some(0),
            Some(device) => device.parse::<i64>().ok(),
        }
    });
    BusinessAgent {
        id: agent.id.clone(),
        name,
        device_id: agent.device_id,
        deleted: agent.deleted,
        is_me: own.flatten() == Some(agent.device_id),
    }
}
/// Upstream's `parseAssignment`: the update a `deviceAgent` or
/// `agentChatAssignment` action stands for, or `None` for a malformed one. A
/// REMOVE drops an agent; an assignment's REMOVE is ignored (WhatsApp Web
/// clears with a SET).
pub fn parse_assignment(mutation: &ChatMutation, me: Option<&Contact>) -> Option<AssignmentUpdate> {
    let index = mutation.index.as_array()?;
    let id = index.get(1)?.as_str().filter(|id| !id.is_empty())?;
    if index.len() != 2 {
        return None;
    }
    let removed = mutation.operation == SyncdOperation::Remove as i32;
    let value = mutation.sync_action.value.as_ref();
    match index[0].as_str() {
        Some("deviceAgent") => {
            let action = value.and_then(|v| v.agent_action.as_ref());
            if !removed && action.is_none() {
                return None;
            }
            let agent = StoredAgent {
                id: id.to_owned(),
                name: action.and_then(|a| a.name.clone()).unwrap_or_default(),
                device_id: action.and_then(|a| a.device_id).map_or(-1, i64::from),
                deleted: action.and_then(|a| a.is_deleted).unwrap_or(false),
            };
            Some(AssignmentUpdate::Agent(BusinessAgentUpdate {
                agent: describe_agent(&agent, me),
                removed,
            }))
        }
        Some("agentChatAssignment") if !removed => {
            let assignment = value.and_then(|v| v.chat_assignment.as_ref())?;
            Some(AssignmentUpdate::Chat(ChatAssignmentUpdate {
                jid: chat_jid(id)?,
                agent_id: assignment.device_agent_id.clone().unwrap_or_default(),
            }))
        }
        _ => None,
    }
}
/// A snapshot lists only what exists, so report what is gone once the sync
/// that used it has finished (upstream's `missingAfterSnapshot`).
pub async fn missing_after_snapshot(
    previous: Option<&ChatAssignments>,
    next: Option<&ChatAssignments>,
    updates: &[AssignmentUpdate],
    source: &dyn AssignmentSource,
    me: Option<&Contact>,
) -> Vec<AssignmentUpdate> {
    let mut missing = vec![];
    let Some(next) = next else { return missing };
    let reported: std::collections::HashSet<&str> =
        updates.iter().map(AssignmentUpdate::key).collect();
    let assigned = |jid: &str| next.chats.get(jid).is_some_and(|agent| !agent.is_empty());
    for (jid, agent_id) in previous.map(|p| &p.chats).into_iter().flatten() {
        if agent_id.is_empty() || assigned(jid) || reported.contains(jid.as_str()) {
            continue;
        }
        // The directory is already saved, so a failed lookup must not hide
        // that the entry is gone.
        let alternate = alternate_chat(jid, source).await.ok().flatten();
        if alternate
            .is_none_or(|alternate| !assigned(&alternate) && !reported.contains(alternate.as_str()))
        {
            missing.push(AssignmentUpdate::Chat(ChatAssignmentUpdate {
                jid: jid.clone(),
                agent_id: String::new(),
            }));
        }
    }
    for agent in previous.map(|p| &p.agents).into_iter().flatten() {
        if !next.agents.iter().any(|a| a.id == agent.id) && !reported.contains(agent.id.as_str()) {
            missing.push(AssignmentUpdate::Agent(BusinessAgentUpdate {
                agent: describe_agent(agent, me),
                removed: true,
            }));
        }
    }
    missing
}
/// The directory after a run of actions, and the updates to report.
pub struct AppliedAssignments {
    pub agents: Vec<StoredAgent>,
    pub chats: IndexMap<String, String>,
    pub updates: Vec<AssignmentUpdate>,
}
/// Upstream's `applyAssignments`: apply the actions to a copy of the
/// directory. The first `historical` actions are already known, so they change
/// the directory but are not reported. An assignment whose agent has not
/// arrived is kept, unreported, and reported with the agent.
pub async fn apply_assignments(
    previous: Option<&ChatAssignments>,
    mutations: &[ChatMutation],
    source: &dyn AssignmentSource,
    me: Option<&Contact>,
    historical: usize,
) -> Result<AppliedAssignments, Error> {
    let mut agents: IndexMap<String, StoredAgent> = previous
        .map(|p| p.agents.iter().map(|a| (a.id.clone(), a.clone())).collect())
        .unwrap_or_default();
    let mut chats = previous.map(|p| p.chats.clone()).unwrap_or_default();
    let mut updates = vec![];
    for (position, mutation) in mutations.iter().enumerate() {
        let fresh = position >= historical;
        let Some(update) = parse_assignment(mutation, me) else {
            continue;
        };
        match update {
            AssignmentUpdate::Chat(update) => {
                let alternate = alternate_chat(&update.jid, source).await?;
                if let Some(alternate) = &alternate {
                    chats.shift_remove(alternate);
                }
                chats.shift_remove(&update.jid);
                // Remember a clear until the other address is known, as it may
                // hold an older assignment.
                if !update.agent_id.is_empty()
                    || (alternate.is_none()
                        && (is_pn_user(&update.jid) || is_lid_user(&update.jid)))
                {
                    chats.insert(update.jid.clone(), update.agent_id.clone());
                }
                // Keep unresolved assignments in the same record. A later SET
                // can replace or cancel them before the agent reaches this
                // device.
                if fresh && (update.agent_id.is_empty() || agents.contains_key(&update.agent_id)) {
                    updates.push(AssignmentUpdate::Chat(update));
                }
            }
            AssignmentUpdate::Agent(update) => {
                let BusinessAgent {
                    id,
                    name,
                    device_id,
                    deleted,
                    ..
                } = update.agent.clone();
                if update.removed {
                    let old = agents.shift_remove(&id);
                    if fresh {
                        updates.push(AssignmentUpdate::Agent(match old {
                            Some(old) => BusinessAgentUpdate {
                                agent: describe_agent(&old, me),
                                removed: true,
                            },
                            None => update,
                        }));
                    }
                    continue;
                }
                let stored = StoredAgent {
                    id: id.clone(),
                    name,
                    device_id,
                    deleted,
                };
                let old = agents.insert(id.clone(), stored);
                if !fresh {
                    continue;
                }
                updates.push(AssignmentUpdate::Agent(update));
                if old.is_none() {
                    for jid in assigned_chats(&chats, &id, source).await? {
                        updates.push(AssignmentUpdate::Chat(ChatAssignmentUpdate {
                            jid,
                            agent_id: id.clone(),
                        }));
                    }
                }
            }
        }
    }
    Ok(AppliedAssignments {
        agents: agents.into_values().collect(),
        chats,
        updates,
    })
}
