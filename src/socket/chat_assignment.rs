//! WhatsApp Business chat assignment (upstream 7.2.2+, #3110, as in 7.3.1's
//! `Socket/chats.ts`): list the agents, look up and change who a chat is
//! assigned to. The directory is kept with the `regular` app-state collection.
use super::{Error, Socket};
use crate::{
    app_state::{self, AssignmentSource, BusinessAgent},
    auth::{ChatAssignments, Contact, SqliteAuthStore},
    signal::mapping,
};
use futures_util::future::BoxFuture;

/// The socket's LID mapping store and credentials.
pub(super) struct StoreSource {
    pub store: SqliteAuthStore,
    pub mapping: mapping::Store,
}
impl StoreSource {
    fn lookup<'a>(
        &'a self,
        jid: &'a str,
        forward: bool,
    ) -> BoxFuture<'a, Result<Option<String>, app_state::Error>> {
        let mapping = self.mapping.clone();
        let jid = jid.to_owned();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                if forward {
                    mapping.get_lid_for_pn(&jid)
                } else {
                    mapping.get_pn_for_lid(&jid)
                }
            })
            .await
            .map_err(|_| app_state::Error::Task)?
            .map_err(|error| app_state::Error::Lookup(error.to_string()))
        })
    }
}
impl AssignmentSource for StoreSource {
    fn lid_for_pn<'a>(
        &'a self,
        pn: &'a str,
    ) -> BoxFuture<'a, Result<Option<String>, app_state::Error>> {
        self.lookup(pn, true)
    }
    fn pn_for_lid<'a>(
        &'a self,
        lid: &'a str,
    ) -> BoxFuture<'a, Result<Option<String>, app_state::Error>> {
        self.lookup(lid, false)
    }
    fn me(&self) -> BoxFuture<'_, Result<Option<Contact>, app_state::Error>> {
        let store = self.store.clone();
        Box::pin(async move {
            Ok(
                tokio::task::spawn_blocking(move || store.load_credentials())
                    .await
                    .map_err(|_| app_state::Error::Task)??
                    .me
                    .clone(),
            )
        })
    }
}

impl Socket {
    /// Upstream's `readAssignments`: the saved directory, or, for a store that
    /// synced `regular` before assignments were kept, one rebuilt from a
    /// snapshot under the collection's lock. 409 when it can't be built.
    async fn read_assignments(&self) -> Result<ChatAssignments, Error> {
        // Rust-only: on its own task, so a caller that stops waiting can't
        // lose the actions of a rebuild that was saved.
        let socket = self.clone();
        let connection = self.app_state_connection();
        tokio::spawn(async move {
            let sync = socket.app_state_synchronizer().await?;
            let (directory, rebuilt) = sync
                .read_assignments(&socket.inner.app_state_options, &|| {
                    socket.app_state_connection_active(connection)
                })
                .await?;
            if let Some(rebuilt) = rebuilt {
                socket
                    .apply_app_state_mutations(&rebuilt.mutations, false)
                    .await?;
                socket.publish_assignment_updates(rebuilt.assignment_updates);
            }
            directory.ok_or(app_state::Error::AssignmentsNotSynchronized.into())
        })
        .await
        .map_err(|_| Error::Task)?
    }
    async fn own_contact(&self) -> Result<Option<Contact>, Error> {
        Ok(super::load_credentials(self.inner.store.clone())
            .await?
            .me
            .clone())
    }
    fn require_chat(jid: &str) -> Result<String, Error> {
        app_state::chat_jid(jid)
            .ok_or_else(|| app_state::Error::Modification("Invalid chat JID").into())
    }
    /// List the synced WhatsApp Business agents, soft-deleted devices
    /// included (upstream's `getAgents`).
    pub async fn get_agents(&self) -> Result<Vec<BusinessAgent>, Error> {
        let directory = self.read_assignments().await?;
        let me = self.own_contact().await?;
        Ok(directory
            .agents
            .iter()
            .map(|agent| app_state::describe_agent(agent, me.as_ref()))
            .collect())
    }
    /// The agent a chat is assigned to; `None` when it is unassigned or its
    /// agent has not arrived (upstream's `getChatAssignment`). 400 for a JID
    /// that is not a chat.
    pub async fn get_chat_assignment(&self, jid: &str) -> Result<Option<BusinessAgent>, Error> {
        let chat = Self::require_chat(jid)?;
        let directory = self.read_assignments().await?;
        let sync = self.app_state_synchronizer().await?;
        let id =
            app_state::assigned_agent(&directory.chats, &chat, sync.assignment_source()).await?;
        let me = self.own_contact().await?;
        Ok(directory
            .agents
            .iter()
            .find(|agent| Some(&agent.id) == id.as_ref())
            .map(|agent| app_state::describe_agent(agent, me.as_ref())))
    }
    /// The chats currently assigned to an agent, by its ID
    /// (upstream's `getAssignedChats`). 400 for a blank ID.
    pub async fn get_assigned_chats(&self, agent_id: &str) -> Result<Vec<String>, Error> {
        let id = app_state::agent_id_of(agent_id)?;
        let directory = self.read_assignments().await?;
        if !directory.agents.iter().any(|agent| agent.id == id) {
            return Ok(vec![]);
        }
        let sync = self.app_state_synchronizer().await?;
        Ok(app_state::assigned_chats(&directory.chats, id, sync.assignment_source()).await?)
    }
    /// Upstream's `setChatAssignment`: a chat known by its phone number is
    /// assigned under its LID when the mapping store has one.
    async fn set_chat_assignment(&self, jid: &str, agent_id: &str) -> Result<(), Error> {
        let chat = Self::require_chat(jid)?;
        let lid = if chat.ends_with("@s.whatsapp.net") {
            let sync = self.app_state_synchronizer().await?;
            sync.assignment_source().lid_for_pn(&chat).await?
        } else {
            None
        };
        self.chat_modify(
            app_state::ChatModification::ChatAssignment {
                agent_id: agent_id.to_owned(),
            },
            lid.as_deref()
                .filter(|lid| !lid.is_empty())
                .unwrap_or(&chat),
        )
        .await
    }
    /// Assign or transfer a WhatsApp Business chat (upstream's `assignChat`).
    /// 400 for a blank agent ID or a JID that is not a chat.
    pub async fn assign_chat(&self, jid: &str, agent_id: &str) -> Result<(), Error> {
        let id = app_state::agent_id_of(agent_id)?;
        self.set_chat_assignment(jid, id).await
    }
    /// Clear a WhatsApp Business assignment with an explicit empty agent ID
    /// (upstream's `unassignChat`).
    pub async fn unassign_chat(&self, jid: &str) -> Result<(), Error> {
        self.set_chat_assignment(jid, "").await
    }
}
