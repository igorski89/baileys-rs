//! Connection startup queries and persisted AB-property negotiation.
use super::{Command, ConnectionState, Error, Event, Inner, Socket};
use crate::{
    binary::{BinaryNode, NodeContent},
    jid,
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use indexmap::IndexMap;
use std::sync::Arc;
pub type Properties = IndexMap<String, Option<String>>;
pub fn props_query(hash: Option<&str>) -> BinaryNode {
    let mut props = BinaryNode::new("props").attr("protocol", "1");
    if let Some(hash) = hash.filter(|hash| !hash.is_empty()) {
        props = props.attr("hash", hash);
    }
    BinaryNode::new("iq")
        .attr("to", jid::S_WHATSAPP_NET)
        .attr("xmlns", "abt")
        .attr("type", "get")
        .with_content(NodeContent::Children(vec![props]))
}
pub fn blocklist_query() -> BinaryNode {
    BinaryNode::new("iq")
        .attr("xmlns", "blocklist")
        .attr("to", jid::S_WHATSAPP_NET)
        .attr("type", "get")
}
pub fn extract_blocklist(response: &BinaryNode) -> Vec<Option<String>> {
    response
        .child("list")
        .into_iter()
        .flat_map(|n| n.children("item"))
        .map(|n| n.attrs.get("jid").cloned())
        .collect()
}
/// The entries of a fetched blocklist that `blocklist.set` carries: those
/// with a JID (upstream 7.2.4).
pub fn blocklist_set(blocklist: &[Option<String>]) -> Vec<String> {
    blocklist
        .iter()
        .flatten()
        .filter(|jid| !jid.is_empty())
        .cloned()
        .collect()
}
/// The server settings Baileys uses, by name and number (upstream master's
/// `SERVER_PROP_CODES`, `Utils/server-props.ts` at b3c2d0c5: #3646's nine,
/// #2438's 24941 and #3648's 11261, 11262 and 40287). Some servers send the
/// name instead of the number. [`ServerProps`](super::ServerProps) applies
/// the flags; 3639, 4746 and the token lifetimes are saved as upstream saves
/// them but not used here.
pub const SERVER_PROP_CODES: [(&str, &str); 13] = [
    ("wa_nct_token_send_enabled", "24941"),
    ("privacy_token_sending_on_all_1_on_1_messages", "10518"),
    ("profile_scraping_privacy_token_in_photo_iq", "9666"),
    ("lid_trusted_token_issue_to_lid", "14303"),
    ("placeholder_message_resend_maximum_days_limit", "3639"),
    ("username_contact_display", "4746"),
    ("tctoken_duration", "865"),
    ("tctoken_num_buckets", "909"),
    ("tctoken_duration_sender", "996"),
    ("tctoken_num_buckets_sender", "997"),
    ("privacy_token_sending_on_group_create", "11261"),
    ("privacy_token_sending_on_group_participant_add", "11262"),
    ("web_usync_privacy_hints", "40287"),
];
fn prop_code(key: &str) -> Option<&'static str> {
    SERVER_PROP_CODES
        .iter()
        .find(|(name, code)| *name == key || *code == key)
        .map(|(_, code)| *code)
}
/// The settings of a props answer that Baileys uses, by number (upstream
/// master #3646's `pickServerProps`): a `<prop>`'s `name`, else its
/// `config_code`, and its `value`, else its `config_value`.
pub fn pick_server_props(props: &BinaryNode) -> std::collections::BTreeMap<String, String> {
    props
        .children("prop")
        .filter_map(|prop| {
            let key = prop
                .attrs
                .get("name")
                .or_else(|| prop.attrs.get("config_code"))?;
            let code = prop_code(key)?;
            let value = prop
                .attrs
                .get("value")
                .filter(|v| !v.is_empty())
                .or_else(|| prop.attrs.get("config_value"))?;
            Some((code.to_owned(), value.clone()))
        })
        .collect()
}
/// The saved settings, unless another version got newer ones without saving
/// them (upstream master's `currentServerProps`): their hash must be
/// `last_prop_hash`. They apply at the start of a socket even when some
/// settings are missing, as after an update that added some (`makeServerProps`).
pub fn current_server_props(
    credentials: &crate::auth::Credentials,
) -> Option<&crate::auth::SavedServerProps> {
    credentials
        .server_props
        .as_ref()
        .filter(|saved| credentials.last_prop_hash.as_deref() == Some(saved.hash.as_str()))
}
/// The saved settings if none are missing (upstream master's
/// `savedServerProps`): [`current_server_props`], with every setting of
/// [`SERVER_PROP_CODES`] in them, `None` included. Only then does the props
/// query send their hash, so a store saved before a setting was added fetches
/// them all once.
pub fn saved_server_props(
    credentials: &crate::auth::Credentials,
) -> Option<&crate::auth::SavedServerProps> {
    current_server_props(credentials).filter(|saved| {
        SERVER_PROP_CODES
            .iter()
            .all(|(_, code)| saved.values.contains_key(*code))
    })
}
pub fn extract_props(response: &BinaryNode) -> Properties {
    let mut props = Properties::new();
    if let Some(node) = response.child("props") {
        for prop in node.children("prop") {
            let name = prop
                .attrs
                .get("name")
                .or_else(|| prop.attrs.get("config_code"))
                .map(String::as_str)
                .unwrap_or("undefined");
            let value = prop
                .attrs
                .get("value")
                .filter(|v| !v.is_empty())
                .or_else(|| prop.attrs.get("config_value"))
                .cloned();
            props.insert(name.into(), value);
        }
    }
    props
}
impl Socket {
    /// Also emits the full list as [`Event::BlocklistSet`] (upstream 7.2.4).
    pub async fn fetch_blocklist(&self) -> Result<Vec<Option<String>>, Error> {
        let response = self.query(blocklist_query(), None).await?;
        // Upstream 7.2.4: blocked accounts can carry their username
        // (WASmaxInBlocklistsUsernameMixin).
        self.learn_usernames(
            response
                .child("list")
                .into_iter()
                .flat_map(|n| n.children("item"))
                .map(|item| {
                    crate::username::Update::new(
                        item.attrs.get("jid").map(String::as_str),
                        item.attrs.get("username").map(String::as_str),
                    )
                }),
        );
        let blocklist = extract_blocklist(&response);
        self.inner
            .events
            .send(Event::BlocklistSet(blocklist_set(&blocklist)))?;
        Ok(blocklist)
    }
    /// Fetch the server's AB properties (upstream's `fetchProps`) and
    /// return all of them. Upstream master #3646: the query carries the hash
    /// only while the settings saved with it are usable, the answer (only
    /// what changed, with a hash) is merged onto them, and they are saved
    /// with `last_prop_hash`, emitting `CredentialsUpdated`, only when the
    /// hash differs from theirs.
    pub async fn fetch_props(&self) -> Result<Properties, Error> {
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let saved = saved_server_props(&credentials).cloned();
        let response = self
            .query(props_query(saved.as_ref().map(|s| s.hash.as_str())), None)
            .await?;
        let props = extract_props(&response);
        let Some(node) = response.child("props") else {
            return Ok(props);
        };
        let mut values = saved.as_ref().map(|s| s.values.clone()).unwrap_or_else(|| {
            SERVER_PROP_CODES
                .iter()
                .map(|(_, code)| ((*code).to_owned(), None))
                .collect()
        });
        for (code, value) in pick_server_props(node) {
            values.insert(code, Some(value));
        }
        let nct_token_send = {
            let mut state = self.inner.relay_state.lock().map_err(|_| Error::Task)?;
            state.props.apply_saved(&values);
            state.props.nct_token_send_enabled
        };
        // Upstream master #2438: `ensureNctSalt`, not waited for.
        if nct_token_send {
            self.spawn_ensure_nct_salt();
        }
        if let Some(hash) = node.attrs.get("hash").filter(|h| !h.is_empty())
            && saved.as_ref().is_none_or(|s| &s.hash != hash)
        {
            let (reply, received) = tokio::sync::oneshot::channel();
            self.inner
                .commands
                .send(Command::ServerProps {
                    props: crate::auth::SavedServerProps {
                        hash: hash.clone(),
                        values,
                    },
                    reply,
                })
                .await
                .map_err(|_| Error::Closed(428))?;
            received.await.map_err(|_| Error::Closed(428))??;
        }
        Ok(props)
    }
    /// Like Promise.all, the first failure returns while the other queries finish.
    pub async fn execute_init_queries(&self) -> Result<(), Error> {
        let mut queries = FuturesUnordered::new();
        for kind in 0..3 {
            let socket = self.clone();
            queries.push(tokio::spawn(async move {
                match kind {
                    0 => {
                        socket.fetch_props().await?;
                    }
                    1 => {
                        socket.fetch_blocklist().await?;
                    }
                    _ => {
                        socket.fetch_privacy_settings(false).await?;
                    }
                }
                Ok::<_, Error>(())
            }));
        }
        while let Some(result) = queries.next().await {
            result.map_err(|_| Error::Task)??;
        }
        Ok(())
    }
}
pub(super) fn spawn_worker(inner: &Arc<Inner>, enabled: bool) {
    if !enabled {
        return;
    }
    let weak = Arc::downgrade(inner);
    let mut state = inner.state.clone();
    let commands = super::supervisor::commands(inner);
    super::supervisor::spawn(commands.clone(), "init queries", async move {
        loop {
            let current = state.borrow().clone();
            match current {
                ConnectionState::Closed { .. } => break,
                ConnectionState::Open => {
                    if let Some(inner) = weak.upgrade() {
                        super::supervisor::spawn(commands, "init queries", async move {
                            if let Err(error) = (Socket { inner }).execute_init_queries().await {
                                tracing::error!(?error, "unexpected error in 'init queries'");
                            }
                        });
                    }
                    break;
                }
                ConnectionState::Connecting => (),
            }
            if state.changed().await.is_err() {
                break;
            }
        }
    });
}
