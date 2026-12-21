//! Usernames (upstream 7.2.4, `Socket/chats.ts`, #3183, #3185).

use super::{Command, Error, Event, Socket};
use crate::username::{self, Availability, Info, Resolved, State, Update, query_id};
use serde_json::{Value, json};

impl Socket {
    /// Emit `contacts.update` for usernames learned from WhatsApp, once per
    /// change (upstream's `learnUsernames`).
    pub fn learn_usernames(&self, updates: impl IntoIterator<Item = Update>) {
        let ignore = &self.inner.should_ignore_jid;
        let contacts = self
            .inner
            .known_usernames
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .learn(updates, |jid| ignore.test(jid));
        if !contacts.is_empty()
            && let Err(error) = self.inner.events.send(Event::ContactsUpdated(contacts))
        {
            tracing::warn!(?error, "failed to emit learned usernames");
        }
    }

    async fn update_me_username(&self, username: Option<String>) -> Result<(), Error> {
        let (reply, received) = tokio::sync::oneshot::channel();
        self.inner
            .commands
            .send(Command::MeUsername { username, reply })
            .await
            .map_err(|_| Error::Closed(428))?;
        received.await.map_err(|_| Error::Closed(428))?
    }

    async fn fetch_username(&self) -> Result<Info, Error> {
        let result = match self
            .execute_mex_query(json!({}), query_id::GET, "xwa2_username_get")
            .await
        {
            Ok(result) => result,
            // No username set (WAWebMexGetUsernameJob).
            // A GraphQL error or an IQ error, as upstream's Boom.
            Err(error) if error.status_code() == Some(404) => {
                self.update_me_username(None).await?;
                return Ok(Info::default());
            }
            Err(error) => return Err(error),
        };
        let info = result.get("username_info").filter(|i| !i.is_null());
        let field = |name: &str| info.and_then(|i| i.get(name)).and_then(Value::as_str);
        let username = field("username")
            .filter(|u| !u.is_empty())
            .map(|u| username::normalize(u).to_owned());
        self.update_me_username(username.clone()).await?;
        Ok(Info {
            username,
            state: match field("state") {
                Some("ACTIVE") => Some(State::Active),
                Some("RESERVED") => Some(State::Reserved),
                _ => None,
            },
            key: field("pin").filter(|p| !p.is_empty()).map(str::to_owned),
        })
    }

    /// Your own username, its state and its username key. Also keeps
    /// `creds.me.username` up to date.
    pub async fn get_username(&self) -> Result<Info, Error> {
        let _turn = self.inner.username_lock.lock().await;
        self.fetch_username().await
    }

    /// Your own username from an account sync notification, after any read or
    /// change in flight, so their older answer can't overwrite it.
    pub(super) async fn apply_synced_own_username(
        &self,
        username: Option<String>,
    ) -> Result<(), Error> {
        let _turn = self.inner.username_lock.lock().await;
        self.update_me_username(username).await
    }

    /// Your own username changed on another device
    /// (WAWebMexUsernameAccountSyncNotificationHandler).
    pub(super) async fn handle_own_username_sync(
        &self,
        lid: Option<String>,
        username: Option<Option<String>>,
    ) -> Result<(), Error> {
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let me_lid = credentials.me.as_ref().and_then(|me| me.lid.clone());
        let ours = match (&lid, &me_lid) {
            (Some(lid), Some(me)) => crate::jid::are_same_user(lid, me),
            _ => false,
        };
        if !ours {
            tracing::warn!("username account sync notification not for this account");
            return Ok(());
        }
        let Some(username) = username else {
            self.get_username().await?;
            return Ok(());
        };
        self.learn_usernames([Update {
            id: lid,
            username: Some(username.clone()),
        }]);
        self.apply_synced_own_username(username).await
    }

    async fn send_set_username(&self, variables: Value) -> Result<(), Error> {
        let result = self
            .execute_mex_query(variables, query_id::SET, "xwa2_username_set")
            .await?;
        if result.get("result").and_then(Value::as_str) != Some("SUCCESS") {
            return Err(username::Error::SetFailed(result).into());
        }
        Ok(())
    }

    /// Set or change your own username. A refusal by WhatsApp is an
    /// [`Error::Mex`] with one of [`username::error_code`]'s codes.
    pub async fn set_username(&self, username: &str) -> Result<(), Error> {
        let username = username::normalize(username);
        if let Some(error) = username::validate(username) {
            return Err(username::Error::Invalid(error).into());
        }
        let _turn = self.inner.username_lock.lock().await;
        let state = self.fetch_username().await?.state;
        self.send_set_username(json!({
            "input": username,
            "reserved": state == Some(State::Reserved),
            "session_id": self.inner.username_session,
            "source": "USER_INPUT",
        }))
        .await?;
        self.update_me_username(Some(username.to_owned())).await
    }

    /// Remove your own username.
    pub async fn remove_username(&self) -> Result<(), Error> {
        let _turn = self.inner.username_lock.lock().await;
        // Empty variables remove it (WAWebMexSetUsernameJob).
        self.send_set_username(json!({})).await?;
        self.update_me_username(None).await
    }

    /// Whether a username can be taken, with WhatsApp's suggestions when it
    /// can't.
    pub async fn check_username_availability(&self, username: &str) -> Result<Availability, Error> {
        let username = username::normalize(username);
        if let Some(error) = username::validate(username) {
            return Err(username::Error::Invalid(error).into());
        }
        let result = self
            .execute_mex_query(
                json!({
                    "input": username,
                    "session_id": self.inner.username_session,
                    "source": "USER_INPUT",
                }),
                query_id::CHECK,
                "xwa2_username_check",
            )
            .await?;
        Ok(Availability {
            available: result.get("result").and_then(Value::as_str) == Some("SUCCESS"),
            suggestions: result
                .get("suggestions")
                .and_then(Value::as_array)
                .map(|s| {
                    s.iter()
                        .filter_map(|s| s.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default(),
        })
    }

    async fn send_set_username_key(&self, variables: Value) -> Result<(), Error> {
        let result = self
            .execute_mex_query(variables, query_id::KEY_SET, "xwa2_username_pin_set")
            .await?;
        if result.get("result").and_then(Value::as_str) != Some("SUCCESS") {
            return Err(username::Error::KeySetFailed(result).into());
        }
        Ok(())
    }

    /// Set the username key (PIN) people must enter to start a chat with you
    /// by username.
    pub async fn set_username_key(&self, key: &str) -> Result<(), Error> {
        if !username::is_username_key(key) {
            return Err(username::Error::InvalidKey.into());
        }
        self.send_set_username_key(json!({ "pin": key })).await
    }

    /// Remove the username key, so anyone with your username can start a chat.
    pub async fn remove_username_key(&self) -> Result<(), Error> {
        self.send_set_username_key(json!({})).await
    }

    /// The usernames of users; `None` when a user has none. Learned as
    /// [`Socket::learn_usernames`] does, so "none" is emitted as a removal.
    pub async fn fetch_usernames(
        &self,
        jids: &[String],
    ) -> Result<Vec<(String, Option<String>)>, Error> {
        let mut query =
            crate::usync::Query::default().with_protocol(crate::usync::Protocol::Username);
        query.users = jids.iter().map(crate::usync::User::with_id).collect();
        let list = self
            .execute_usync(&query)
            .await?
            .map(|r| r.list)
            .unwrap_or_default();
        let usernames: Vec<(String, Option<String>)> = list
            .into_iter()
            .map(|user| {
                let username = match user.protocols.get("username") {
                    Some(crate::usync::Value::Text(u)) => Some(u.clone()),
                    _ => None,
                };
                (user.id, username)
            })
            .collect();
        self.learn_usernames(usernames.iter().map(|(id, username)| Update {
            id: Some(id.clone()),
            username: Some(username.clone()),
        }));
        Ok(usernames)
    }

    /// The account behind a username, as WhatsApp Web finds it when you search
    /// for one (WAWebQueryExistsJob); `None` when no account has it. Pass the
    /// username key when the account has one. Emits `contacts.upsert`.
    pub async fn resolve_username(
        &self,
        username: &str,
        key: Option<&str>,
    ) -> Result<Option<Resolved>, Error> {
        let username = username::normalize(username);
        let result = self
            .query(
                username::resolve_query(username, key, &self.next_tag()?),
                None,
            )
            .await?;
        let resolved = username::parse_resolved(&result, username)?;
        if let Some(Resolved::Found { lid, username }) = &resolved {
            self.inner
                .known_usernames
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .set(lid, username);
            self.inner
                .events
                .send(Event::ContactsUpserted(vec![crate::auth::Contact {
                    id: lid.clone(),
                    username: Some(Some(username.clone())),
                    ..Default::default()
                }]))?;
        }
        Ok(resolved)
    }
}
