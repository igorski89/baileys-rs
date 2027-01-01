use super::{Error, Socket};
use crate::{app_state, media};
use indexmap::IndexMap;

/// Tries of one patch upload that the server refuses with 409 (upstream
/// master #3289).
const APP_PATCH_ATTEMPTS: usize = 3;
impl Socket {
    pub(super) async fn run_initial_app_state_sync(&self) -> Result<(), Error> {
        if self.initial_sync_phase() != super::initial_sync::Phase::Syncing {
            return Ok(());
        }
        self.run_admitted_initial_app_state_sync().await
    }
    pub(super) async fn run_admitted_initial_app_state_sync(&self) -> Result<(), Error> {
        let connection = self.app_state_connection();
        let sync = self.app_state_synchronizer().await?;
        // Every collection is synced, so none stays blocked.
        sync.take_blocked_collections().await;
        tracing::info!("Doing app state sync");
        let collections = app_state::ALL_COLLECTIONS.map(str::to_owned);
        self.resync_app_state(&collections, true).await?;
        if !self.app_state_connection_active(connection) {
            return Ok(());
        }
        tracing::info!(
            "App state sync complete, transitioning to Online state and flushing buffer"
        );
        self.inner.events.initial_sync_complete()?;
        let (reply, response) = tokio::sync::oneshot::channel();
        self.inner
            .commands
            .send(super::Command::IncrementAccountSync {
                only_first: false,
                reply,
            })
            .await
            .map_err(|_| Error::Closed(428))?;
        response.await.map_err(|_| Error::Closed(428))?
    }
    /// Upstream master #3273's `syncAppStateInBackground`: the first sync of
    /// an account that gets no history. It leaves the event buffer alone, so
    /// messages keep flowing; each collection goes out as one batch. It isn't
    /// an initial sync: chat settings would then wait for chats that never
    /// come. Once every collection is up to date, and only then, the counter
    /// goes to 1, after what was synced; an unfinished sync runs again on the
    /// next connection.
    pub(super) async fn sync_app_state_in_background(&self) {
        tracing::info!("No history sync to wait for, syncing app state in the background");
        let connection = self.app_state_connection();
        let mut complete = true;
        for name in app_state::ALL_COLLECTIONS {
            if !self.app_state_connection_active(connection) {
                complete = false;
                break;
            }
            let socket = self.clone();
            // Rust-only: on its own task, as `resync_app_state`. Only the
            // collection's events are buffered, not the wait for the server.
            let one = tokio::spawn(async move {
                let sync = socket.app_state_synchronizer().await?;
                let _lock = sync.lock(name).await;
                let one = sync
                    .sync_collection(name, &socket.inner.app_state_options, &|| {
                        socket.app_state_connection_active(connection)
                    })
                    .await?;
                socket
                    .with_buffered_events(async {
                        socket.apply_collection_sync(&one, false).await?;
                        socket.publish_assignment_updates(one.assignment_updates.clone());
                        Ok(())
                    })
                    .await?;
                Ok::<_, Error>(one)
            })
            .await;
            match one {
                Ok(Ok(one)) => complete &= one.outcome == app_state::Outcome::Synced,
                Ok(Err(error)) => {
                    tracing::warn!(?error, "initial app state sync failed");
                    return;
                }
                Err(_) => return,
            }
        }
        if !complete || !self.app_state_connection_active(connection) {
            return;
        }
        // Deliver what was synced before the counter says there is nothing
        // left to sync.
        if let Err(error) = self.inner.events.flush() {
            tracing::warn!(?error, "initial app state sync flush failed");
        }
        let (reply, response) = tokio::sync::oneshot::channel();
        let sent = self
            .inner
            .commands
            .send(super::Command::IncrementAccountSync {
                only_first: true,
                reply,
            })
            .await;
        if sent.is_ok()
            && let Ok(Err(error)) = response.await
        {
            tracing::warn!(?error, "initial sync counter update failed");
        }
    }
    /// Upstream's `appStateConnection`: which connection this is. It goes up
    /// when one ends.
    pub(super) fn app_state_connection(&self) -> u64 {
        self.inner
            .connection_epoch
            .load(std::sync::atomic::Ordering::Relaxed)
    }
    /// Upstream's `isAppStateConnectionActive`: the connection a sync started
    /// on is still the one running, and it is not closed.
    pub(super) fn app_state_connection_active(&self, connection: u64) -> bool {
        connection == self.app_state_connection()
            && !matches!(
                *self.inner.state.borrow(),
                super::ConnectionState::Closed { .. }
            )
    }
    pub(super) async fn app_state_synchronizer(&self) -> Result<&app_state::Synchronizer, Error> {
        self.inner
            .app_state_sync
            .get_or_try_init(|| async {
                let client = self
                    .inner
                    .media_http
                    .get_or_try_init(|| async { media::HttpClient::new() })
                    .await?
                    .clone();
                let downloader = app_state::BlobDownloader::from_http_with_host(
                    client,
                    Default::default(),
                    self.media_host_source(),
                );
                let weak = std::sync::Arc::downgrade(&self.inner);
                let transport = app_state::CollectionTransport::new(move |collections| {
                    let weak = weak.clone();
                    async move {
                        let inner = weak.upgrade().ok_or(app_state::Error::Transport {
                            message: "connection dropped".into(),
                            status_code: Some(428),
                        })?;
                        let socket = Socket { inner };
                        socket
                            .query_app_state_collections(&collections, Default::default())
                            .await
                            .map_err(|error| app_state::Error::Transport {
                                status_code: error.status_code(),
                                message: error.to_string(),
                            })
                    }
                });
                Ok::<_, Error>(
                    app_state::Synchronizer::new(
                        std::sync::Arc::new(self.inner.store.clone()),
                        app_state::KeyProvider::from_store(self.inner.store.clone()),
                        downloader,
                        transport,
                    )
                    .with_assignment_source(std::sync::Arc::new(
                        super::chat_assignment::StoreSource {
                            store: self.inner.store.clone(),
                            mapping: self.inner.decryptor.direct.lid_mapping().clone(),
                        },
                    ))
                    .with_missing_key_listener({
                        let weak = std::sync::Arc::downgrade(&self.inner);
                        std::sync::Arc::new(move |id| {
                            if let Some(inner) = weak.upgrade() {
                                Socket { inner }.request_missing_app_state_key(id);
                            }
                        })
                    }),
                )
            })
            .await
    }
    /// Send one app-state patch, as upstream 7.2.2: under the collection's
    /// lock, bring the collection up to date, encode the patch against it,
    /// upload it and save the new state; then, when own events are enabled,
    /// publish the patch's own effects. 428 when the connection ends on the
    /// way, 409 when the collection could not be synced.
    pub async fn app_patch(&self, patch: app_state::PatchCreate) -> Result<(), Error> {
        // Rust-only: on its own task, so a caller that stops waiting can't
        // lose the actions of pages already saved or leave an upload half done.
        let socket = self.clone();
        tokio::spawn(async move {
            socket
                .with_buffered_events(socket.app_patch_inner(patch))
                .await
        })
        .await
        .map_err(|_| Error::Task)?
    }
    async fn app_patch_inner(&self, patch: app_state::PatchCreate) -> Result<(), Error> {
        use crate::binary::{BinaryNode, NodeContent};
        use prost::Message as _;
        let connection = self.app_state_connection();
        // Upstream master #3289 (79928a19): the key active at upload signs
        // the patch; a newer one can arrive while the lock and sync wait.
        let active_key_id = || async {
            let credentials = super::load_credentials(self.inner.store.clone()).await?;
            credentials
                .my_app_state_key_id
                .clone()
                .filter(|id| !id.is_empty())
                .ok_or(Error::from(app_state::Error::Modification(
                    "App state key not present!",
                )))
        };
        active_key_id().await?;
        let name = patch.name.clone();
        let provider = app_state::KeyProvider::from_store(self.inner.store.clone());
        let sync = self.app_state_synchronizer().await?;
        let _lock = sync.lock(&name).await;
        let assert_connection = || {
            if self.app_state_connection_active(connection) {
                Ok(())
            } else {
                Err(Error::Closed(428))
            }
        };
        let assignment = name == "regular"
            && matches!(
                patch.index.first().map(String::as_str),
                Some("agentChatAssignment" | "deviceAgent")
            );
        // Upstream master #3289: a 409 means another device changed the
        // collection after our sync; sync again and rebuild the patch, three
        // tries in all, under the one lock.
        let mut uploaded = None;
        // Upstream master (`isContested`, WAWebSyncdAction.resolveConflicts):
        // after a conflict, an archive or pin of the same chat that the
        // re-sync brings is another device's newer decision, which wins.
        let contestable = matches!(
            patch.index.first().map(String::as_str),
            Some("archive" | "pin_v1")
        );
        let index = serde_json::json!(patch.index);
        let mut conflicted = false;
        for _ in 0..APP_PATCH_ATTEMPTS {
            let synced = sync
                .sync_collection_ensuring(
                    &name,
                    &self.inner.app_state_options,
                    &|| self.app_state_connection_active(connection),
                    assignment,
                )
                .await?;
            self.apply_collection_sync(&synced, false).await?;
            let contested = conflicted
                && contestable
                && synced
                    .mutations
                    .values()
                    .any(|mutation| mutation.index == index);
            self.publish_assignment_updates(synced.assignment_updates);
            assert_connection()?;
            let initial = synced.state.ok_or(app_state::Error::NotSynchronized)?;
            if contested {
                return Err(app_state::Error::Transport {
                    message: "Another device archived or pinned the chat at the same time".into(),
                    status_code: Some(409),
                }
                .into());
            }
            let key_id = active_key_id().await?;
            let encoded = app_state::encode_patch(&patch, &key_id, &initial, &provider).await?;
            assert_connection()?;
            let node = BinaryNode::new("iq")
                .attr("to", crate::jid::S_WHATSAPP_NET)
                .attr("type", "set")
                .attr("xmlns", "w:sync:app:state")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                        BinaryNode::new("collection")
                            .attr("name", &name)
                            .attr("version", initial.version.to_string())
                            .attr("return_snapshot", "false")
                            .with_content(NodeContent::Children(vec![
                                BinaryNode::new("patch").with_content(NodeContent::Bytes(
                                    encoded.patch.encode_to_vec(),
                                )),
                            ])),
                    ])),
                ]));
            match self.app_state_query(node).await {
                Ok(_) => {}
                Err(Error::AppState(app_state::Error::Transport {
                    status_code: Some(409),
                    ..
                })) => {
                    conflicted = true;
                    continue;
                }
                Err(error) => return Err(error),
            }
            assert_connection()?;
            uploaded = Some((initial, encoded));
            break;
        }
        let (initial, encoded) = uploaded.ok_or(app_state::Error::Transport {
            message: "conflict".into(),
            status_code: Some(409),
        })?;
        // Upstream builds the mutation from the patch, round-tripped through
        // the wire format.
        let index = serde_json::to_vec(&patch.index).map_err(app_state::Error::from)?;
        let action = crate::proto::SyncActionData {
            index: Some(index),
            value: Some(patch.sync_action),
            padding: None,
            version: Some(patch.api_version),
        };
        let action = crate::proto::SyncActionData::decode(action.encode_to_vec().as_slice())
            .map_err(app_state::Error::from)?;
        let key = serde_json::to_string(&patch.index).map_err(app_state::Error::from)?;
        let mutation = app_state::ChatMutation {
            sync_action: action,
            index: serde_json::json!(patch.index),
            operation: patch.operation,
        };
        let mut state = encoded.state;
        if assignment {
            let source = sync.assignment_source();
            let me = source.me().await?;
            let applied = app_state::apply_assignments(
                initial.chat_assignments.as_ref(),
                std::slice::from_ref(&mutation),
                source,
                me.as_ref(),
                0,
            )
            .await?;
            assert_connection()?;
            state.chat_assignments = Some(crate::auth::ChatAssignments {
                complete: initial
                    .chat_assignments
                    .as_ref()
                    .is_some_and(|directory| directory.complete),
                agents: applied.agents,
                chats: applied.chats,
            });
            sync.save_state(&name, &state).await?;
            if self.inner.own_messages.is_some() {
                self.publish_assignment_updates(applied.updates);
            }
            return Ok(());
        }
        sync.save_state(&name, &state).await?;
        if self.inner.own_messages.is_some() {
            self.apply_app_state_mutations(&[(key, mutation)].into_iter().collect(), false)
                .await?;
        } else {
            // Upstream 7.3.1: without own events the store still applies it.
            self.apply_secret_sync_actions(&[&mutation]).await;
        }
        Ok(())
    }
    /// Upstream's `appStateQuery`: an IQ whose collection answers
    /// `type="error"` fails, with the code of its `<error>` child if any.
    async fn app_state_query(
        &self,
        node: crate::binary::BinaryNode,
    ) -> Result<crate::binary::BinaryNode, Error> {
        let reply = self.query(node, None).await?;
        if let Some(collection) = reply
            .child("sync")
            .and_then(|sync| sync.child("collection"))
            && collection.attrs.get("type").is_some_and(|t| t == "error")
        {
            let (message, status_code) = match collection.child("error") {
                Some(error) => (
                    error
                        .attrs
                        .get("text")
                        .cloned()
                        .unwrap_or_else(|| "Unknown error".into()),
                    // Upstream master #3289 tells a conflict (409) apart.
                    if error.attrs.get("code").is_some_and(|code| code == "409") {
                        409
                    } else {
                        500
                    },
                ),
                None => ("app-state collection request failed".into(), 502),
            };
            return Err(app_state::Error::Transport {
                message,
                status_code: Some(status_code),
            }
            .into());
        }
        Ok(reply)
    }
    /// Modify a chat or app setting (archive, mute, pin, read state, stars, labels,
    /// contacts, quick replies) through an app-state patch.
    pub async fn chat_modify(
        &self,
        modification: app_state::ChatModification,
        jid: &str,
    ) -> Result<(), Error> {
        // Upstream 8cce3772: an app-state action covers one message, so a star
        // sends one patch per message, in order, and stops at the first error.
        if let app_state::ChatModification::Star { messages, star } = modification {
            for message in messages {
                self.modify_one(
                    app_state::ChatModification::Star {
                        messages: vec![message],
                        star,
                    },
                    jid,
                )
                .await?;
            }
            return Ok(());
        }
        self.modify_one(modification, jid).await
    }
    async fn modify_one(
        &self,
        modification: app_state::ChatModification,
        jid: &str,
    ) -> Result<(), Error> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| Error::Config)?
            .as_millis() as i64;
        self.app_patch(app_state::chat_modification_patch(modification, jid, now)?)
            .await
    }
    /// Mute or unmute a person's statuses, or a group's, on all devices
    /// (upstream v7.4.0 `updateStatusMute`, #3394): an app-state patch.
    pub async fn update_status_mute(&self, jid: &str, muted: bool) -> Result<(), Error> {
        self.chat_modify(app_state::ChatModification::StatusMute(muted), jid)
            .await
    }
    /// Enable or disable link previews in the account's privacy settings.
    pub async fn update_disable_link_previews_privacy(&self, disabled: bool) -> Result<(), Error> {
        self.chat_modify(
            app_state::ChatModification::DisableLinkPreviews(
                crate::proto::sync_action_value::PrivacySettingDisableLinkPreviewsAction {
                    is_previews_disabled: Some(disabled),
                },
            ),
            "",
        )
        .await
    }
    /// Star or unstar messages: one patch per message (see `chat_modify`); an
    /// empty list sends nothing.
    pub async fn star(
        &self,
        jid: &str,
        messages: Vec<app_state::StarredMessage>,
        star: bool,
    ) -> Result<(), Error> {
        self.chat_modify(app_state::ChatModification::Star { messages, star }, jid)
            .await
    }
    pub async fn add_or_edit_contact(
        &self,
        jid: &str,
        contact: crate::proto::sync_action_value::ContactAction,
    ) -> Result<(), Error> {
        self.chat_modify(app_state::ChatModification::Contact(Some(contact)), jid)
            .await
    }
    pub async fn remove_contact(&self, jid: &str) -> Result<(), Error> {
        self.chat_modify(app_state::ChatModification::Contact(None), jid)
            .await
    }
    pub async fn add_label(&self, jid: &str, label: app_state::LabelBody) -> Result<(), Error> {
        self.chat_modify(app_state::ChatModification::AddLabel(label), jid)
            .await
    }
    pub async fn add_chat_label(&self, jid: &str, label_id: &str) -> Result<(), Error> {
        self.chat_modify(
            app_state::ChatModification::AddChatLabel {
                label_id: label_id.into(),
            },
            jid,
        )
        .await
    }
    pub async fn remove_chat_label(&self, jid: &str, label_id: &str) -> Result<(), Error> {
        self.chat_modify(
            app_state::ChatModification::RemoveChatLabel {
                label_id: label_id.into(),
            },
            jid,
        )
        .await
    }
    pub async fn add_message_label(
        &self,
        jid: &str,
        message_id: &str,
        label_id: &str,
    ) -> Result<(), Error> {
        self.chat_modify(
            app_state::ChatModification::AddMessageLabel {
                message_id: message_id.into(),
                label_id: label_id.into(),
            },
            jid,
        )
        .await
    }
    pub async fn remove_message_label(
        &self,
        jid: &str,
        message_id: &str,
        label_id: &str,
    ) -> Result<(), Error> {
        self.chat_modify(
            app_state::ChatModification::RemoveMessageLabel {
                message_id: message_id.into(),
                label_id: label_id.into(),
            },
            jid,
        )
        .await
    }
    pub async fn add_or_edit_quick_reply(&self, reply: app_state::QuickReply) -> Result<(), Error> {
        self.chat_modify(app_state::ChatModification::QuickReply(reply), "")
            .await
    }
    pub async fn remove_quick_reply(&self, timestamp: &str) -> Result<(), Error> {
        self.chat_modify(
            app_state::ChatModification::QuickReply(app_state::QuickReply {
                timestamp: Some(timestamp.into()),
                deleted: Some(true),
                ..Default::default()
            }),
            "",
        )
        .await
    }
    /// Sync the collections without publishing their actions, which are
    /// returned for the caller to apply.
    pub async fn sync_app_state(
        &self,
        collections: &[String],
    ) -> Result<app_state::SyncResult, Error> {
        let connection = self.app_state_connection();
        let sync = self.app_state_synchronizer().await?;
        Ok(sync
            .resync(collections, &self.inner.app_state_options, &|| {
                self.app_state_connection_active(connection)
            })
            .await?)
    }
    /// Upstream's `resyncAppState`: sync each collection in turn under its
    /// lock and publish its actions, also those of the pages saved before a
    /// failure. A collection that cannot be synced is logged, blocked or given
    /// up, not an error.
    pub async fn resync_app_state(
        &self,
        collections: &[String],
        initial_sync: bool,
    ) -> Result<app_state::SyncResult, Error> {
        let connection = self.app_state_connection();
        self.with_buffered_events(async {
            let mut result = app_state::SyncResult::default();
            for name in collections.iter().collect::<indexmap::IndexSet<_>>() {
                if !self.app_state_connection_active(connection) {
                    break;
                }
                // Rust-only: the collection runs on its own task, so a caller
                // that stops waiting can't lose the actions of saved pages.
                let socket = self.clone();
                let owned = name.clone();
                let one = tokio::spawn(async move {
                    socket
                        .resync_collection(&owned, initial_sync, connection)
                        .await
                })
                .await
                .map_err(|_| Error::Task)??;
                result.add(name, one);
            }
            Ok(result)
        })
        .await
    }
    async fn resync_collection(
        &self,
        name: &str,
        initial_sync: bool,
        connection: u64,
    ) -> Result<app_state::CollectionSync, Error> {
        let sync = self.app_state_synchronizer().await?;
        let _lock = sync.lock(name).await;
        let one = sync
            .sync_collection(name, &self.inner.app_state_options, &|| {
                self.app_state_connection_active(connection)
            })
            .await?;
        self.apply_collection_sync(&one, initial_sync).await?;
        self.publish_assignment_updates(one.assignment_updates.clone());
        Ok(one)
    }
    /// Upstream's `emitAssignmentUpdate`, for each update in turn. For the
    /// `assignment_updates` that [`Self::sync_app_state`] returns, after
    /// applying its mutations.
    pub fn publish_assignment_updates(&self, updates: Vec<app_state::AssignmentUpdate>) {
        for update in updates {
            let _ = self.inner.events.send(assignment_event(update));
        }
    }
    pub async fn apply_app_state_mutations(
        &self,
        mutations: &app_state::MutationMap,
        initial_sync: bool,
    ) -> Result<(), Error> {
        let _serial = self.inner.app_state_apply_lock.lock().await;
        self.apply_app_state_actions(mutations, initial_sync, false)
            .await
    }
    /// A synced collection's mutations, as upstream's `emitAppStateMutations`:
    /// a collection synced for the first time skips its chat deletions and
    /// clears, which are past ones (upstream master #3273, #3291).
    pub(super) async fn apply_collection_sync(
        &self,
        sync: &app_state::CollectionSync,
        initial_sync: bool,
    ) -> Result<(), Error> {
        let _serial = self.inner.app_state_apply_lock.lock().await;
        self.apply_app_state_actions(&sync.mutations, initial_sync, sync.first)
            .await
    }
    async fn apply_app_state_actions(
        &self,
        mutations: &app_state::MutationMap,
        initial_sync: bool,
        first_sync: bool,
    ) -> Result<(), Error> {
        use super::{Command, Event};
        use app_state::ActionEvent;
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let mut initial_settings = credentials.account_settings.clone();
        // Upstream v7.4.0 #3394 (`emitAppStateMutations`): read once, at the
        // batch's first status mute, for all of them.
        let mut status_aliases = None;
        for mutation in mutations.values() {
            if status_aliases.is_none() && app_state::is_status_mute(mutation) {
                status_aliases = Some(self.status_mute_aliases(mutations).await);
            }
            // Upstream 7.3.1: WhatsApp Web drops the secrets of messages these
            // actions delete; done before the action, as upstream's onMutation.
            self.apply_secret_sync_actions(&[mutation]).await;
            // A collection synced for the first time holds past deletions; the
            // chat may have new messages since (upstream master #3273, #3291).
            let value = mutation.sync_action.value.as_ref();
            if first_sync
                && value.is_some_and(|v| {
                    v.delete_chat_action.is_some() || v.clear_chat_action.is_some()
                })
            {
                continue;
            }
            let credentials = super::load_credentials(self.inner.store.clone()).await?;
            let events = app_state::process_action(
                mutation,
                &mut app_state::ActionContext {
                    me: credentials.me.as_ref(),
                    initial_sync,
                    account_settings: initial_sync.then_some(&mut initial_settings),
                },
            )?;
            for event in events {
                let outgoing = match event {
                    ActionEvent::Chat(chat) => Event::ChatsUpdated(vec![*chat]),
                    ActionEvent::DeleteMessages(keys) => Event::MessagesDeleted(keys),
                    ActionEvent::Contacts(contacts) => Event::ContactsUpserted(contacts),
                    ActionEvent::ContactRemoved(id) => {
                        Event::ContactsUpdated(vec![crate::auth::Contact {
                            id,
                            ..Default::default()
                        }])
                    }
                    ActionEvent::Stars(updates) => Event::MessagesStarred(updates),
                    ActionEvent::DeleteChats(ids) => Event::ChatsDeleted(ids),
                    ActionEvent::LabelEdit(label) => Event::LabelEdited(label),
                    ActionEvent::LabelAssociation(association) => {
                        Event::LabelAssociationUpdated(association)
                    }
                    ActionEvent::Setting(setting) => Event::SettingUpdated(setting),
                    ActionEvent::Lock(lock) => Event::ChatLocked(lock),
                    ActionEvent::ClearChat(clear) => Event::ChatsCleared(clear),
                    ActionEvent::LockSettings(settings) => Event::ChatLockSettingsUpdated(settings),
                    ActionEvent::Favorites(ids) => Event::FavoritesUpdated(ids),
                    ActionEvent::StatusMute { id, muted } => Event::StatusMuteUpdated {
                        id_alt: status_aliases.as_ref().and_then(|a| a.get(&id)).cloned(),
                        id,
                        muted,
                    },
                    ActionEvent::LabelSublist(update) => Event::LabelSublistUpdated(update),
                    ActionEvent::ChatNote(update) => Event::ChatNotesUpdated(update),
                    ActionEvent::LabelsReordered(ids) => Event::LabelsReordered(ids),
                    ActionEvent::QuickReply(update) => Event::QuickRepliesUpdated(update),
                    ActionEvent::Assignment(update) => assignment_event(update),
                    ActionEvent::PushName(name) => {
                        let (reply, response) = tokio::sync::oneshot::channel();
                        self.inner
                            .commands
                            .send(Command::PushName { name, reply })
                            .await
                            .map_err(|_| Error::Closed(428))?;
                        response.await.map_err(|_| Error::Closed(428))??;
                        continue;
                    }
                    ActionEvent::NctSalt(salt) => {
                        self.save_nct_salt(salt).await?;
                        continue;
                    }
                    ActionEvent::UnarchiveChats(value) => {
                        let (reply, response) = tokio::sync::oneshot::channel();
                        self.inner
                            .commands
                            .send(Command::UnarchiveChats { value, reply })
                            .await
                            .map_err(|_| Error::Closed(428))?;
                        response.await.map_err(|_| Error::Closed(428))??;
                        continue;
                    }
                    ActionEvent::LidMapping { lid, pn } => {
                        let _ = self.inner.events.send(Event::LidMappingUpdated {
                            lid: lid.clone(),
                            pn: pn.clone(),
                        });
                        if let Some(lid) = lid {
                            let mapping = self.inner.decryptor.direct.lid_mapping().clone();
                            match tokio::task::spawn_blocking(move || {
                                mapping
                                    // Emitted above (upstream master #3282).
                                    .store_mappings_silently(&[crate::signal::mapping::Mapping {
                                        lid,
                                        pn,
                                    }])
                            })
                            .await
                            {
                                Ok(Ok(())) => {}
                                error => tracing::warn!(
                                    ?error,
                                    "failed to store app-state LID-PN mapping"
                                ),
                            }
                        }
                        continue;
                    }
                };
                // Upstream master #3524: a first sync's chat settings wait
                // for their chat.
                let _ = self.inner.events.send_sync_action(outgoing);
            }
        }
        Ok(())
    }
    /// Upstream v7.4.0 `statusMuteAliases` (#3394): the other address of
    /// each person whose statuses a batch mutes, from the LID store only
    /// (never USync), both ways. A failed read is logged and gives none: a
    /// missing alias must not hold back a synced preference.
    async fn status_mute_aliases(
        &self,
        mutations: &app_state::MutationMap,
    ) -> std::collections::HashMap<String, String> {
        let (pns, lids) = app_state::status_mute_alias_queries(mutations.values());
        let mut aliases = std::collections::HashMap::new();
        if pns.is_empty() && lids.is_empty() {
            return aliases;
        }
        let mapping = self.inner.decryptor.direct.lid_mapping().clone();
        let pairs = tokio::task::spawn_blocking(move || {
            let users: Vec<String> = pns
                .iter()
                .filter_map(|pn| crate::jid::Jid::parse(pn).map(|j| j.user))
                .collect();
            let forward = if users.is_empty() {
                Default::default()
            } else {
                mapping.stored_lid_users(&users)?
            };
            let reverse = if lids.is_empty() {
                vec![]
            } else {
                mapping.get_pns_for_lids(&lids)?
            };
            let mut pairs: Vec<(String, String)> = forward
                .into_iter()
                .map(|(pn, lid)| (format!("{pn}@s.whatsapp.net"), format!("{lid}@lid")))
                .collect();
            pairs.extend(reverse.into_iter().map(|m| (m.pn, m.lid)));
            Ok::<_, crate::signal::Error>(pairs)
        })
        .await;
        match pairs {
            Ok(Ok(pairs)) => {
                for (pn, lid) in pairs {
                    let (pn, lid) = (
                        crate::jid::normalized_user(&pn),
                        crate::jid::normalized_user(&lid),
                    );
                    aliases.insert(pn.clone(), lid.clone());
                    aliases.insert(lid, pn);
                }
            }
            _ => tracing::warn!("could not read local status poster aliases"),
        }
        aliases
    }
    /// Upstream master #3289 (WAWebSyncdHandleMissingKeys): ask the phone,
    /// once per connection, for a key a collection is blocked on. The phone
    /// answers with an app-state key share, which syncs the blocked
    /// collections again. Sent on its own task: never under a collection's
    /// lock. A failed request may be asked again on the same connection.
    fn request_missing_app_state_key(&self, id: String) {
        let connection = self.app_state_connection();
        {
            let mut asked = self
                .inner
                .requested_app_state_keys
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if asked.0 != connection {
                *asked = (connection, Default::default());
            }
            if !asked.1.insert(id.clone()) {
                return;
            }
        }
        let weak = std::sync::Arc::downgrade(&self.inner);
        super::supervisor::detach("app state key request", async move {
            let Some(inner) = weak.upgrade() else { return };
            let socket = Socket { inner };
            tracing::info!(key_ids = ?[&id], "asking the phone for missing app state sync keys");
            if let Err(error) = socket
                .request_app_state_keys(std::slice::from_ref(&id))
                .await
            {
                tracing::warn!(?error, key_ids = ?[&id], "failed to ask for missing app state sync keys");
                // A later connection may have asked for the same key already.
                let mut asked = socket
                    .inner
                    .requested_app_state_keys
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if asked.0 == connection {
                    asked.1.remove(&id);
                }
            }
        });
    }
    /// Ask our phone for app-state sync keys by id (base64), as WhatsApp
    /// Web's key request (WAWebKeyManagementSendKeyRequestApi, upstream
    /// master #3289): an `APP_STATE_SYNC_KEY_REQUEST` peer message with
    /// `push_priority="high"`. The answer is an app-state key share.
    pub async fn request_app_state_keys(&self, key_ids: &[String]) -> Result<String, Error> {
        use crate::proto::message;
        use base64::{Engine, engine::general_purpose::STANDARD};
        let ids = key_ids
            .iter()
            .map(|id| {
                Ok(message::AppStateSyncKeyId {
                    key_id: Some(STANDARD.decode(id).map_err(|_| {
                        app_state::Error::Modification("invalid app state sync key id")
                    })?),
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        // As upstream master #3549: nothing is encrypted for the phone
        // without a connection.
        if !self.connection_open() {
            return Err(self.closed_error());
        }
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let me = crate::jid::Jid::parse(credentials.me_id()?)
            .ok_or(crate::relay::Error::Recipient)?
            .normalized();
        let message = crate::proto::Message {
            protocol_message: Some(Box::new(message::ProtocolMessage {
                r#type: Some(message::protocol_message::Type::AppStateSyncKeyRequest as i32),
                app_state_sync_key_request: Some(message::AppStateSyncKeyRequest { key_ids: ids }),
                ..Default::default()
            })),
            ..Default::default()
        };
        let mut options = super::RelayOptions::default();
        options
            .stanza
            .additional_attributes
            .insert("category".into(), "peer".into());
        options
            .stanza
            .additional_attributes
            .insert("push_priority".into(), "high".into());
        options
            .stanza
            .additional_nodes
            .push(crate::binary::BinaryNode::new("meta").attr("appdata", "default"));
        self.relay_message(&me, message, options).await
    }
    pub(super) async fn schedule_app_state_retry(&self) {
        let Some(sync) = self.inner.app_state_sync.get() else {
            return;
        };
        match super::load_credentials(self.inner.store.clone()).await {
            Ok(creds)
                if creds
                    .my_app_state_key_id
                    .as_deref()
                    .is_some_and(|id| !id.is_empty()) => {}
            _ => return,
        }
        if sync.blocked_collections().await.is_empty() {
            return;
        }
        // The initial sync covers every collection.
        if self.initial_sync_phase() == super::initial_sync::Phase::Syncing {
            sync.take_blocked_collections().await;
            return;
        }
        let collections = sync.take_blocked_collections().await;
        tracing::info!(
            ?collections,
            "app state sync key arrived, re-syncing blocked collections"
        );
        let weak = std::sync::Arc::downgrade(&self.inner);
        super::supervisor::detach("blocked collection resync", async move {
            let Some(inner) = weak.upgrade() else { return };
            let socket = Socket { inner };
            if let Err(error) = socket.resync_app_state(&collections, false).await {
                tracing::error!(?error, "unexpected error in 'blocked collections resync'");
            }
        });
    }
    pub async fn blocked_app_state_collections(&self) -> Vec<String> {
        match self.inner.app_state_sync.get() {
            Some(sync) => sync.blocked_collections().await,
            None => vec![],
        }
    }
    /// Retry the blocked collections now, without publishing their actions.
    pub async fn retry_blocked_app_state(&self) -> Result<app_state::SyncResult, Error> {
        let sync = self.app_state_synchronizer().await?;
        let collections = sync.take_blocked_collections().await;
        self.sync_app_state(&collections).await
    }
    /// Send one collection IQ and read its reply, snapshots downloaded.
    pub async fn query_app_state_collections(
        &self,
        collections: &[app_state::CollectionRequest],
        options: media::DownloadOptions,
    ) -> Result<IndexMap<String, app_state::CollectionResponse>, Error> {
        let response = self
            .app_state_query(app_state::collection_query(collections))
            .await?;
        let client = self
            .inner
            .media_http
            .get_or_try_init(|| async { media::HttpClient::new() })
            .await?
            .clone();
        let downloader = app_state::BlobDownloader::from_http_with_host(
            client,
            options,
            self.media_host_source(),
        );
        Ok(app_state::extract_collections(&response, &downloader).await?)
    }
}

impl Socket {
    /// Upstream master #2438: `creds.update` with `nctSalt`.
    pub(crate) async fn save_nct_salt(
        &self,
        salt: Option<crate::auth::NctSalt>,
    ) -> Result<(), Error> {
        let (reply, response) = tokio::sync::oneshot::channel();
        self.inner
            .commands
            .send(super::Command::NctSalt {
                salt,
                only_if_absent: false,
                reply,
            })
            .await
            .map_err(|_| Error::Closed(428))?;
        response.await.map_err(|_| Error::Closed(428))?
    }
}
impl Socket {
    /// Upstream master #2438's `ensureNctSalt` (`chats.ts:1929`), started by
    /// `fetch_props` while AB prop 24941 is on: an account that synced with
    /// an older version dropped the salt, and the server doesn't send a
    /// change twice, so it is read once from a fresh `regular_high`
    /// snapshot. Only the salt is saved, empty when the account has none,
    /// which ends the lookups; it is not saved over one learned meanwhile.
    /// A missing key is asked of the phone, so the next connection can read
    /// it; a failure saves nothing, and the next connection tries again.
    pub(super) fn spawn_ensure_nct_salt(&self) {
        let connection = self.app_state_connection();
        let weak = std::sync::Arc::downgrade(&self.inner);
        super::supervisor::detach("NCT salt sync", async move {
            let Some(inner) = weak.upgrade() else { return };
            let socket = Socket { inner };
            match socket.ensure_nct_salt(connection).await {
                Ok(()) => {}
                Err(Error::AppState(app_state::Error::MissingKey(id))) => {
                    socket.request_missing_app_state_key(id);
                }
                Err(error) => tracing::error!(?error, "unexpected error in 'NCT salt sync'"),
            }
        });
    }
    async fn ensure_nct_salt(&self, connection: u64) -> Result<(), Error> {
        // The first sync of an account brings the salt itself.
        let absent = |credentials: &crate::auth::Credentials| {
            credentials.account_sync_counter > 0 && credentials.nct_salt.is_none()
        };
        if !absent(&super::load_credentials(self.inner.store.clone()).await?) {
            return Ok(());
        }
        let sync = self.app_state_synchronizer().await?;
        let _lock = sync.lock("regular_high").await;
        if super::load_credentials(self.inner.store.clone())
            .await?
            .nct_salt
            .is_some()
        {
            return Ok(());
        }
        let found = sync
            .read_nct_salt(&self.inner.app_state_options, &|| {
                self.app_state_connection_active(connection)
            })
            .await?;
        let app_state::SaltLookup::Found(salt) = found else {
            return Ok(());
        };
        tracing::debug!(found = !salt.is_empty(), "NCT salt lookup done");
        let (reply, response) = tokio::sync::oneshot::channel();
        self.inner
            .commands
            .send(super::Command::NctSalt {
                salt: Some(crate::auth::NctSalt(salt.to_vec())),
                only_if_absent: true,
                reply,
            })
            .await
            .map_err(|_| Error::Closed(428))?;
        response.await.map_err(|_| Error::Closed(428))?
    }
}
fn assignment_event(update: app_state::AssignmentUpdate) -> super::Event {
    match update {
        app_state::AssignmentUpdate::Agent(update) => super::Event::AgentUpdated(update),
        app_state::AssignmentUpdate::Chat(update) => super::Event::ChatAssignmentUpdated(update),
    }
}
