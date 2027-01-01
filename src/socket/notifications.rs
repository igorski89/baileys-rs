use super::{Command, Error, Event, Inner, Socket};
use crate::{
    auth,
    binary::BinaryNode,
    messages,
    notifications::{self, Effect},
    receipts,
};
use std::sync::Arc;

impl Socket {
    /// Dispatch a server_sync notification once. Disable automatic processing
    /// when dispatching raw Node events manually. ACK failure is warning-only,
    /// as in upstream's finally. As upstream 7.2.1, this returns once the
    /// resyncs are started, not finished, and their failures are only logged.
    pub async fn handle_app_state_notification(&self, node: &BinaryNode) -> Result<bool, Error> {
        if node.tag != "notification" || node.attrs.get("type").is_none_or(|t| t != "server_sync") {
            return Ok(false);
        }
        let result = {
            let _serial = self.inner.notification_lock.lock().await;
            self.process_app_state_notification(node).await
        };
        self.finish_app_state_notification(node, result).await
    }
    /// Dispatch a server_sync, group, picture, account-sync, device, encrypt,
    /// privacy-token, newsletter or MEX notification once.
    /// Returns false for other stanzas. The ACK is attempted after success or failure.
    pub async fn handle_notification(&self, node: &BinaryNode) -> Result<bool, Error> {
        let kind = node.attrs.get("type").map(String::as_str);
        if node.tag != "notification"
            || !(matches!(
                kind,
                Some(
                    "server_sync" | "devices" | "encrypt" | "privacy_token" | "newsletter" | "mex"
                )
            ) || notifications::is_supported(kind))
        {
            return Ok(false);
        }
        let result = {
            let _serial = self.inner.notification_lock.lock().await;
            self.process_notification(node).await
        };
        self.finish_app_state_notification(node, result).await
    }
    /// Upstream master #3298: our group key is replaced when members of a
    /// `w:gp2` notification left; a failure only logs.
    async fn rotate_group_keys_after_notification(&self, node: &BinaryNode) {
        if node.attrs.get("type").is_some_and(|t| t == "w:gp2")
            && let Some(group) = node.attrs.get("from")
        {
            for child in node.all_children() {
                if let Err(error) = self.rotate_group_key_after_change(group, child, node).await {
                    tracing::warn!(?error, "failed to replace our group sender key");
                }
            }
        }
    }
    /// One effect of a group, picture or account notification.
    async fn apply_notification_effect(&self, effect: Effect) -> Result<(), Error> {
        match effect {
            Effect::GroupCreated(group) => {
                let chat = group.chat();
                let id = chat.conversation.id.clone();
                self.inner.events.send(Event::ChatsUpserted(vec![chat]))?;
                // Upstream master #3524: settings that waited for the
                // group's chat follow it.
                self.inner
                    .events
                    .first_sync_chats(&[crate::first_sync::SeenChat {
                        id,
                        last_message_recv_timestamp: 0.0,
                        ephemeral_setting_timestamp: 0.0,
                    }])?;
                self.inner
                    .events
                    .send(Event::GroupsUpserted(vec![*group]))?;
            }
            Effect::Picture { id, removed } => {
                // Admission only checked the sender; the target can be another chat.
                if self.inner.should_ignore_jid.test(&id) {
                    return Ok(());
                }
                self.inner
                    .events
                    .send(Event::ContactsUpdated(vec![auth::Contact {
                        id,
                        img_url: Some(Some(if removed { "removed" } else { "changed" }.into())),
                        ..Default::default()
                    }]))?;
            }
            Effect::DisappearingMode { mode, refetch } => {
                if let Some(mode) = mode {
                    let (reply, response) = tokio::sync::oneshot::channel();
                    self.inner
                        .commands
                        .send(Command::DisappearingMode { mode, reply })
                        .await
                        .map_err(|_| Error::Closed(428))?;
                    if response.await.map_err(|_| Error::Closed(428))?? {
                        tracing::info!(
                            new_duration = mode.duration,
                            "updated account disappearing mode"
                        );
                    }
                }
                // Upstream v7.4.0 (#3397): only this action asks to read the
                // timer again; the ack doesn't wait for the answer.
                if refetch {
                    let socket = self.clone();
                    tokio::spawn(async move {
                        if let Err(error) = socket.fetch_default_disappearing_mode().await {
                            tracing::warn!(
                                ?error,
                                op = "account_sync.disappearing_mode",
                                "detached task failed"
                            );
                        }
                    });
                }
            }
            Effect::Notices(notices) => {
                self.inner.events.send(Event::AccountNotices(notices))?;
            }
            Effect::Contacts(contacts) => self.handle_contacts_notification(contacts).await?,
            Effect::Group(event) => {
                self.inner.events.send(Event::GroupEffects(vec![*event]))?;
            }
            Effect::Blocklist { jid, add } => {
                self.inner.events.send(Event::BlocklistUpdated {
                    blocklist: vec![jid],
                    add,
                })?;
            }
        }
        Ok(())
    }
    /// Upstream v7.4.0's `handleContactsNotification` (#3397,
    /// WAWebHandleContactNotification).
    async fn handle_contacts_notification(
        &self,
        contacts: crate::account_notifications::ContactsNotification,
    ) -> Result<(), Error> {
        use crate::account_notifications::ContactsNotification;
        match contacts {
            ContactsNotification::NumberChange(None) => {
                tracing::warn!("ignoring a number change without two phone numbers");
            }
            ContactsNotification::NumberChange(Some(change)) => {
                let change = crate::account_notifications::number_change(
                    &self.inner.number_changes,
                    change,
                    |jid| self.inner.should_ignore_jid.test(jid),
                    |pairs| self.learn_lid_mappings(pairs),
                )
                .await;
                if let Some(change) = change {
                    self.inner
                        .events
                        .send(Event::ContactsNumberChanged(change))?;
                }
            }
            ContactsNotification::Updated(id) => {
                // WA Web fetches the picture and About again.
                if !self.inner.should_ignore_jid.test(&id) {
                    self.inner
                        .events
                        .send(Event::ContactsUpdated(vec![auth::Contact {
                            id,
                            img_url: Some(Some("changed".into())),
                            ..Default::default()
                        }]))?;
                }
            }
            ContactsNotification::SyncRequest { after } => {
                self.inner
                    .events
                    .send(Event::ContactsSyncRequested { after })?;
            }
            ContactsNotification::None => {}
        }
        Ok(())
    }
    /// Upstream v7.4.0's `handleLidChangeNotification` (#3397,
    /// WAWebMexLidChangeNotificationHandler): no session or phone number
    /// moves over.
    pub(super) fn handle_lid_change(
        &self,
        change: Option<crate::account_notifications::LidChange>,
        timestamp: Option<&str>,
    ) -> Result<(), Error> {
        let change = crate::account_notifications::lid_change(
            &mut self
                .inner
                .lid_changes
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            change,
            timestamp,
            |jid| self.inner.should_ignore_jid.test(jid),
        );
        let Some(change) = change else {
            return Ok(());
        };
        self.inner.events.send(Event::ContactsLidChanged(change))?;
        Ok(())
    }
    /// Upstream v7.4.0's `processGroupNotification` (#3395): the pairs of
    /// every action first, then our key replaced where members left, then
    /// each action's usernames, events and stub messages in order. An action
    /// that could not be read is logged and its siblings still run.
    async fn apply_group_notification(
        &self,
        node: &BinaryNode,
        steps: Vec<notifications::Step>,
    ) -> Result<(), Error> {
        use notifications::Step;
        let mut steps = steps.into_iter().peekable();
        if let Some(Step::Pairs(_)) = steps.peek()
            && let Some(Step::Pairs(pairs)) = steps.next()
        {
            self.learn_lid_mappings_or_warn(pairs, "group notification")
                .await;
        }
        self.rotate_group_keys_after_notification(node).await;
        for step in steps {
            match step {
                Step::Pairs(pairs) => {
                    self.learn_lid_mappings_or_warn(pairs, "group notification")
                        .await
                }
                Step::Usernames(usernames) => self.learn_usernames(usernames),
                Step::Effect(Effect::Group(event)) => {
                    use crate::messages::group_effects::GroupEvent;
                    let event = match *event {
                        GroupEvent::Dirty(ids) => {
                            let ids: Vec<_> = ids
                                .into_iter()
                                .filter(|id| !self.inner.should_ignore_jid.test(id))
                                .collect();
                            if ids.is_empty() {
                                continue;
                            }
                            GroupEvent::Dirty(ids)
                        }
                        event => event,
                    };
                    self.inner.events.send(Event::GroupEffects(vec![event]))?;
                }
                Step::Effect(effect) => self.apply_notification_effect(effect).await?,
                Step::Message(stub) => {
                    self.learn_usernames(stub.key_usernames);
                    let key = stub.message.key.clone().unwrap_or_default();
                    let author = key
                        .participant
                        .clone()
                        .or_else(|| key.remote_jid.clone())
                        .unwrap_or_default();
                    let envelope = messages::Envelope {
                        message: stub.message,
                        // Upstream v7.4.0 keeps the runtime key of a group stub.
                        key_metadata: stub.key_metadata,
                        category: None,
                        retry_count: None,
                        sender: author.clone(),
                        author,
                        protobuf: true,
                        status: Default::default(),
                    };
                    if let Err(error) = self
                        .upsert_message(&envelope, messages::own::UpsertKind::Append)
                        .await
                    {
                        tracing::warn!(?error, "failed to process group action");
                    }
                }
                Step::Failed { tag, error } => {
                    tracing::warn!(tag, error, "failed to process group action");
                }
            }
        }
        Ok(())
    }
    async fn process_notification(&self, node: &BinaryNode) -> Result<(), Error> {
        if node.attrs.get("type").is_some_and(|t| t == "server_sync") {
            return self.process_app_state_notification(node).await;
        }
        if node.attrs.get("type").is_some_and(|t| t == "devices") {
            // Upstream logs device-list failures without failing the notification.
            if let Err(error) = self.process_devices_notification(node).await {
                tracing::error!(?error, "failed to handle devices notification");
            }
            return Ok(());
        }
        if node.attrs.get("type").is_some_and(|t| t == "encrypt") {
            return self.process_encrypt_notification(node).await.map(|_| ());
        }
        if node.attrs.get("type").is_some_and(|t| t == "privacy_token") {
            return self.process_privacy_token_notification(node).await;
        }
        match node.attrs.get("type").map(String::as_str) {
            Some("newsletter") => {
                return self
                    .apply_newsletter_effects(crate::newsletters::notification(node))
                    .await;
            }
            Some("mex") => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0.0, |elapsed| elapsed.as_millis() as f64);
                return self
                    .apply_newsletter_effects(crate::newsletters::mex_notification(node, now)?)
                    .await;
            }
            _ => {}
        }
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let me = credentials.me_id().map_err(Error::Auth)?.to_owned();
        let me_lid = credentials.me.as_ref().and_then(|me| me.lid.clone());
        let parsed = match notifications::process(node, &me, me_lid.as_deref()) {
            Ok(parsed) => parsed,
            Err(error) => {
                // Upstream master #3298 replaces the key per child before it
                // handles one, so a malformed notification still does.
                self.rotate_group_keys_after_notification(node).await;
                return Err(error.into());
            }
        };
        if node.attrs.get("type").is_some_and(|t| t == "w:gp2") {
            return self.apply_group_notification(node, parsed.steps).await;
        }
        for usernames in parsed.usernames {
            self.learn_usernames(usernames);
        }
        self.learn_lid_mappings_or_warn(parsed.lid_mappings, "group notification")
            .await;
        // Upstream master #3298: after the pairs are learned, our group key
        // is replaced when members left.
        self.rotate_group_keys_after_notification(node).await;
        for effect in parsed.effects {
            self.apply_notification_effect(effect).await?;
        }
        self.learn_usernames(parsed.key_usernames);
        if let Some(message) = parsed.message {
            let key = message.key.clone().unwrap_or_default();
            let author = key
                .participant
                .clone()
                .or_else(|| key.remote_jid.clone())
                .unwrap_or_default();
            let envelope = messages::Envelope {
                message,
                // Upstream builds the message with WebMessageInfo.fromObject,
                // which drops the runtime key properties.
                key_metadata: Default::default(),
                category: None,
                retry_count: None,
                sender: author.clone(),
                author,
                protobuf: true,
                status: Default::default(),
            };
            self.upsert_message(&envelope, messages::own::UpsertKind::Append)
                .await?;
        }
        Ok(())
    }
    /// Server pre-key-low notices upload more keys; peer notices refresh a changed identity.
    async fn process_encrypt_notification(
        &self,
        node: &BinaryNode,
    ) -> Result<Option<IdentityChange>, Error> {
        if node
            .attrs
            .get("from")
            .is_none_or(|s| s != crate::jid::S_WHATSAPP_NET)
        {
            let result = self.handle_identity_change(node).await?;
            if result == IdentityChange::NoIdentityNode {
                tracing::info!(id = ?node.attrs.get("id"), "unknown encrypt notification");
            }
            return Ok(Some(result));
        }
        let id = node.attrs.get("id").filter(|s| !s.is_empty()).cloned();
        if let Some(id) = &id
            && self
                .inner
                .prekey_low
                .lock()
                .map_err(|_| Error::Task)?
                .contains(id)
        {
            return Ok(None);
        }
        // Upstream 7.2.0 (#3011): nothing to do without a <count>.
        let Some(count) = node.child("count") else {
            tracing::debug!(?id, "encrypt notification without a count");
            return Ok(None);
        };
        // Upstream master #3450: while the last upload waits for its pause,
        // the keys are checked when it ends instead.
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let wait = crate::prekeys::upload_wait(
            credentials.pending_pre_key_upload.as_ref(),
            crate::prekeys::now_seconds(),
        );
        if wait > 0 {
            tracing::debug!(
                count = ?count.attrs.get("value"),
                wait,
                "recv pre-key count, but the last upload got no confirmation yet"
            );
            return Ok(None);
        }
        // As WhatsApp Web (upstream 7.2.0, #3012): any <count> uploads a full
        // batch, because the server decides when the pool is low. It runs on its
        // own, so this notification's ack and the next ones don't wait for it.
        tracing::debug!(
            count = ?count.attrs.get("value"),
            "recv pre-key count, uploading pre-keys"
        );
        let guard = id.map(|id| {
            if let Ok(mut set) = self.inner.prekey_low.lock() {
                set.insert(id.clone());
            }
            PreKeyLow {
                inner: self.inner.clone(),
                id,
            }
        });
        let socket = self.clone();
        super::supervisor::detach("pre-key upload", async move {
            let _guard = guard;
            if let Err(error) = socket
                .upload_pre_keys(crate::defaults::INITIAL_PREKEY_COUNT)
                .await
            {
                tracing::warn!(?error, "failed to upload pre-keys");
            }
        });
        Ok(None)
    }
    /// Generate and upload one-time pre-keys, waiting for an upload already in progress.
    pub async fn upload_pre_keys(&self, count: u32) -> Result<(), Error> {
        let (reply, response) = tokio::sync::oneshot::channel();
        self.inner
            .commands
            .send(Command::UploadPreKeys { count, reply })
            .await
            .map_err(|_| Error::Closed(428))?;
        response.await.map_err(|_| Error::Closed(428))?
    }
    /// Upstream master's `digestKeyBundle` (#3397): compare the keys the
    /// server holds for this device with ours, and when they differ twice,
    /// upload a batch of new ones (at most once in 6 hours). A reply without
    /// a digest is an error and uploads nothing; a 404 (no record of this
    /// device) uploads at once. It resolves after the repair's upload.
    pub async fn digest_key_bundle(&self) -> Result<(), Error> {
        let (reply, response) = tokio::sync::oneshot::channel();
        self.inner
            .commands
            .send(Command::DigestKeyBundle { reply })
            .await
            .map_err(|_| Error::Closed(428))?;
        response.await.map_err(|_| Error::Closed(428))?
    }
    /// Replace the signed pre-key on the server with a new one under the next
    /// key ID, then store it in the credentials.
    pub async fn rotate_signed_pre_key(&self) -> Result<(), Error> {
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let key = crate::crypto::signed_key_pair(
            &credentials.signed_identity_key,
            credentials.signed_pre_key.key_id + 1,
        )?;
        self.query(crate::signal::wire::rotate_signed_pre_key(&key), None)
            .await?;
        let (reply, response) = tokio::sync::oneshot::channel();
        self.inner
            .commands
            .send(Command::SignedPreKey {
                key: Box::new(key),
                reply,
            })
            .await
            .map_err(|_| Error::Closed(428))?;
        response.await.map_err(|_| Error::Closed(428))?
    }
    /// Refresh the session of a contact whose primary-device identity changed.
    pub async fn handle_identity_change(&self, node: &BinaryNode) -> Result<IdentityChange, Error> {
        let Some(from) = node.attrs.get("from").filter(|s| !s.is_empty()).cloned() else {
            return Ok(IdentityChange::InvalidNotification);
        };
        if node.child("identity").is_none() {
            return Ok(IdentityChange::NoIdentityNode);
        }
        tracing::info!(jid = %from, "identity changed");
        if let Some(device) = crate::jid::Jid::parse(&from)
            .and_then(|jid| jid.device)
            .filter(|device| *device != 0)
        {
            return Ok(IdentityChange::SkippedCompanionDevice(device));
        }
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        if let Some(me) = &credentials.me
            && crate::notifications::is_self_primary_identity(
                &from,
                Some(me.id.as_str()),
                me.lid.as_deref(),
            )
        {
            tracing::info!(jid = %from, "self primary identity changed");
            return Ok(IdentityChange::SkippedSelfPrimary);
        }
        {
            let mut debounce = self
                .inner
                .identity_debounce
                .lock()
                .map_err(|_| Error::Task)?;
            let now = tokio::time::Instant::now();
            debounce.retain(|_, expires| *expires > now);
            if debounce.contains_key(&from) {
                return Ok(IdentityChange::Debounced);
            }
            debounce.insert(from.clone(), now + IDENTITY_DEBOUNCE);
        }
        let mut jids = vec![from.clone()];
        if let Some(lid) = node.attrs.get("lid").filter(|l| !l.is_empty()) {
            jids.push(lid.clone());
        }
        self.clear_device_record_for_identity_change(&jids, node)
            .await;
        let repository = self.inner.decryptor.direct.clone();
        let jid = from.clone();
        // Validation errors mean no usable session, as upstream's catch reports.
        let exists = tokio::task::spawn_blocking(move || repository.validate_session(&jid))
            .await
            .map_err(|_| Error::Task)?
            .unwrap_or(false);
        if !exists {
            return Ok(IdentityChange::SkippedNoSession);
        }
        if node.attrs.get("offline").is_some_and(|s| !s.is_empty()) {
            return Ok(IdentityChange::SkippedOffline);
        }
        // Token re-issuance runs alongside the session refresh, not after it.
        let socket = self.clone();
        let peer = from.clone();
        super::supervisor::detach("privacy token reissue", async move {
            if let Err(error) = socket.reissue_privacy_token(&peer).await {
                tracing::debug!(?error, "failed to re-issue tctoken after identity change");
            }
        });
        Ok(match self.assert_sessions(&[from], true).await {
            Ok(_) => {
                // Upstream master #3298: a message sent before the refresh
                // gave the new key to the old session, so those groups need
                // another one.
                self.rotate_group_keys_for_user(&jids, None).await;
                IdentityChange::SessionRefreshed
            }
            Err(error) => {
                tracing::warn!(?error, "failed to assert sessions after identity change");
                IdentityChange::SessionRefreshFailed
            }
        })
    }
    /// Upstream master #3298 (WAWebIdentityChangeApi.clearDeviceRecordForIdentityChange):
    /// a new identity removes the user's companions. Offline, their sessions
    /// go (the next send fetches the new identity's); online, their cached
    /// devices. Either way our key goes from the groups where they hold it.
    async fn clear_device_record_for_identity_change(&self, jids: &[String], node: &BinaryNode) {
        let offline = node.attrs.get("offline").is_some_and(|s| !s.is_empty());
        if offline {
            let repository = self.inner.decryptor.direct.clone();
            let owned = jids.to_vec();
            match tokio::task::spawn_blocking(move || repository.delete_sessions(&owned)).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(
                    ?error,
                    "failed to delete the sessions of a changed identity"
                ),
                Err(_) => tracing::warn!("failed to delete the sessions of a changed identity"),
            }
        } else {
            let users = self.group_key_users(jids).await;
            let _serial = self.inner.devices_lock.lock().await;
            for user in &users {
                if let Some(jid) = crate::jid::Jid::parse(user)
                    && let Err(error) = self
                        .inner
                        .devices
                        .invalidate_users(&[crate::devices::cache_key(&jid.user, &jid.server)])
                        .await
                {
                    tracing::warn!(
                        ?error,
                        "failed to drop the cached devices of a changed identity"
                    );
                }
            }
        }
        self.rotate_group_keys_for_user(jids, offline.then_some(0))
            .await;
    }
    fn privacy_repository(&self) -> crate::privacy::Repository {
        crate::privacy::Repository::with_mappings(
            self.inner.store.clone(),
            self.inner.decryptor.direct.lid_mapping().clone(),
        )
    }
    async fn reissue_privacy_token(&self, from: &str) -> Result<(), Error> {
        let normalized = crate::jid::normalized_user(from);
        let repo = self.privacy_repository();
        let to_lid = self.server_props()?.lid_trusted_token_issue_to_lid;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| Error::Config)?
            .as_secs();
        let lookup = repo.clone();
        let Some((storage, sender, issuance)) = tokio::task::spawn_blocking(move || {
            let storage = lookup.storage_jid(&normalized)?;
            let Some(sender) = lookup.sender_timestamp(&storage)? else {
                return Ok(None);
            };
            if crate::privacy::is_expired(Some(&auth::TokenTimestamp::Number(sender.into())), now) {
                return Ok(None);
            }
            let issuance = lookup.issuance_jid(&normalized, to_lid)?;
            Ok::<_, Error>(Some((storage, sender, issuance)))
        })
        .await
        .map_err(|_| Error::Task)??
        else {
            return Ok(());
        };
        let result = self.issue_privacy_tokens(&[issuance], Some(sender)).await?;
        tokio::task::spawn_blocking(move || repo.store_from_iq(&result, &storage))
            .await
            .map_err(|_| Error::Task)??;
        Ok(())
    }
    async fn process_privacy_token_notification(&self, node: &BinaryNode) -> Result<(), Error> {
        if node.child("tokens").is_none() {
            return Ok(());
        }
        let from = node
            .attrs
            .get("from")
            .map(|s| crate::jid::normalized_user(s))
            .unwrap_or_default();
        // The sender_lid attribute supplies the storage LID directly when present.
        let sender_lid = node
            .attrs
            .get("sender_lid")
            .map(|s| crate::jid::normalized_user(s))
            .filter(|s| s.ends_with("@lid"));
        let repo = self.privacy_repository();
        let node = node.clone();
        tokio::task::spawn_blocking(move || {
            let fallback = match sender_lid {
                Some(lid) => lid,
                None => repo.storage_jid(&from)?,
            };
            repo.store_from_iq(&node, &fallback)
        })
        .await
        .map_err(|_| Error::Task)??;
        Ok(())
    }
    async fn process_devices_notification(&self, node: &BinaryNode) -> Result<(), Error> {
        // Upstream master #3284 (WAWebHandleDeviceNotification): the pair from
        // the notification's `lid`, and for each device of the sender it names,
        // so that device's session moves even when nothing else lists it.
        if let Some(from) = node.attrs.get("from") {
            let from = crate::jid::normalized_user(from);
            let lid = node.attrs.get("lid").map(String::as_str);
            let mut pairs = vec![];
            super::lid_pair(&mut pairs, Some(&from), lid);
            for device in node
                .all_children()
                .first()
                .into_iter()
                .flat_map(|child| child.children("device"))
            {
                if let Some(jid) = device.attrs.get("jid")
                    && crate::jid::are_same_user(jid, &from)
                {
                    super::lid_pair(&mut pairs, Some(jid), lid);
                }
            }
            self.learn_lid_mappings_or_warn(pairs, "devices notification")
                .await;
        }
        if let Some(child) = node.all_children().first()
            && let Some(from) = node.attrs.get("from")
            && let Ok(credentials) = super::load_credentials(self.inner.store.clone()).await
            && let Some(me) = &credentials.me
            && (crate::jid::are_same_user(from, &me.id)
                || me
                    .lid
                    .as_deref()
                    .is_some_and(|lid| crate::jid::are_same_user(from, lid)))
        {
            let device_jids: Vec<_> = child
                .children("device")
                .filter_map(|d| d.attrs.get("jid"))
                .collect();
            tracing::info!(?device_jids, "got my own devices");
        }
        // Upstream master #3483: an `<update>` without devices says only
        // whose list changed. WhatsApp Web looks it up at once; here the
        // cached lists are dropped (never the stored rows), and the next
        // message looks them up.
        if let Some(child) = node.all_children().first()
            && child.tag == "update"
            && child.children("device").next().is_none()
            && let Some(from) = node.attrs.get("from")
        {
            let mut users = vec![];
            for jid in [
                Some(from.as_str()),
                node.attrs.get("lid").map(String::as_str),
            ]
            .into_iter()
            .flatten()
            {
                let user = crate::jid::normalized_user(jid);
                if user.is_empty() || users.contains(&user) {
                    continue;
                }
                let mapping = self.inner.decryptor.direct.lid_mapping().clone();
                let lookup = user.clone();
                let alternate =
                    tokio::task::spawn_blocking(move || match crate::jid::Jid::parse(&lookup) {
                        Some(j) if j.is_lid_user() || j.is_hosted_lid_user() => {
                            mapping.get_pn_for_lid(&lookup)
                        }
                        Some(j) if j.is_pn_user() => mapping.get_lid_for_pn(&lookup),
                        _ => Ok(None),
                    })
                    .await
                    .map_err(|_| Error::Task)?
                    .unwrap_or_else(|error| {
                        tracing::warn!(?error, jid = %user, "failed to map a device list owner");
                        None
                    });
                users.push(user);
                if let Some(alternate) = alternate.map(|a| crate::jid::normalized_user(&a))
                    && !users.contains(&alternate)
                {
                    users.push(alternate);
                }
            }
            let _serial = self.inner.devices_lock.lock().await;
            for user in &users {
                if let Some(jid) = crate::jid::Jid::parse(user) {
                    self.inner
                        .devices
                        .invalidate_users(&[crate::devices::cache_key(&jid.user, &jid.server)])
                        .await?;
                }
            }
            if let Some(hash) = child.attrs.get("hash").filter(|h| !h.is_empty()) {
                self.inner.devices.invalidate_hash(hash).await?;
            }
            tracing::debug!(%from, "device list updated, dropped the cached devices");
            return Ok(());
        }
        let Some(list) = crate::devices::parse_notification(node) else {
            return Ok(());
        };
        let result = self.apply_device_list_change(&list, node).await;
        // Upstream master #3298: also when the device cache fails, our group
        // key is replaced where a removed device holds it.
        if list.change == crate::devices::Change::Remove {
            let from = node
                .attrs
                .get("from")
                .map(|f| crate::jid::normalized_user(f));
            let lid = node.attrs.get("lid").filter(|l| !l.is_empty());
            for entries in list.users.values() {
                for (raw, _) in entries {
                    let is_sender = from
                        .as_deref()
                        .is_some_and(|f| crate::jid::are_same_user(raw, f));
                    let mut jids = vec![raw.clone()];
                    if is_sender && let Some(lid) = lid {
                        jids.push(lid.clone());
                    }
                    let device = crate::jid::Jid::parse(raw)
                        .and_then(|j| j.device)
                        .unwrap_or(0);
                    self.rotate_group_keys_for_user(&jids, Some(device)).await;
                }
            }
        }
        result
    }
    /// The key ([`crate::devices::cache_key`]) of the same user's other
    /// device list, if the pair is known; the notification's own PN `from`
    /// and `lid` go first (upstream v7.4.0's `getOtherKey`, 7118f99cd5).
    async fn other_device_list(&self, key: &str, node: &BinaryNode) -> Option<String> {
        // Upstream tests the keys, so a hosted or `c.us` sender counts as its
        // account.
        let list_key = |jid: Option<&String>| {
            let key = jid
                .and_then(|j| crate::jid::Jid::parse(j))
                .map(|j| crate::devices::cache_key(&j.user, &j.server))?;
            let parsed = crate::jid::Jid::parse(&key)?;
            Some((key, parsed))
        };
        if let (Some((sender, s)), Some((lid, l))) = (
            list_key(node.attrs.get("from")),
            list_key(node.attrs.get("lid")),
        ) && s.is_pn_user()
            && l.is_lid_user()
        {
            if key == sender {
                return Some(lid);
            }
            if key == lid {
                return Some(sender);
            }
        }
        self.group_key_users(&[key.to_owned()])
            .await
            .into_iter()
            .filter_map(|user| list_key(Some(&user)).map(|(key, _)| key))
            .find(|user| user != key)
    }
    async fn apply_device_list_change(
        &self,
        list: &crate::devices::ListChange,
        node: &BinaryNode,
    ) -> Result<(), Error> {
        let _serial = self.inner.devices_lock.lock().await;
        // First, for every device named (upstream v7.4.0).
        if list.change == crate::devices::Change::Remove {
            let repository = self.inner.decryptor.direct.clone();
            let jids: Vec<_> = list
                .users
                .values()
                .flatten()
                .map(|(raw, _)| raw.clone())
                .collect();
            tokio::task::spawn_blocking(move || repository.delete_sessions(&jids))
                .await
                .map_err(|_| Error::Task)??;
        }
        // Upstream v7.4.0 (7118f99cd5, WAWebHandleDeviceNotification): a
        // user's devices are cached under their phone number and their LID,
        // but a notification can name only one; both lists change, each
        // device once, and a hosted device stays hosted.
        let mut by_user = indexmap::IndexMap::<String, Vec<crate::jid::Jid>>::new();
        let include = |by_user: &mut indexmap::IndexMap<String, Vec<crate::jid::Jid>>,
                       key: &str,
                       device: crate::jid::Jid| {
            let entries = by_user.entry(key.to_owned()).or_default();
            if !entries.iter().any(|d| d.device == device.device) {
                entries.push(device);
            }
        };
        for (key, entries) in &list.users {
            for (_, jid) in entries {
                include(&mut by_user, key, jid.clone());
            }
        }
        for (key, entries) in by_user.clone() {
            let Some(other) = self.other_device_list(&key, node).await else {
                continue;
            };
            let Some(other_jid) = crate::jid::Jid::parse(&other) else {
                continue;
            };
            let hosted = if other_jid.server == "lid" {
                "hosted.lid"
            } else {
                "hosted"
            };
            for entry in entries {
                let server = if entry.server == "hosted" || entry.server == "hosted.lid" {
                    hosted
                } else {
                    other_jid.server.as_str()
                };
                if let Some(device) = crate::jid::Jid::parse(&crate::jid::encode(
                    &other_jid.user,
                    server,
                    entry.device,
                    None,
                )) {
                    include(&mut by_user, &other, device);
                }
            }
        }
        self.inner
            .devices
            .lookups()
            .mark_changed(by_user.keys().map(String::as_str));
        for (user, devices) in &by_user {
            self.inner
                .devices
                .apply_change(user, list.change, devices)
                .await?;
        }
        Ok(())
    }
    /// Upstream 7.2.1 (#3019), as WA Web: every listed collection is resynced
    /// on its own task and the notification is acked at once, so a slow
    /// download holds neither the ack nor the notification queue. 7.0.2
    /// resynced only the first collection, before the ack.
    async fn process_app_state_notification(&self, node: &BinaryNode) -> Result<(), Error> {
        for name in notifications::server_sync_collections(node) {
            let socket = self.clone();
            super::supervisor::detach("app state resync", async move {
                if let Err(error) = socket
                    .resync_app_state(std::slice::from_ref(&name), false)
                    .await
                {
                    tracing::warn!(?error, collection = name, "server_sync resync failed");
                }
            });
        }
        Ok(())
    }
    async fn finish_app_state_notification(
        &self,
        node: &BinaryNode,
        result: Result<(), Error>,
    ) -> Result<bool, Error> {
        if let Err(error) = self
            .send_node(receipts::acknowledgement(node, None, None))
            .await
        {
            tracing::error!(?error, "failed to ack notification");
        }
        result?;
        Ok(true)
    }
}
const IDENTITY_DEBOUNCE: std::time::Duration = std::time::Duration::from_secs(5);
/// Outcome of an identity-change notification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityChange {
    NoIdentityNode,
    InvalidNotification,
    SkippedCompanionDevice(u16),
    SkippedSelfPrimary,
    Debounced,
    SkippedOffline,
    SkippedNoSession,
    SessionRefreshed,
    SessionRefreshFailed,
}
// Clears the in-flight pre-key-low stanza when the upload ends or is cancelled.
struct PreKeyLow {
    inner: Arc<Inner>,
    id: String,
}
impl Drop for PreKeyLow {
    fn drop(&mut self) {
        if let Ok(mut set) = self.inner.prekey_low.lock() {
            set.remove(&self.id);
        }
    }
}
pub(super) fn spawn_worker(
    inner: &Arc<Inner>,
    mut receiver: super::queue::Receiver<super::dispatch::OnlineNode>,
) {
    let weak = Arc::downgrade(inner);
    let commands = super::supervisor::commands(inner);
    super::supervisor::spawn(commands.clone(), "notification", async move {
        while let Some(online) = receiver.recv().await {
            let super::dispatch::OnlineNode { node, scope, .. } = online;
            let Some(inner) = weak.upgrade() else { break };
            // Acquire in arrival order, but release before ACK completion so
            // queued processing can continue as in upstream's finally block.
            let guard = inner.notification_lock.clone().lock_owned().await;
            super::supervisor::spawn(commands.clone(), "notification", async move {
                let _scope = scope;
                let socket = Socket { inner };
                let result = socket.process_notification(&node).await;
                drop(guard);
                if let Err(error) = socket.finish_app_state_notification(&node, result).await {
                    tracing::error!(?error, "unexpected error in 'handling notification'");
                }
            });
        }
    });
}
