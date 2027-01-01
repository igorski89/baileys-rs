use super::{Command, Error, Event, Socket};
use crate::{
    messages::{self, own},
    proto, relay,
};
use prost::Message as _;
use tokio::sync::oneshot;
impl Socket {
    pub(super) async fn process_phone_protocol(
        &self,
        message: &proto::WebMessageInfo,
        history_eligible: bool,
    ) -> Result<(), Error> {
        let Some(protocol) =
            relay::normalize(message.message.as_ref()).and_then(|m| m.protocol_message.as_deref())
        else {
            return Ok(());
        };
        use proto::message::protocol_message::Type;
        let kind = protocol.r#type.and_then(|t| Type::try_from(t).ok());
        // These operations are only accepted from another device on our account.
        if message.key.as_ref().and_then(|k| k.from_me) != Some(true) {
            if matches!(
                kind,
                Some(
                    Type::HistorySyncNotification
                        | Type::AppStateSyncKeyShare
                        | Type::LidMigrationMappingSync
                        | Type::PeerDataOperationRequestResponseMessage
                )
            ) {
                let key = message.key.as_ref();
                tracing::warn!(
                    msg_id = ?key.and_then(|k| k.id.as_deref()),
                    "type" = ?protocol.r#type,
                    from = ?key.and_then(|k| {
                        k.participant
                            .as_deref()
                            .filter(|p| !p.is_empty())
                            .or(k.remote_jid.as_deref())
                    }),
                    "dropping spoofed self-only protocolMessage from non-self origin"
                );
            }
            return Ok(());
        }
        match kind {
            Some(Type::HistorySyncNotification) => {
                let Some(notification) = protocol.history_sync_notification.clone() else {
                    return Ok(());
                };
                tracing::info!(
                    sync_type = ?notification.sync_type,
                    chunk_order = ?notification.chunk_order,
                    progress = ?notification.progress,
                    file_length = ?notification.file_length,
                    direct_path = notification.direct_path.is_some(),
                    inline_payload = ?notification
                        .initial_hist_bootstrap_inline_payload
                        .as_ref()
                        .map(Vec::len),
                    oldest_msg_in_chunk = ?notification.oldest_msg_in_chunk_timestamp_sec,
                    peer_data_request_session_id = ?notification.peer_data_request_session_id,
                    message_access_status = ?notification.message_access_status,
                    process = history_eligible,
                    id = ?message.key.as_ref().and_then(|k| k.id.as_deref()),
                    "got history notification"
                );
                crate::metrics::count(
                    "baileys_history_notifications_total",
                    &[
                        (
                            "sync_type",
                            crate::metrics::history_sync_type(notification.sync_type),
                        ),
                        ("processed", if history_eligible { "true" } else { "false" }),
                    ],
                );
                if !history_eligible {
                    return Ok(());
                }
                let demand = matches!(
                    notification.sync_type,
                    Some(6 | crate::history::RECENT_CONVERSATIONS_ON_DEMAND)
                );
                // Upstream master #3268: only conversation chunks (initial
                // bootstrap, full, recent) are recorded and can be the latest.
                let conversation = matches!(notification.sync_type, Some(0 | 2 | 3));
                let downloader = self
                    .inner
                    .history_downloader
                    .get_or_try_init(|| async {
                        let client = self
                            .inner
                            .media_http
                            .get_or_try_init(|| async { crate::media::HttpClient::new() })
                            .await?
                            .clone();
                        Ok::<_, Error>(crate::history::Downloader::from_http_with_host(
                            client,
                            Default::default(),
                            self.media_host_source(),
                        ))
                    })
                    .await?;
                // Upstream master #3604: set for a chunk whose notification
                // is kept until it is finished.
                let chunk = self.history_chunk(message);
                let chunk_order = notification.chunk_order;
                let peer_data_request_session_id =
                    notification.peer_data_request_session_id.clone();
                let sync_type = notification.sync_type;
                let state = self.inner.state.clone();
                let (data, raw) = match downloader
                    .download_and_process_retrying(
                        notification,
                        self.inner.emit_history_payloads,
                        || matches!(*state.borrow(), super::ConnectionState::Open),
                    )
                    .await
                {
                    Ok(done) => done,
                    Err(failed) => {
                        let (error, failure) = *failed;
                        self.assert_history_active(chunk.as_ref())?;
                        let _ = self
                            .inner
                            .events
                            .send(Event::MessagingHistoryError(failure));
                        return Err(error.into());
                    }
                };
                if let Some(bytes) = raw {
                    let _ = self.inner.events.send(Event::HistorySyncPayload(
                        crate::history::Payload {
                            message_id: message.key.as_ref().and_then(|k| k.id.clone()),
                            sync_type,
                            chunk_order,
                            peer_data_request_session_id: peer_data_request_session_id.clone(),
                            bytes,
                        },
                    ));
                }
                self.assert_history_active(chunk.as_ref())?;
                // Upstream master #2438: a chunk's salt is saved as it is read.
                let mut data = data;
                // A failed save is logged: upstream's emit can't fail the chunk.
                if let Some(salt) = data.nct_salt.take()
                    && let Err(error) = self.save_nct_salt(Some(salt)).await
                {
                    tracing::warn!(?error, "failed to save the history NCT salt");
                }
                let repository = self.inner.decryptor.direct.clone();
                let mappings = data.lid_pn_mappings.clone();
                let chats = data.chats.clone();
                let store = self.inner.store.clone();
                let secrets = crate::messages::secrets::Store::new(store.clone());
                let me = super::load_credentials(store.clone())
                    .await
                    .ok()
                    .and_then(|c| c.me.as_ref().map(|me| me.id.clone()));
                let data = tokio::task::spawn_blocking(move || {
                    if !mappings.is_empty()
                        && let Err(error) =
                            repository.lid_mapping().store_mappings_silently(&mappings)
                    {
                        tracing::warn!(?error, "failed to store history PN-LID mappings");
                    }
                    let privacy = crate::privacy::Repository::with_mappings(
                        store,
                        repository.lid_mapping().clone(),
                    );
                    privacy.store_from_history(&chats)?;
                    // Upstream 7.3.1: the secrets of synced messages, before
                    // the event; written 500 at a time, failures only logged.
                    secrets.remember_messages(&data.messages, me.as_deref());
                    Ok::<_, crate::signal::Error>(data)
                })
                .await
                .map_err(|_| Error::Task)??;
                // Upstream master #3268: decided after the chunk was processed,
                // with the record, so a chunk that failed can't take the flag or
                // record itself.
                self.assert_history_active(chunk.as_ref())?;
                let latest = if demand {
                    None
                } else if chunk.is_some() {
                    // Upstream master #3604: the chunk is recorded once it is
                    // finished, so the first one reported takes the flag.
                    Some(
                        conversation
                            && super::load_credentials(self.inner.store.clone())
                                .await?
                                .processed_history_messages
                                .is_empty()
                            && !self.history_has_reported(),
                    )
                } else if conversation {
                    let (reply, response) = oneshot::channel();
                    self.inner
                        .commands
                        .send(Command::RecordHistory {
                            key: message.key.clone(),
                            timestamp: message.message_timestamp,
                            reply,
                        })
                        .await
                        .map_err(|_| Error::Closed(428))?;
                    Some(response.await.map_err(|_| Error::Closed(428))??)
                } else {
                    Some(false)
                };
                // Upstream master #3524: the chats of this part, for the
                // first-sync settings that wait for them.
                let seen = data
                    .chats
                    .iter()
                    .map(|chat| crate::first_sync::SeenChat {
                        id: chat.conversation.id.clone(),
                        last_message_recv_timestamp: chat
                            .last_message_recv_timestamp
                            .unwrap_or(0.0),
                        ephemeral_setting_timestamp: chat
                            .conversation
                            .ephemeral_setting_timestamp
                            .unwrap_or(0)
                            as f64,
                    })
                    .collect::<Vec<_>>();
                let _ = self
                    .inner
                    .events
                    .send(Event::MessagingHistorySet(crate::history::Set {
                        data,
                        is_latest: latest,
                        chunk_order,
                        peer_data_request_session_id,
                        buffered: false,
                        group_history: false,
                    }));
                self.history_reported(message, chunk.as_ref(), conversation);
                let _ = self.inner.events.first_sync_chats(&seen);
            }
            Some(Type::AppStateSyncKeyShare) => {
                let keys = protocol
                    .app_state_sync_key_share
                    .as_ref()
                    .ok_or(messages::Error::Envelope("missing app-state key share"))?
                    .keys
                    .clone();
                if keys.is_empty() {
                    tracing::info!(
                        id = ?message.key.as_ref().and_then(|k| k.id.as_deref()),
                        "recv app state sync with 0 keys"
                    );
                    return Ok(());
                }
                let id_of = |key: &crate::proto::message::AppStateSyncKey| {
                    use base64::{Engine, engine::general_purpose::STANDARD};
                    key.key_id
                        .as_ref()
                        .and_then(|k| k.key_id.as_deref())
                        .map(|id| STANDARD.encode(id))
                };
                // Upstream master #3289: the phone answers a request for a
                // key it doesn't have with the id alone; such keys are
                // skipped, and a share of only those changes nothing.
                let (keys, skipped): (Vec<_>, Vec<_>) = keys
                    .into_iter()
                    .partition(|key| crate::app_state::has_key_data(key.key_data.as_ref()));
                for key in &skipped {
                    tracing::info!(key_id = ?id_of(key), "phone does not have the app state sync key");
                }
                if keys.is_empty() {
                    return Ok(());
                }
                let new_keys: Vec<_> = keys.iter().filter_map(id_of).collect();
                let (reply, response) = oneshot::channel();
                self.inner
                    .commands
                    .send(Command::AppStateKeys { keys, reply })
                    .await
                    .map_err(|_| Error::Closed(428))?;
                response.await.map_err(|_| Error::Closed(428))??;
                tracing::info!(?new_keys, "injecting new app state sync keys");
                self.schedule_app_state_retry().await;
            }
            Some(Type::PeerDataOperationRequestResponseMessage) => {
                let Some(response) = protocol
                    .peer_data_operation_request_response_message
                    .as_ref()
                else {
                    return Ok(());
                };
                for result in &response.peer_data_operation_result {
                    let Some(bytes) = result
                        .placeholder_message_resend_response
                        .as_ref()
                        .and_then(|r| r.web_message_info_bytes.as_deref())
                    else {
                        continue;
                    };
                    let mut decoded = match proto::WebMessageInfo::decode(bytes) {
                        Ok(message) => message,
                        Err(error) => {
                            tracing::warn!(?error,request_id=?response.stanza_id,"failed to decode placeholder response");
                            continue;
                        }
                    };
                    let cached = if let Some(id) = decoded
                        .key
                        .as_ref()
                        .and_then(|k| k.id.as_deref())
                        .filter(|s| !s.is_empty())
                    {
                        Box::pin(self.resolve_placeholder_resend(id)).await?
                    } else {
                        None
                    };
                    // Upstream 7.2.3 (#3156): a message nothing was cached for is
                    // cleaned like any received one.
                    if cached.is_none() {
                        let credentials = super::load_credentials(self.inner.store.clone()).await?;
                        // Upstream skips a result it can't handle, as one it can't decode.
                        let clean = if self.inner.decrypt_addons {
                            messages::incoming::clean_with_addons
                        } else {
                            messages::incoming::clean
                        };
                        if let Err(error) = clean(
                            &mut decoded,
                            credentials.me_id()?,
                            credentials
                                .me
                                .as_ref()
                                .and_then(|me| me.lid.as_deref())
                                .unwrap_or(""),
                        ) {
                            tracing::warn!(?error, stanza_id = ?response.stanza_id, "failed to decode placeholder resend response");
                            continue;
                        }
                    }
                    let (message, metadata) =
                        messages::protocol::restore_placeholder(decoded, cached);
                    // Upstream 7.3.0 (812ddb08, f2e00e47): a tag change the phone hands
                    // over is published like a received one, after the upsert.
                    let member_tag = messages::group_effects::member_tag(
                        &message,
                        metadata.as_ref().map(|m| &m.key_metadata),
                    );
                    // Upstream 7.2.0 (c10793fa): a placeholder resend's secret is kept.
                    self.remember_secret(&message).await;
                    let _ = self.inner.events.send(Event::MessagesUpserted(own::Upsert {
                        messages: vec![message],
                        kind: own::UpsertKind::Notify,
                        request_id: response.stanza_id.clone(),
                        metadata: metadata.into_iter().collect(),
                        metadata_indices: vec![],
                        runtime_fields: vec![],
                        receipt: Default::default(),
                    }));
                    if let Some(tag) = member_tag {
                        let _ = self.inner.events.send(Event::GroupEffects(vec![tag]));
                    }
                }
            }
            // As WhatsApp Web, which no longer supports this migration: no mapping
            // is stored and no session moves (upstream 7.2.0, #3053).
            Some(Type::LidMigrationMappingSync) => {
                tracing::debug!(
                    msg_id = ?message.key.as_ref().and_then(|k| k.id.as_deref()),
                    "ignoring LID migration mapping sync, no longer supported"
                );
            }
            _ => {}
        }
        Ok(())
    }
}
