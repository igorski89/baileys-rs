//! Rust-only: the durable inbox on the socket (DURABLE_INBOX.md). Messages
//! kept by the decryptor are forgotten once their event's receipt is let go,
//! and delivered again on connect if this process never delivered them.
use super::{ConnectionState, Error, Inner, Socket};
use crate::messages::{self, incoming};
use std::sync::Arc;

/// A kept message whose delivery started this often is given up.
pub(super) const MAX_ATTEMPTS: u32 = 3;

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

impl Socket {
    /// How many messages the durable inbox keeps: delivered but not yet
    /// confirmed, or not yet delivered.
    pub async fn kept_messages(&self) -> Result<usize, Error> {
        let store = self.inner.store.clone();
        Ok(tokio::task::spawn_blocking(move || store.inbox_len())
            .await
            .map_err(|_| Error::Task)??)
    }
    /// The receipt that deletes a kept row once the event is let go.
    pub(super) fn receipt(&self, seq: i64) -> crate::messages::own::Receipt {
        crate::messages::own::Receipt(vec![Arc::new(crate::messages::own::ReceiptPart::new(
            seq,
            self.inner.inbox_confirms.clone(),
            Some(self.inner.store.inbox_delivered_rows()),
        ))])
    }
    /// A kept message went out: a reconnect doesn't deliver it again.
    pub(super) async fn delivered_from_inbox(&self, seq: i64) {
        let store = self.inner.store.clone();
        let result = tokio::task::spawn_blocking(move || store.inbox_mark_delivered(seq)).await;
        if !matches!(result, Ok(Ok(()))) {
            tracing::warn!(seq, "could not update a durable-inbox row");
        }
    }
    /// A kept message went out: replay counts no failed attempt for it.
    pub(super) async fn published_from_inbox(&self, seq: i64) {
        let store = self.inner.store.clone();
        let result = tokio::task::spawn_blocking(move || store.inbox_reset_attempts(seq)).await;
        if !matches!(result, Ok(Ok(()))) {
            tracing::warn!(seq, "could not update a durable-inbox row");
        }
    }
    /// A kept message whose publish failed: the next connect delivers it.
    pub(super) async fn undelivered_in_inbox(&self, seq: i64) {
        let store = self.inner.store.clone();
        let result = tokio::task::spawn_blocking(move || store.inbox_mark_undelivered(seq)).await;
        if !matches!(result, Ok(Ok(()))) {
            tracing::warn!(seq, "could not update a durable-inbox row");
        }
    }
    /// A kept message that is never published.
    pub(super) async fn forget_from_inbox(&self, seq: i64) {
        let store = self.inner.store.clone();
        let result = tokio::task::spawn_blocking(move || store.inbox_delete(seq)).await;
        if !matches!(result, Ok(Ok(()))) {
            tracing::warn!(seq, "could not delete a durable-inbox row");
        }
    }
    /// Deliver the kept messages this process hasn't delivered, oldest first.
    pub(super) async fn replay_inbox(&self) -> Result<(), Error> {
        let store = self.inner.store.clone();
        let cutoff = now().saturating_sub(self.inner.durable_inbox_max_age.as_secs());
        let (expired, rows) = tokio::task::spawn_blocking(move || {
            Ok::<_, crate::auth::Error>((store.inbox_prune(cutoff)?, store.inbox_undelivered()?))
        })
        .await
        .map_err(|_| Error::Task)??;
        if expired > 0 {
            tracing::warn!(
                expired,
                "dropped durable-inbox messages past their maximum age"
            );
            crate::metrics::add(
                "baileys_inbox_dropped_total",
                &[("reason", "expired")],
                expired as u64,
            );
        }
        if rows.is_empty() {
            return Ok(());
        }
        tracing::info!(count = rows.len(), "replaying durable-inbox messages");
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        for row in rows {
            if !matches!(*self.inner.state.borrow(), ConnectionState::Open) {
                break;
            }
            let seq = row.seq;
            if row.attempts >= MAX_ATTEMPTS {
                tracing::error!(
                    seq,
                    attempts = row.attempts,
                    "giving up a durable-inbox message that keeps failing"
                );
                crate::metrics::count("baileys_inbox_dropped_total", &[("reason", "attempts")]);
                self.forget_from_inbox(seq).await;
                continue;
            }
            let store = self.inner.store.clone();
            tokio::task::spawn_blocking(move || store.inbox_attempt(seq))
                .await
                .map_err(|_| Error::Task)??;
            let (node, mut envelope, raw) = match messages::inbox::decode(&row.data) {
                Ok(kept) => kept,
                Err(error) => {
                    tracing::error!(?error, seq, "unreadable durable-inbox message, dropped");
                    crate::metrics::count(
                        "baileys_inbox_dropped_total",
                        &[("reason", "unreadable")],
                    );
                    self.forget_from_inbox(seq).await;
                    continue;
                }
            };
            let _serial = self.inner.message_lock.lock().await;
            // Delivered live, or confirmed, since the rows were read.
            let store = self.inner.store.clone();
            if !tokio::task::spawn_blocking(move || store.inbox_pending(seq))
                .await
                .map_err(|_| Error::Task)??
            {
                continue;
            }
            // The plan decides as it did live; nothing is sent again.
            let plan = incoming::plan(
                &envelope,
                &node,
                self.inner
                    .active_receipts
                    .load(std::sync::atomic::Ordering::Relaxed),
                now(),
            );
            if matches!(plan, incoming::Plan::Drop { .. }) {
                self.forget_from_inbox(seq).await;
                continue;
            }
            if self.inner.emit_raw_messages
                && let Some(key) = &envelope.message.key
            {
                for bytes in raw {
                    let _ =
                        self.inner
                            .events
                            .send(super::Event::RawMessage(messages::RawMessage {
                                key: key.clone(),
                                bytes: bytes.into(),
                            }));
                }
            }
            // A chunk the credentials keep (resumed after the catch-up) or
            // recorded is never processed again here; its message still is
            // published (upstream master #3604, see `pending_history.rs`).
            let history_id = crate::history::notification(envelope.message.message.as_ref())
                .and_then(|_| envelope.message.key.as_ref()?.id.clone());
            let publish_only = match &history_id {
                Some(id) => {
                    let current = super::load_credentials(self.inner.store.clone()).await?;
                    current
                        .pending_history_messages
                        .iter()
                        .flatten()
                        .any(|entry| entry.id() == Some(id.as_str()))
                        || current.processed_history_messages.iter().any(|other| {
                            other.key.as_ref().and_then(|k| k.id.as_deref()) == Some(id.as_str())
                        })
                }
                None => false,
            };
            if let Some(id) = history_id.as_ref().filter(|_| publish_only)
                && let Ok(mut chunks) = self.inner.history_chunks.lock()
            {
                chunks.insert(
                    id.clone(),
                    super::pending_history::Chunk {
                        resumed: false,
                        wanted: false,
                        publish_only: true,
                        generation: 0,
                        reported: None,
                    },
                );
            }
            let delivered =
                Box::pin(self.deliver(&node, &mut envelope, &credentials, Some(seq), true)).await;
            if let Some(id) = history_id.as_ref().filter(|_| publish_only)
                && let Ok(mut chunks) = self.inner.history_chunks.lock()
            {
                chunks.remove(id);
            }
            match delivered {
                Ok(()) => crate::metrics::count("baileys_inbox_replays_total", &[]),
                Err(error) => {
                    tracing::warn!(?error, seq, "replaying a durable-inbox message failed");
                }
            }
        }
        Ok(())
    }
}

/// Replay the inbox once the connection opens.
pub(super) fn spawn_replay(inner: &Arc<Inner>) {
    let weak = Arc::downgrade(inner);
    let mut state = inner.state.clone();
    let commands = super::supervisor::commands(inner);
    super::supervisor::spawn(commands, "inbox replay", async move {
        loop {
            match state.borrow().clone() {
                ConnectionState::Closed { .. } => return,
                ConnectionState::Open => break,
                ConnectionState::Connecting => (),
            }
            if state.changed().await.is_err() {
                return;
            }
        }
        let Some(inner) = weak.upgrade() else { return };
        if let Err(error) = (Socket { inner }).replay_inbox().await {
            tracing::error!(?error, "durable-inbox replay failed");
        }
    });
}

/// Delete the rows whose receipts were let go. The task ends once the socket
/// and every receipt are gone, after it deleted what they sent.
pub(super) fn spawn_confirmer(
    store: crate::auth::SqliteAuthStore,
) -> tokio::sync::mpsc::UnboundedSender<i64> {
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<i64>();
    super::supervisor::detach("inbox confirm", async move {
        while let Some(seq) = receiver.recv().await {
            let mut seqs = vec![seq];
            while let Ok(seq) = receiver.try_recv() {
                seqs.push(seq);
            }
            let store = store.clone();
            let result = tokio::task::spawn_blocking(move || store.inbox_forget(&seqs)).await;
            if !matches!(result, Ok(Ok(_))) {
                tracing::warn!("could not delete confirmed durable-inbox rows");
            }
        }
    });
    sender
}
