use super::{Error, Event, Inner, Socket};
use crate::{binary::BinaryNode, calls, messages::own};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::oneshot::{self, error::TryRecvError};
impl Socket {
    /// Process a call once, emitting its event before acknowledgement. Cache/decode
    /// failures are logged; acknowledgement is attempted even after those failures.
    /// Disable Config::process_calls when handling raw Node events manually.
    pub async fn handle_call(&self, node: &BinaryNode) -> Result<(), Error> {
        let result = calls::process(node, &self.inner.call_offer_cache).await;
        match result {
            Ok(call) => {
                if let Err(error) = self.inner.events.send(Event::Calls(vec![call.clone()])) {
                    tracing::warn!(?error, "call event publication failed");
                    if let Err(error) = self.send_message_ack(node, None).await {
                        tracing::error!(?error, "failed to ack call");
                    }
                    return Ok(());
                }
                // The source's async call listener starts publication separately from the ACK.
                match calls::message(&call) {
                    Ok(Some(message)) => {
                        let socket = self.clone();
                        super::supervisor::detach("call message", async move {
                            // Upstream master #3116: a redelivered call's
                            // message reaches no caller.
                            if let Err(error) = socket
                                .publish_inbound_as(
                                    &message,
                                    None,
                                    if call.offline {
                                        own::UpsertKind::Append
                                    } else {
                                        own::UpsertKind::Notify
                                    },
                                    own::Receipt::default(),
                                )
                                .await
                            {
                                tracing::warn!(?error, "call message publication failed");
                            }
                        });
                    }
                    Ok(None) => (),
                    Err(error) => tracing::warn!(?error, "call message generation failed"),
                }
            }
            Err(error) => tracing::error!(?error, "error in handling call"),
        }
        if let Err(error) = self.send_message_ack(node, None).await {
            tracing::error!(?error, "failed to ack call");
        }
        Ok(())
    }
}
/// Handles call nodes in parallel across calls, but in arrival order within
/// one call id, as upstream 7.1.1's per-call lock does: an offer is never
/// cached after its own terminate.
pub(super) fn spawn_worker(
    inner: &Arc<Inner>,
    mut receiver: super::queue::Receiver<super::dispatch::OnlineNode>,
) {
    let weak = Arc::downgrade(inner);
    let commands = super::supervisor::commands(inner);
    super::supervisor::spawn(commands.clone(), "call", async move {
        // The last task of each call id; it drops its sender when done.
        let mut tails: HashMap<String, oneshot::Receiver<()>> = HashMap::new();
        while let Some(online) = receiver.recv().await {
            let super::dispatch::OnlineNode { node, scope, .. } = online;
            let Some(inner) = weak.upgrade() else { break };
            tails.retain(|_, tail| matches!(tail.try_recv(), Err(TryRecvError::Empty)));
            let (finished, next) = oneshot::channel::<()>();
            let previous = call_id(&node).and_then(|id| tails.insert(id, next));
            super::supervisor::spawn(commands.clone(), "call", async move {
                let _scope = scope;
                let _finished = finished;
                if let Some(previous) = previous {
                    let _ = previous.await;
                }
                if let Err(error) = (Socket { inner }).handle_call(&node).await {
                    tracing::warn!(?error, "call handling failed");
                }
            });
        }
    });
}
fn call_id(node: &BinaryNode) -> Option<String> {
    node.all_children()
        .first()
        .and_then(|info| info.attrs.get("call-id"))
        .cloned()
}
