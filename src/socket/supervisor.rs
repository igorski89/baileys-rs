//! Rust-only: a panic in a stanza worker ends the connection.
//!
//! Upstream's handlers run on Node's event loop, where an uncaught exception is
//! logged and the next event still runs. A panicking tokio task instead stops
//! for good: without this, the socket would stay open while, for example, every
//! later message or receipt went unhandled. A worker that panics therefore asks
//! the connection actor to close with status 500, so callers see a `Closed`
//! connection event and reconnect with fresh state. The panicking work is not
//! retried: state it held may be half updated.
use super::{Command, Inner};
use futures_util::FutureExt as _;
use std::{any::Any, future::Future, panic::AssertUnwindSafe};
use tokio::sync::mpsc;

/// The close status for a panicked worker (upstream's `badSession` code).
pub(super) const STATUS: u16 = 500;

pub(super) fn close_message(worker: &str) -> String {
    format!("Internal error: the {worker} worker panicked")
}

pub(super) fn panic_message(panic: &(dyn Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}

/// Run `future`; if it panics, log the panic, ask the actor to close the
/// connection and return `None`.
pub(super) async fn guard<F: Future>(
    commands: &mpsc::WeakSender<Command>,
    worker: &'static str,
    future: F,
) -> Option<F::Output> {
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(output) => Some(output),
        Err(panic) => {
            report(commands, worker, panic_message(panic.as_ref()).to_owned()).await;
            None
        }
    }
}

/// `tokio::spawn` for socket workers, with [`guard`] around the task.
pub(super) fn spawn(
    commands: mpsc::WeakSender<Command>,
    worker: &'static str,
    future: impl Future<Output = ()> + Send + 'static,
) {
    tokio::spawn(async move {
        guard(&commands, worker, future).await;
    });
}

/// Rust-only: `tokio::spawn` for one-off side tasks (a group refresh, a
/// privacy-token re-issue, a placeholder resend…). A panic there still loses
/// only that task, and the connection stays open, but it is logged and counted
/// (`baileys_task_panics_total`) instead of vanishing.
pub(super) fn detach(task: &'static str, future: impl Future<Output = ()> + Send + 'static) {
    tokio::spawn(contain(task, future));
}

/// Run `future`; if it panics, log and count the panic. True if it panicked.
async fn contain(task: &'static str, future: impl Future<Output = ()>) -> bool {
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(()) => false,
        Err(panic) => {
            tracing::error!(
                task,
                panic = panic_message(panic.as_ref()),
                "socket side task panicked; only that task is lost"
            );
            crate::metrics::count("baileys_task_panics_total", &[("task", task)]);
            true
        }
    }
}

/// A stanza queue holding this many items is reported as a backlog.
pub(super) const BACKLOG: usize = 1000;

/// Rust-only: the depth of one of the socket's unbounded worker queues.
///
/// The queues stay unbounded on purpose. The connection actor fills them, and
/// their workers wait on queries that only that actor answers, so a bounded
/// queue that filled up would deadlock the connection, and dropping stanzas
/// would lose messages (SOCKET_INVENTORY.md, "Queues"). Their depth is exported
/// instead (`baileys_socket_queue_depth`), and a backlog is logged once each
/// time it builds up.
pub(super) struct Depth {
    queue: &'static str,
    warned: bool,
}

impl Depth {
    pub(super) fn new(queue: &'static str) -> Self {
        Self {
            queue,
            warned: false,
        }
    }

    /// Record the items still queued after one was taken. True if this call
    /// logged a backlog; the next warning waits until the queue has drained to
    /// a tenth of [`BACKLOG`].
    pub(super) fn observe(&mut self, depth: usize) -> bool {
        crate::metrics::gauge(
            "baileys_socket_queue_depth",
            &[("queue", self.queue)],
            depth as f64,
        );
        if depth >= BACKLOG && !self.warned {
            self.warned = true;
            tracing::warn!(
                queue = self.queue,
                depth,
                "socket queue backlog: stanzas arrive faster than they are handled"
            );
            return true;
        }
        if depth < BACKLOG / 10 {
            self.warned = false;
        }
        false
    }
}

pub(super) fn commands(inner: &Inner) -> mpsc::WeakSender<Command> {
    inner.commands.downgrade()
}

pub(super) async fn report(
    commands: &mpsc::WeakSender<Command>,
    worker: &'static str,
    panic: String,
) {
    tracing::error!(
        worker,
        panic,
        "socket worker panicked; closing the connection"
    );
    crate::metrics::count("baileys_worker_panics_total", &[("worker", worker)]);
    // A weak sender: a supervisor must not keep a dropped socket's actor alive.
    if let Some(commands) = commands.upgrade() {
        let _ = commands.send(Command::WorkerPanicked { worker }).await;
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn a_side_task_panic_is_contained() {
        assert!(super::contain("test", async { panic!("boom") }).await);
        assert!(!super::contain("test", async {}).await);
    }

    #[test]
    fn a_backlog_is_reported_once_until_the_queue_drains() {
        use super::{BACKLOG, Depth};
        let mut depth = Depth::new("test");
        assert!(!depth.observe(BACKLOG - 1));
        assert!(depth.observe(BACKLOG));
        assert!(!depth.observe(BACKLOG + 5));
        assert!(!depth.observe(BACKLOG / 10));
        assert!(!depth.observe(BACKLOG));
        assert!(!depth.observe(BACKLOG / 10 - 1));
        assert!(depth.observe(BACKLOG));
    }
}
