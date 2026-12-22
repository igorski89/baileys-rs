//! Rust-only: the socket's unbounded worker queues, with their depth measured.
//!
//! The queues stay unbounded on purpose. The connection actor fills them, and
//! their workers wait on queries that only that actor answers, so a bounded
//! queue that filled up would deadlock the connection, and dropping stanzas
//! would lose messages (SOCKET_INVENTORY.md, "Queues"). The depth is counted
//! where items are added and taken, so a worker stuck on one item still shows
//! a growing queue. It is exported as `baileys_socket_queue_depth`, and a
//! backlog is logged once each time it builds up.
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::sync::mpsc;

/// A queue holding this many items is reported as a backlog.
pub(super) const BACKLOG: usize = 1000;

pub(super) fn unbounded<T>(queue: &'static str) -> (Sender<T>, Receiver<T>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let depth = Arc::new(Depth::new(queue));
    (
        Sender {
            tx,
            depth: depth.clone(),
        },
        Receiver { rx, depth },
    )
}

pub(super) struct Sender<T> {
    tx: mpsc::UnboundedSender<T>,
    depth: Arc<Depth>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            depth: self.depth.clone(),
        }
    }
}

impl<T> Sender<T> {
    pub(super) fn send(&self, item: T) -> Result<(), mpsc::error::SendError<T>> {
        // Counted first, so the worker can't take the item before it is.
        self.depth.add();
        self.tx.send(item).inspect_err(|_| self.depth.take())
    }
}

pub(super) struct Receiver<T> {
    rx: mpsc::UnboundedReceiver<T>,
    depth: Arc<Depth>,
}

impl<T> Receiver<T> {
    pub(super) async fn recv(&mut self) -> Option<T> {
        let item = self.rx.recv().await?;
        self.depth.take();
        Some(item)
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        // A closed connection's queue is gone: don't leave its last depth.
        self.depth.gauge(0);
    }
}

struct Depth {
    queue: &'static str,
    items: AtomicUsize,
    warned: AtomicBool,
}

impl Depth {
    fn new(queue: &'static str) -> Self {
        Self {
            queue,
            items: AtomicUsize::new(0),
            warned: AtomicBool::new(false),
        }
    }

    fn gauge(&self, items: usize) {
        crate::metrics::gauge(
            "baileys_socket_queue_depth",
            &[("queue", self.queue)],
            items as f64,
        );
    }

    /// An item was added. True if this logged a backlog; the next warning
    /// waits until the queue has drained below a tenth of [`BACKLOG`].
    fn add(&self) -> bool {
        let items = self.items.fetch_add(1, Ordering::Relaxed) + 1;
        self.gauge(items);
        if items >= BACKLOG && !self.warned.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                queue = self.queue,
                items,
                "socket queue backlog: stanzas arrive faster than they are handled"
            );
            return true;
        }
        false
    }

    fn take(&self) {
        let items = self.items.fetch_sub(1, Ordering::Relaxed).saturating_sub(1);
        self.gauge(items);
        if items < BACKLOG / 10 {
            self.warned.store(false, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BACKLOG, Depth, unbounded};
    use std::sync::atomic::Ordering;

    #[test]
    fn a_backlog_is_reported_once_until_the_queue_drains() {
        let depth = Depth::new("test");
        assert_eq!((1..BACKLOG).filter(|_| depth.add()).count(), 0);
        assert!(depth.add(), "the {BACKLOG}th item warns");
        assert_eq!((0..5).filter(|_| depth.add()).count(), 0);
        for _ in 0..BACKLOG + 5 - BACKLOG / 10 {
            depth.take();
        }
        assert!(!depth.add(), "not drained below a tenth yet");
        depth.take();
        depth.take();
        let warnings = (0..BACKLOG).filter(|_| depth.add()).count();
        assert_eq!(warnings, 1);
    }

    #[tokio::test]
    async fn the_depth_counts_items_not_yet_taken() {
        let (sender, mut receiver) = unbounded("test");
        for n in 0..3 {
            sender.send(n).unwrap();
        }
        assert_eq!(receiver.depth.items.load(Ordering::Relaxed), 3);
        assert_eq!(receiver.recv().await, Some(0));
        assert_eq!(receiver.depth.items.load(Ordering::Relaxed), 2);
        let depth = receiver.depth.clone();
        drop(receiver);
        assert!(sender.send(9).is_err());
        assert_eq!(depth.items.load(Ordering::Relaxed), 2);
    }
}
