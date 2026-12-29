//! Upstream master #3399 (c9bf1ae8, 2b428445, 0a84207b, ce809670): an
//! initial bootstrap history chunk is downloaded again after a network
//! error, up to 3 attempts, and a chunk that fails for good is reported as
//! `messaging-history.error`.
use baileys_rs::{
    history::{DownloadFailure, Downloader, Error},
    proto,
    socket::Event,
};
use std::sync::{
    Arc,
    atomic::{AtomicU32, Ordering},
};

fn notification(sync_type: i32) -> proto::message::HistorySyncNotification {
    proto::message::HistorySyncNotification {
        sync_type: Some(sync_type),
        chunk_order: Some(2),
        peer_data_request_session_id: Some("request-1".into()),
        ..Default::default()
    }
}
/// A downloader that fails `failures` times with `error`, then works.
fn flaky(failures: u32, error: fn() -> Error) -> (Downloader, Arc<AtomicU32>) {
    let calls = Arc::new(AtomicU32::new(0));
    let counter = calls.clone();
    let downloader = Downloader::new(move |n| {
        let call = counter.fetch_add(1, Ordering::SeqCst);
        async move {
            if call < failures {
                Err(error())
            } else {
                Ok(proto::HistorySync {
                    sync_type: n.sync_type.unwrap_or_default(),
                    ..Default::default()
                })
            }
        }
    });
    (downloader, calls)
}
fn reset() -> Error {
    Error::Io(std::io::Error::from(std::io::ErrorKind::ConnectionReset))
}

#[tokio::test(start_paused = true)]
async fn a_bootstrap_chunk_is_downloaded_again_after_a_network_error() {
    // Fails for good: three attempts, then reported.
    let (downloader, calls) = flaky(5, reset);
    let (_, failure) = *downloader
        .download_and_process_retrying(notification(0), false, || true)
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        failure,
        DownloadFailure {
            sync_type: Some(0),
            chunk_order: Some(2),
            peer_data_request_session_id: Some("request-1".into()),
            retriable: true,
            attempts: 3,
        }
    );
    // Works on the second attempt.
    let (downloader, calls) = flaky(1, reset);
    assert!(
        downloader
            .download_and_process_retrying(notification(0), false, || true)
            .await
            .is_ok()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    // Another kind of history is not tried again.
    let (downloader, calls) = flaky(5, reset);
    let (_, failure) = *downloader
        .download_and_process_retrying(notification(2), false, || true)
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(failure.retriable);
    assert_eq!(failure.attempts, 1);
    // An HTTP status or a bad MAC is no network error.
    for error in [
        (|| Error::Media(baileys_rs::media::Error::HttpStatus(404))) as fn() -> Error,
        || {
            Error::Media(baileys_rs::media::Error::Crypto(
                baileys_rs::crypto::Error::Authentication,
            ))
        },
        || Error::Io(std::io::Error::from(std::io::ErrorKind::TimedOut)),
    ] {
        let (downloader, calls) = flaky(5, error);
        let (_, failure) = *downloader
            .download_and_process_retrying(notification(0), false, || true)
            .await
            .unwrap_err();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(!failure.retriable);
    }
    // Once the connection ended, nothing is tried again.
    let (downloader, calls) = flaky(5, reset);
    let (_, failure) = *downloader
        .download_and_process_retrying(notification(0), false, || false)
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!failure.retriable);
    // Ended during the wait: reported as not retriable after one attempt.
    let (downloader, calls) = flaky(5, reset);
    let open = Arc::new(AtomicU32::new(0));
    let checks = open.clone();
    let (_, failure) = *downloader
        .download_and_process_retrying(notification(0), false, move || {
            checks.fetch_add(1, Ordering::SeqCst) == 0
        })
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!((failure.retriable, failure.attempts), (false, 1));
}

#[test]
fn a_failed_chunk_is_reported_as_upstream_does() {
    let failure = DownloadFailure {
        sync_type: Some(0),
        chunk_order: Some(2),
        peer_data_request_session_id: Some("request-1".into()),
        retriable: true,
        attempts: 3,
    };
    let entries = Event::MessagingHistoryError(failure.clone())
        .upstream()
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, "messaging-history.error");
    assert_eq!(
        entries[0].1,
        serde_json::json!({"syncType":0,"chunkOrder":2,"peerDataRequestSessionId":"request-1","retriable":true,"attempts":3})
    );
    let without = DownloadFailure {
        peer_data_request_session_id: None,
        retriable: false,
        attempts: 1,
        ..failure
    };
    assert_eq!(
        Event::MessagingHistoryError(without).upstream().unwrap()[0].1,
        serde_json::json!({"syncType":0,"chunkOrder":2,"retriable":false,"attempts":1})
    );
}
