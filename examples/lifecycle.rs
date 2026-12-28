//! A socket that owns its connection (upstream 7.3.1's `autoConnect: false`):
//! it connects once, reconnects by itself after a drop with upstream's
//! policy, and prints its status and who ended each connection.
//!
//! ```sh
//! cargo run --example lifecycle -- ./auth-live
//! PHONE=4915112345678 cargo run --example lifecycle -- ./auth-new
//! CYCLE=60 RUN_FOR=600 cargo run --example lifecycle -- ./auth-live
//! ```
//!
//! The directory holds the SQLite credentials, as in `examples/live.rs`.
//! While unpaired it prints QR codes, or a pairing code when `PHONE` is set,
//! and the one `open()` covers the login and the restart that follows it.
//! `CYCLE` (seconds): disconnect after that long, then open again on the same
//! socket. `RUN_FOR` (seconds, default 3600): destroy the socket and exit
//! after that long. `PROXY` tunnels the connection.
use baileys_rs::{
    auth::SqliteAuthStore,
    socket::{Config, ConnectionState, Event, Socket},
};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // In this crate's dev builds both rustls providers are compiled in (the
    // tests' TLS servers add ring), so pick one, as the connector does.
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let folder = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "auth-live".into());
    let store = SqliteAuthStore::open(&folder)?;
    let paired = store.load_credentials()?.me.is_some();
    let config = Config {
        proxy: std::env::var("PROXY").ok(),
        ..Default::default()
    };
    let (socket, mut events) = Socket::new(config, store)?;
    let mut status = socket.watch_status();
    tokio::spawn(async move {
        loop {
            println!("status: {}", status.borrow_and_update().as_str());
            if status.changed().await.is_err() {
                break;
            }
        }
    });
    let printer = socket.clone();
    let phone = std::env::var("PHONE").ok().filter(|_| !paired);
    tokio::spawn(async move {
        let mut asked = false;
        loop {
            let event = match events.recv().await {
                Ok(event) => event,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(missed)) => {
                    println!("skipped {missed} events");
                    continue;
                }
                Err(_) => break,
            };
            match &event {
                Event::Connection(state @ ConnectionState::Closed { .. }) => {
                    let by = printer
                        .last_disconnect()
                        .and_then(|last| last.initiated_by)
                        .map_or("-", |by| by.as_str());
                    println!("connection: {state:?}, initiated by {by}");
                }
                Event::Connection(state) => println!("connection: {state:?}"),
                // The one receiver carries the events of every connection.
                Event::MessagesUpserted(upsert) => {
                    for message in &upsert.messages {
                        let key = message.key.as_ref();
                        println!(
                            "message {} from {}",
                            key.and_then(|k| k.id.as_deref()).unwrap_or("?"),
                            key.and_then(|k| k.remote_jid.as_deref()).unwrap_or("?")
                        );
                    }
                }
                Event::Qr(qr) => match &phone {
                    Some(phone) if !asked => {
                        asked = true;
                        match printer.request_pairing_code(phone.clone(), None).await {
                            Ok(code) => println!("pairing code: {code}"),
                            Err(error) => println!("pairing code failed: {error}"),
                        }
                    }
                    Some(_) => {}
                    None => println!("qr: {qr}"),
                },
                _ => {}
            }
        }
    });
    let cycle = std::env::var("CYCLE")
        .ok()
        .and_then(|s| s.parse().ok())
        .map(Duration::from_secs);
    let run_for = std::env::var("RUN_FOR")
        .ok()
        .and_then(|s| s.parse().ok())
        .map_or(Duration::from_secs(3600), Duration::from_secs);
    let run = async {
        loop {
            if let Err(error) = socket.open().await {
                println!("stopped: {error}");
                return;
            }
            println!("open");
            let Some(cycle) = cycle else {
                return std::future::pending().await;
            };
            tokio::time::sleep(cycle).await;
            println!("disconnecting");
            if socket.disconnect().await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    };
    // Ends early when the policy stops (a logout, say).
    let _ = tokio::time::timeout(run_for, run).await;
    socket.destroy().await?;
    println!("destroyed");
    Ok(())
}
