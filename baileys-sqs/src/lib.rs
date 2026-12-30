//! Rust port of baileys-sqs: WhatsApp over AWS SQS, on baileys-rs.
//!
//! Commands arrive on INPUT_QUEUE (or the optional HTTP endpoint) and are
//! sent through WhatsApp; every WhatsApp event, connection change, QR code
//! and command acknowledgement is published on OUTPUT_QUEUE.
pub mod app;
pub mod commands;
pub mod config;
pub mod ephemeral;
pub mod http;
pub mod js;
pub mod lifecycle;
pub mod media;
pub mod missing;
pub mod output;
pub mod poll;
pub mod polls;
pub mod telemetry;
pub mod whatsapp;

use std::sync::Arc;

/// The connector's main: WhatsApp, the HTTP endpoint when `PORT` is set, and
/// the input poll loop, which runs until the process ends.
pub async fn run(settings: config::Settings) -> Result<(), Box<dyn std::error::Error>> {
    let (Some(input_queue), Some(output_queue)) =
        (settings.input_queue.clone(), settings.output_queue.clone())
    else {
        eprintln!("❌ ERROR: INPUT_QUEUE and OUTPUT_QUEUE environment variables are required");
        std::process::exit(1);
    };
    let sqs = aws_sdk_sqs::Client::new(&settings.sqs.sdk_config().await);
    let http = reqwest::Client::new();
    for name in config::removed_vars_set(|name| std::env::var(name).ok()) {
        tracing::warn!(
            variable = name,
            "this switch was removed (its behaviour is now always on, as upstream); the value is ignored"
        );
    }
    if settings.session_db == config::SessionDb::Memory {
        tracing::warn!(
            "SESSION_DIR is unset or :memory:, so the session is kept in memory only and every start links a new device"
        );
    }
    if let Some(port) = settings.metrics_port {
        telemetry::serve(telemetry::install(), &settings.metrics_host, port).await?;
        telemetry::watch_store(&settings.session_db);
    }
    let store = app::open_session(&settings.session_db)?;
    let commands = commands::Commands {
        socket: Arc::default(),
        inject: Arc::default(),
        ephemeral: ephemeral::EphemeralCache::open(&settings.session_db)?,
        polls: polls::PollCache::open(&settings.session_db)?,
        output: output::Output::new(sqs.clone(), output_queue),
        http: http.clone(),
        lifecycle: Default::default(),
    };
    let storage = match settings.s3.clone() {
        Some(s3) => Some(media::S3Storage::new(s3).await),
        None => None,
    };
    if settings.relink_on_logout {
        commands.lifecycle.enable_relink(store.clone());
    }
    let version = app::whatsapp_version(&settings, &http).await;
    let (shutdown, shutdown_receiver) = tokio::sync::watch::channel(false);
    let mut whatsapp = tokio::spawn(
        app::WhatsAppLoop {
            settings: settings.clone(),
            store,
            version,
            commands: commands.clone(),
            storage,
            missing: Default::default(),
            shutdown: shutdown_receiver,
            pairing_code_sent: Default::default(),
        }
        .run(),
    );
    match settings.http_port {
        Some(port) => {
            http::start(
                http::Endpoint {
                    commands: commands.clone(),
                    auth_token: settings.auth_token.clone(),
                },
                &settings.http_host,
                port,
            )
            .await?
        }
        None => {
            tracing::info!("PORT not set - HTTP input endpoint disabled (SQS input queue only)")
        }
    }
    // Rust-only: if the WhatsApp loop panics, end the process (non-zero) so
    // the container restarts, instead of polling SQS with WhatsApp gone. A
    // loop that returns (logged out, 401) keeps the process up, as upstream.
    tokio::select! {
        () = poll::poll_loop(sqs, input_queue, commands) => Ok(()),
        Err(error) = &mut whatsapp => {
            tracing::error!(%error, "WhatsApp loop panicked; exiting");
            Err(format!("WhatsApp loop panicked: {error}").into())
        }
        // Rust-only: on SIGTERM (`docker stop`) or Ctrl-C, publish the events
        // already received before exiting, within Docker's 10-second grace.
        () = terminate() => {
            let _ = shutdown.send(true);
            match tokio::time::timeout(SHUTDOWN_GRACE, &mut whatsapp).await {
                Ok(_) => tracing::info!("Shutdown complete"),
                Err(_) => tracing::warn!("Shutdown timed out; queued events may be lost"),
            }
            Ok(())
        }
    }
}

/// How long a shutdown waits for queued events to be published.
const SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(8);

/// Resolves on SIGTERM or Ctrl-C.
async fn terminate() {
    #[cfg(unix)]
    {
        let mut term =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(term) => term,
                Err(error) => {
                    tracing::warn!(%error, "cannot listen for SIGTERM");
                    let _ = tokio::signal::ctrl_c().await;
                    return;
                }
            };
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
