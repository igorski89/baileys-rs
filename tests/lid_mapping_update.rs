//! Upstream master #3282: every LID-PN pair the mapping store saves goes out
//! once as `lid-mapping.update`, from whichever store clone saved it, to the
//! socket that is current on the store.
use baileys_rs::{
    auth::SqliteAuthStore,
    signal::mapping::{Mapping, Store},
    socket::{Config, Event, Socket},
};
use serde_json::json;
use std::time::Duration;
use tokio::sync::broadcast::Receiver;

fn pair(lid: &str, pn: &str) -> Mapping {
    Mapping {
        lid: lid.into(),
        pn: pn.into(),
    }
}
async fn updates(events: &mut Receiver<Event>) -> Vec<serde_json::Value> {
    let mut found = vec![];
    while let Ok(Ok(event)) = tokio::time::timeout(Duration::from_millis(150), events.recv()).await
    {
        if let Event::LidMappingsSaved(_) = &event {
            for (name, value) in event.upstream().unwrap() {
                assert_eq!(name, "lid-mapping.update");
                found.push(value);
            }
        }
    }
    found
}

#[tokio::test]
async fn each_saved_pair_is_told_once() {
    let store = SqliteAuthStore::in_memory().unwrap();
    let (_socket, mut events) = Socket::new(Config::default(), store.clone()).unwrap();
    // A clone of the store with its own mapping cache, as the decryptor's.
    let mapping = Store::new(store.clone());
    mapping
        .store_mappings(&[
            pair("900@lid", "100@s.whatsapp.net"),
            // reversed, device-specific and hosted pairs keep their servers
            pair("200:3@hosted", "800:3@hosted.lid"),
        ])
        .unwrap();
    assert_eq!(
        updates(&mut events).await,
        [
            json!({"pn": "100@s.whatsapp.net", "lid": "900@lid"}),
            json!({"pn": "200@hosted", "lid": "800@hosted.lid"}),
        ]
    );
    // Saved already: nothing, also through another clone.
    Store::new(store.clone())
        .store_mappings(&[pair("900@lid", "100@s.whatsapp.net")])
        .unwrap();
    // A silent save (history sync, pairs emitted already) tells nobody.
    mapping
        .store_mappings_silently(&[pair("901@lid", "101@s.whatsapp.net")])
        .unwrap();
    // A conflicting batch: the last pair per PN wins, and only it is told.
    mapping
        .store_mappings(&[
            pair("902@lid", "102@s.whatsapp.net"),
            pair("903@lid", "102@s.whatsapp.net"),
        ])
        .unwrap();
    assert_eq!(
        updates(&mut events).await,
        [json!({"pn": "102@s.whatsapp.net", "lid": "903@lid"})]
    );
}

#[tokio::test]
async fn only_the_current_socket_on_a_store_is_told() {
    let store = SqliteAuthStore::in_memory().unwrap();
    let (first, mut first_events) = Socket::new(Config::default(), store.clone()).unwrap();
    let (_second, mut second_events) = Socket::new(Config::default(), store.clone()).unwrap();
    let mapping = Store::new(store.clone());
    mapping
        .store_mappings(&[pair("900@lid", "100@s.whatsapp.net")])
        .unwrap();
    assert_eq!(
        updates(&mut first_events).await,
        Vec::<serde_json::Value>::new()
    );
    assert_eq!(updates(&mut second_events).await.len(), 1);
    // The first socket going doesn't take the second one's listener with it.
    drop(first);
    drop(first_events);
    tokio::time::sleep(Duration::from_millis(50)).await;
    mapping
        .store_mappings(&[pair("901@lid", "101@s.whatsapp.net")])
        .unwrap();
    assert_eq!(updates(&mut second_events).await.len(), 1);
}

#[tokio::test]
async fn a_socket_that_went_is_no_longer_told() {
    let store = SqliteAuthStore::in_memory().unwrap();
    let (socket, events) = Socket::new(Config::default(), store.clone()).unwrap();
    socket.destroy().await.unwrap();
    drop(socket);
    drop(events);
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Nothing to tell, and the save still works.
    Store::new(store.clone())
        .store_mappings(&[pair("900@lid", "100@s.whatsapp.net")])
        .unwrap();
    assert_eq!(
        Store::new(store)
            .get_lid_for_pn("100@s.whatsapp.net")
            .unwrap()
            .as_deref(),
        Some("900@lid")
    );
}

/// One save is one event however many pairs it wrote, so the first fetch of
/// a large group can't overrun the event channel (and drop other events).
#[tokio::test]
async fn a_large_save_is_one_event() {
    let store = SqliteAuthStore::in_memory().unwrap();
    let config = Config {
        event_capacity: 16,
        ..Default::default()
    };
    let (_socket, mut events) = Socket::new(config, store.clone()).unwrap();
    let pairs: Vec<_> = (0..3000)
        .map(|n| {
            pair(
                &format!("{}@lid", 900_000 + n),
                &format!("{}@s.whatsapp.net", 100_000 + n),
            )
        })
        .collect();
    Store::new(store).store_mappings(&pairs).unwrap();
    let mut found = 0;
    loop {
        match tokio::time::timeout(Duration::from_millis(150), events.recv()).await {
            Ok(Ok(Event::LidMappingsSaved(saved))) => found += saved.len(),
            Ok(Ok(_)) => {}
            Ok(Err(error)) => panic!("{error:?}"),
            Err(_) => break,
        }
    }
    assert_eq!(found, 3000);
}
