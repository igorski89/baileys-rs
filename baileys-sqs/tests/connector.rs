//! The connector against an in-process RusticMQ, with WhatsApp faked.
use baileys_rs::{
    media::{Input, Payload},
    messages::generation::Content,
    proto,
    socket::{Event, presence::Presence},
};
use baileys_sqs::{
    app::WhatsAppLoop,
    commands::Commands,
    config::{SessionDb, Settings},
    http,
    output::Output,
    poll,
};
use serde_json::{Value, json};
use std::sync::Arc;

mod common;
use common::*;

#[tokio::test]
async fn input_commands_run_in_order_acknowledge_and_never_block_the_queue() {
    let queues = Queues::start(&[("input", false), ("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    // Learned under the chat's LID, as events carry it; commands address
    // the phone number.
    commands
        .ephemeral
        .update(Some("777@lid"), Some(Some(86400.0)));
    for body in [
        json!({"type":"send_text","to":"+1 555 1234","text":"hi","correlation_id":"c1"}).to_string(),
        "not json".to_string(),
        json!({"type":"teleport","to":"1555","correlation_id":"c2"}).to_string(),
        json!({"type":"send_presence","to":"15551234","presence":"composing"}).to_string(),
        json!({"type":"send_poll","to":"15551234","poll":{"name":"Q","values":["a","b"]},"correlation_id":"c3"}).to_string(),
    ] {
        queues.send("input", &body).await;
    }
    let poller = tokio::spawn(poll::poll_loop(
        queues.sqs.clone(),
        queues.url("input"),
        commands,
    ));
    let acks = queues.drain("output", 3).await;
    assert_eq!(
        acks[0],
        json!({"type":"command_ack","payload":{"correlation_id":"c1","command_type":"send_text","to":"15551234@s.whatsapp.net","from":"100:7@s.whatsapp.net","me_lid":"900@lid","ok":true,"message_id":"SENT"}})
    );
    assert_eq!(
        acks[1],
        json!({"type":"command_ack","payload":{"correlation_id":"c2","command_type":"teleport","to":"1555@s.whatsapp.net","from":"100:7@s.whatsapp.net","me_lid":"900@lid","ok":false,"error":"Unknown command type: teleport"}})
    );
    assert_eq!(acks[2]["payload"]["message_secret"], "AQID");
    assert_eq!(acks.len(), 3);
    // Failed and malformed commands were deleted too.
    assert!(queues.drain("input", 0).await.is_empty());
    poller.abort();
    let calls = fake.calls.lock().unwrap();
    let Call::Send {
        jid,
        content: Content::Text(text),
        options,
        ..
    } = &calls[0]
    else {
        panic!("{calls:?}")
    };
    assert_eq!(jid, "15551234@s.whatsapp.net");
    assert_eq!(text.text, "hi");
    // The cached disappearing-messages duration is applied.
    assert_eq!(options.ephemeral_expiration, Some(86400));
    assert!(matches!(&calls[1], Call::Subscribe(j) if j == "15551234@s.whatsapp.net"));
    assert!(
        matches!(&calls[2], Call::Presence(Presence::Composing, j) if j == "15551234@s.whatsapp.net")
    );
    assert!(
        matches!(&calls[3], Call::Send { content: Content::Poll(p), options, .. } if p.values == ["a", "b"] && options.ephemeral_expiration == Some(86400))
    );
}

#[tokio::test]
async fn media_reactions_receipts_and_raw_bodies_become_library_calls() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    for cmd in [
        json!({"type":"send_media","to":"1555","media":{"type":"image","data_base64":"/9j/","mimetype":"image/jpeg"},"message":{"text":"caption"}}),
        json!({"type":"send_reaction","to":"1555","reaction":"👍","message_key":{"id":"M1"}}),
        json!({"type":"send_read_receipt","to":"1555","message_keys":[{"id":"M1"},{"id":"M2","fromMe":true}]}),
        json!({"type":"send_edit","to":"1555","text":"fixed","message_key":{"id":"M3"}}),
        json!({"type":"raw","to":"1555","body":{"text":"once","viewOnce":true},"options":{"quoted":{"key":{"id":"Q"}}}}),
    ] {
        commands.dispatch(&cmd).await.unwrap();
    }
    let error = commands
        .dispatch(&json!({"type":"send_reaction","to":"1555","reaction":"x"}))
        .await
        .unwrap_err();
    assert_eq!(
        error.0,
        "send_reaction requires \"message_key\" with at least an \"id\" field"
    );
    let calls = fake.calls.lock().unwrap();
    let Call::Send {
        content: Content::Media(request),
        ..
    } = &calls[0]
    else {
        panic!()
    };
    assert!(matches!(&request.input, Input::Bytes(b) if b.as_ref() == [0xff, 0xd8, 0xff]));
    let Payload::Image(image) = &request.payload else {
        panic!()
    };
    assert_eq!(image.caption.as_deref(), Some("caption"));
    assert_eq!(image.mimetype.as_deref(), Some("image/jpeg"));
    let Call::Send {
        content: Content::Reaction(reaction),
        ..
    } = &calls[1]
    else {
        panic!()
    };
    let key = reaction.key.as_ref().unwrap();
    assert_eq!(key.remote_jid.as_deref(), Some("1555@s.whatsapp.net"));
    assert_eq!(key.from_me, Some(false));
    let Call::Read(keys) = &calls[2] else {
        panic!()
    };
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[1].from_me, Some(true));
    let Call::Send { modifiers, .. } = &calls[3] else {
        panic!()
    };
    // Edits default to the caller's own message.
    assert_eq!(modifiers.edit.as_ref().unwrap().from_me, Some(true));
    let Call::Send {
        modifiers, options, ..
    } = &calls[4]
    else {
        panic!()
    };
    assert!(modifiers.view_once);
    // A quoted message without content is stripped before sending.
    assert!(options.quoted.is_none());
}

#[tokio::test]
async fn fifo_output_groups_by_chat_and_drops_redelivered_events() {
    let queues = Queues::start(&[("output.fifo", true)]).await;
    let output = Output::new(queues.sqs.clone(), queues.url("output.fifo"));
    let event = |id: &str, status: u32| json!({"id":id,"type":"baileys_event","event":"messages.update","meta":{},"payload":[{"key":{"remoteJid":"1@s.whatsapp.net","id":"M"},"update":{"status":status}}]});
    output.send(&event("a", 3)).await;
    output.send(&event("b", 3)).await;
    output.send(&event("c", 4)).await;
    let received = queues.drain("output.fifo", 2).await;
    assert_eq!(received.len(), 2);
    assert_eq!(received[0]["id"], "a");
    assert_eq!(received[1]["id"], "c");
}

#[tokio::test]
async fn http_endpoint_authenticates_validates_and_dispatches() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let serve = |commands: Commands| async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let router = http::router(http::Endpoint {
            commands,
            auth_token: Some("secret".into()),
        });
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        base
    };
    let base = serve(commands(&queues, "output", Some(fake.clone()), &dir)).await;
    let client = reqwest::Client::new();
    let call = |method: reqwest::Method, path: &str, token: Option<&str>, body: Option<&str>| {
        let mut request = client.request(method, format!("{base}{path}"));
        if let Some(token) = token {
            request = request.header("Authorization", format!("Bearer {token}"));
        }
        if let Some(body) = body {
            request = request.body(body.to_owned());
        }
        async move {
            let response = request.send().await.unwrap();
            let status = response.status().as_u16();
            (status, response.json::<Value>().await.unwrap())
        }
    };
    use reqwest::Method;
    assert_eq!(
        call(Method::GET, "/health", None, None).await,
        (200, json!({"ok":true,"connected":true}))
    );
    assert_eq!(call(Method::GET, "/commands", None, None).await.0, 404);
    assert_eq!(
        call(Method::POST, "/commands", None, Some("{}")).await,
        (401, json!({"ok":false,"error":"Unauthorized"}))
    );
    assert_eq!(
        call(Method::POST, "/commands", Some("wrong"), Some("{}"))
            .await
            .0,
        401
    );
    assert_eq!(
        call(Method::POST, "/commands", Some("secret"), Some("{nope")).await,
        (400, json!({"ok":false,"error":"Invalid JSON body"}))
    );
    assert_eq!(
        call(
            Method::POST,
            "/commands",
            Some("secret"),
            Some(r#"{"type":"send_text"}"#)
        )
        .await,
        (
            400,
            json!({"ok":false,"error":"Command must include \"type\" and \"to\""})
        )
    );
    assert_eq!(
        call(
            Method::POST,
            "/commands",
            Some("secret"),
            Some(r#"{"type":"send_presence","to":"1","presence":"away"}"#)
        )
        .await,
        (
            400,
            json!({"ok":false,"error":"Invalid presence: away. Must be one of composing, recording, paused"})
        )
    );
    assert_eq!(
        call(
            Method::POST,
            "/commands",
            Some("secret"),
            Some(r#"{"type":"send_text","to":"1","text":"hello"}"#)
        )
        .await,
        (200, json!({"ok":true}))
    );
    assert_eq!(fake.calls.lock().unwrap().len(), 1);
    let base = serve(commands(&queues, "output", None, &dir)).await;
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{base}/commands"))
        .header("Authorization", "Bearer secret")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 503);
    let health: Value = client
        .get(format!("{base}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health, json!({"ok":true,"connected":false}));
}

/// A key WhatsApp delivers to this device stays here: a queue consumer gets the
/// rest of the message, and a poll's `messageSecret`.
#[tokio::test]
async fn key_material_is_not_published() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let mut settings = Settings::from_env().unwrap();
    settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
    let app = WhatsAppLoop {
        settings,
        store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
        version: [2, 3000, 1],
        commands,
        storage: None,
        missing: Default::default(),
        shutdown: tokio::sync::watch::channel(false).1,
        pairing_code_sent: Default::default(),
    };
    let sender_key = || proto::message::SenderKeyDistributionMessage {
        group_id: Some("1@g.us".into()),
        axolotl_sender_key_distribution_message: Some(b"SENDERKEY".to_vec()),
    };
    let share = proto::Message {
        protocol_message: Some(Box::new(proto::message::ProtocolMessage {
            r#type: Some(proto::message::protocol_message::Type::AppStateSyncKeyShare as i32),
            app_state_sync_key_share: Some(proto::message::AppStateSyncKeyShare {
                keys: vec![proto::message::AppStateSyncKey {
                    key_data: Some(proto::message::AppStateSyncKeyData {
                        key_data: Some(b"APPSTATEKEY".to_vec()),
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
            }),
            ..Default::default()
        })),
        ..Default::default()
    };
    let root_key = || proto::GroupRootKeyShare {
        keys: vec![proto::GroupRootKeyShareEntry {
            group_root_key: Some(b"GROUPROOTKEY".to_vec()),
            ..Default::default()
        }],
    };
    let newer = proto::Message {
        conversation: Some("newer".into()),
        group_root_key_share: Some(Box::new(root_key())),
        root_secret_distribute_message: Some(Default::default()),
        protocol_message: Some(Box::new(proto::message::ProtocolMessage {
            group_root_key_share: Some(root_key()),
            shared_device_contact_hash_key_share: Some(Default::default()),
            ..Default::default()
        })),
        ..Default::default()
    };
    let group_text = proto::Message {
        conversation: Some("hello".into()),
        sender_key_distribution_message: Some(sender_key()),
        fast_ratchet_key_sender_key_distribution_message: Some(sender_key()),
        message_context_info: Some(proto::MessageContextInfo {
            message_secret: Some(b"SECRET".to_vec()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let wrapped = proto::Message {
        device_sent_message: Some(Box::new(proto::message::DeviceSentMessage {
            destination_jid: Some("1@g.us".into()),
            message: Some(Box::new(proto::Message {
                sender_key_distribution_message: Some(sender_key()),
                ..Default::default()
            })),
            ..Default::default()
        })),
        ..Default::default()
    };
    let messages = [share, group_text, wrapped, newer]
        .into_iter()
        .enumerate()
        .map(|(i, message)| proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                remote_jid: Some("1@g.us".into()),
                from_me: Some(false),
                id: Some(format!("M{i}")),
                participant: None,
            }),
            message: Some(message),
            ..Default::default()
        })
        .collect();
    app.forward(
        fake.as_ref(),
        &Event::MessagesUpserted(baileys_rs::messages::own::Upsert {
            messages,
            kind: baileys_rs::messages::own::UpsertKind::Notify,
            request_id: None,
            metadata: vec![],
            metadata_indices: vec![],
            runtime_fields: vec![],
            receipt: Default::default(),
        }),
    )
    .await;
    let events = queues.drain("output", 1).await;
    let text = events[0].to_string();
    for field in [
        "appStateSyncKeyShare",
        "senderKeyDistributionMessage",
        "fastRatchetKeySenderKeyDistributionMessage",
        "groupRootKeyShare",
        "rootSecretDistributeMessage",
        "sharedDeviceContactHashKeyShare",
    ] {
        assert!(!text.contains(field), "{field} published: {text}");
    }
    let messages = &events[0]["payload"]["messages"];
    assert_eq!(messages.as_array().unwrap().len(), 4);
    assert_eq!(messages[3]["message"]["conversation"], "newer");
    assert_eq!(
        messages[0]["message"]["protocolMessage"]["type"],
        "APP_STATE_SYNC_KEY_SHARE"
    );
    assert_eq!(messages[1]["message"]["conversation"], "hello");
    assert!(messages[1]["message"]["messageContextInfo"]["messageSecret"].is_string());
    assert_eq!(
        messages[2]["message"]["deviceSentMessage"]["destinationJid"],
        "1@g.us"
    );
}

/// A status's `statusKind` and `isGroupStatus` reach the output, as
/// upstream 7.3.1's `WAMessage` carries them; a plain message has neither.
#[tokio::test]
async fn status_fields_are_forwarded() {
    use baileys_rs::messages::status::{StatusInfo, StatusKind};
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let mut settings = Settings::from_env().unwrap();
    settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
    let app = WhatsAppLoop {
        settings,
        store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
        version: [2, 3000, 1],
        commands: commands.clone(),
        storage: None,
        missing: Default::default(),
        shutdown: tokio::sync::watch::channel(false).1,
        pairing_code_sent: Default::default(),
    };
    let message = |chat: &str, id: &str| proto::WebMessageInfo {
        key: Some(proto::MessageKey {
            remote_jid: Some(chat.into()),
            from_me: Some(false),
            id: Some(id.into()),
            participant: Some("2@s.whatsapp.net".into()),
        }),
        message_timestamp: Some(1_700_000_000),
        message: Some(proto::Message {
            conversation: Some("status".into()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let metadata = |status: StatusInfo| baileys_rs::messages::EnvelopeMetadata {
        key_metadata: Default::default(),
        category: None,
        retry_count: None,
        author: "2@s.whatsapp.net".into(),
        sender: "status@broadcast".into(),
        protobuf: false,
        plain_context_info: false,
        status,
    };
    app.forward(
        fake.as_ref(),
        &Event::MessagesUpserted(baileys_rs::messages::own::Upsert {
            messages: vec![
                message("status@broadcast", "PERSONAL"),
                message("1@g.us", "GROUP"),
                message("1@g.us", "PLAIN"),
            ],
            kind: baileys_rs::messages::own::UpsertKind::Notify,
            request_id: None,
            metadata: vec![
                metadata(StatusInfo {
                    status_kind: Some(StatusKind::Personal),
                    is_group_status: false,
                }),
                metadata(StatusInfo {
                    status_kind: Some(StatusKind::Group),
                    is_group_status: true,
                }),
                metadata(StatusInfo::default()),
            ],
            metadata_indices: vec![],
            runtime_fields: vec![],
            receipt: Default::default(),
        }),
    )
    .await;
    let events = queues.drain("output", 1).await;
    let messages = events[0]["payload"]["messages"].as_array().unwrap();
    assert_eq!(messages[0]["statusKind"], "personal");
    assert!(messages[0].get("isGroupStatus").is_none());
    assert_eq!(messages[1]["statusKind"], "group");
    assert_eq!(messages[1]["isGroupStatus"], true);
    assert!(messages[2].get("statusKind").is_none());
    assert!(messages[2].get("isGroupStatus").is_none());
}

#[tokio::test]
async fn events_are_forwarded_with_metadata_media_and_ephemeral_learning() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let mut settings = Settings::from_env().unwrap();
    settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
    let app = WhatsAppLoop {
        settings,
        store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
        version: [2, 3000, 1],
        commands: commands.clone(),
        storage: None,
        missing: Default::default(),
        shutdown: tokio::sync::watch::channel(false).1,
        pairing_code_sent: Default::default(),
    };
    let key = proto::MessageKey {
        remote_jid: Some("1@s.whatsapp.net".into()),
        from_me: Some(false),
        id: Some("IMG".into()),
        participant: None,
    };
    let image = proto::WebMessageInfo {
        key: Some(key.clone()),
        message_timestamp: Some(1_700_000_000),
        message: Some(proto::Message {
            image_message: Some(Box::new(proto::message::ImageMessage {
                mimetype: Some("image/jpeg".into()),
                media_key: Some(vec![1, 2, 3]),
                context_info: Some(Box::new(proto::ContextInfo {
                    expiration: Some(604800),
                    ..Default::default()
                })),
                ..Default::default()
            })),
            ..Default::default()
        }),
        ..Default::default()
    };
    let received = baileys_rs::messages::EnvelopeMetadata {
        key_metadata: Default::default(),
        category: None,
        retry_count: None,
        author: "1@s.whatsapp.net".into(),
        sender: "1@s.whatsapp.net".into(),
        protobuf: false,
        plain_context_info: false,
        status: Default::default(),
    };
    let mut sent = image.clone();
    sent.key = Some(proto::MessageKey {
        id: Some("SENT".into()),
        from_me: Some(true),
        ..key.clone()
    });
    app.forward(
        fake.as_ref(),
        &Event::MessagesUpserted(baileys_rs::messages::own::Upsert {
            messages: vec![image],
            kind: baileys_rs::messages::own::UpsertKind::Notify,
            request_id: None,
            metadata: vec![received],
            metadata_indices: vec![],
            runtime_fields: vec![],
            receipt: Default::default(),
        }),
    )
    .await;
    // Our own send: no receive metadata.
    app.forward(
        fake.as_ref(),
        &Event::MessagesUpserted(baileys_rs::messages::own::Upsert {
            messages: vec![sent],
            kind: baileys_rs::messages::own::UpsertKind::Append,
            request_id: None,
            metadata: vec![],
            metadata_indices: vec![],
            runtime_fields: vec![],
            receipt: Default::default(),
        }),
    )
    .await;
    app.forward(fake.as_ref(), &Event::Online(true)).await;
    app.forward(
        fake.as_ref(),
        &Event::MessagesUpdated(vec![baileys_rs::receipts::MessageUpdate {
            key,
            status: proto::web_message_info::Status::Read,
        }]),
    )
    .await;
    // Business chat assignment events (track 10) pass through as upstream's.
    app.forward(
        fake.as_ref(),
        &Event::AgentUpdated(baileys_rs::app_state::BusinessAgentUpdate {
            agent: baileys_rs::app_state::BusinessAgent {
                id: "desk".into(),
                name: "Desk".into(),
                device_id: 2,
                deleted: false,
                is_me: false,
            },
            removed: true,
        }),
    )
    .await;
    app.forward(
        fake.as_ref(),
        &Event::ChatAssignmentUpdated(baileys_rs::app_state::ChatAssignmentUpdate {
            jid: "1@s.whatsapp.net".into(),
            agent_id: String::new(),
        }),
    )
    .await;
    let events = queues.drain("output", 5).await;
    assert_eq!(events.len(), 5, "connection.update is not forwarded");
    assert_eq!(events[3]["event"], "agent.update");
    assert_eq!(
        events[3]["payload"],
        json!({"id":"desk","name":"Desk","deviceId":2,"deleted":false,"isMe":false,"removed":true})
    );
    assert_eq!(events[4]["event"], "chat-assignment.update");
    assert_eq!(
        events[4]["payload"],
        json!({"jid":"1@s.whatsapp.net","agentId":""})
    );
    let upsert = &events[0];
    assert_eq!(upsert["type"], "baileys_event");
    assert_eq!(upsert["event"], "messages.upsert");
    assert!(
        upsert["id"]
            .as_str()
            .unwrap()
            .starts_with("messages.upsert-")
    );
    assert_eq!(
        upsert["meta"],
        json!({"messages":[{"message_id":"IMG","from":"1@s.whatsapp.net","direction":"incoming","has_media":true,"timestamp":1700000000}],"type":"notify"})
    );
    assert_eq!(
        upsert["payload"]["messages"][0]["_media"],
        json!({"type":"image","mimetype":"image/jpeg","data_base64":"/9j/","storage":"base64"})
    );
    // Bytes in the message are base64, as the TypeScript connector sends them.
    assert_eq!(
        upsert["payload"]["messages"][0]["message"]["imageMessage"]["mediaKey"],
        "AQID"
    );
    // The TypeScript connector downloads its own sent media too, but the
    // protobufjs message's JSON leaves `_media` out.
    let own = &events[1];
    assert_eq!(own["meta"]["messages"][0]["has_media"], true);
    assert_eq!(own["meta"]["messages"][0]["direction"], "outgoing");
    assert!(own["payload"]["messages"][0].get("_media").is_none());
    assert_eq!(
        events[2]["meta"],
        json!({"updates":[{"message_id":"IMG","status":4}]})
    );
    // The message's context info revealed the chat's setting.
    assert_eq!(
        commands.ephemeral.get("1@s.whatsapp.net"),
        Some(json!(604800))
    );
}

#[test]
fn rusticmq_reads_the_elasticmq_configuration_used_by_compose() {
    let config = rusticmq::config::AppConfig::load(
        Some(std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/elasticmq.conf"
        ))),
        0,
    )
    .unwrap();
    let names: Vec<_> = config.queues.iter().map(|q| q.name.as_str()).collect();
    assert!(
        names.contains(&"input-queue") && names.contains(&"output-queue"),
        "{names:?}"
    );
}

#[tokio::test]
async fn slow_event_handling_does_not_drop_events() {
    let (sender, receiver) = tokio::sync::broadcast::channel(4);
    let mut queue = baileys_sqs::app::queue(receiver);
    tokio::task::yield_now().await;
    let mut received = 0;
    for i in 0..64 {
        sender.send(Event::Online(i % 2 == 0)).unwrap();
        sender
            .send(Event::Node(baileys_rs::binary::BinaryNode::new("iq")))
            .unwrap();
        // Let the pump drain the broadcast slots, as the socket's emitter does
        // between stanzas; the consumer below has not read anything yet.
        tokio::task::yield_now().await;
    }
    drop(sender);
    while let Some(event) = queue.recv().await {
        assert!(matches!(event, Event::Online(_)));
        received += 1;
    }
    assert_eq!(received, 64);
}

#[tokio::test]
async fn votes_use_the_cached_poll_and_the_chat_addressing_mode() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let poll = proto::WebMessageInfo {
        message: Some(proto::Message {
            poll_creation_message_v3: Some(Box::new(proto::message::PollCreationMessage {
                name: Some("T&C".into()),
                // A single-choice poll.
                selectable_options_count: Some(1),
                options: ["Yes, I accept", "No"]
                    .map(|name| proto::message::poll_creation_message::Option {
                        option_name: Some(name.into()),
                        ..Default::default()
                    })
                    .to_vec(),
                ..Default::default()
            })),
            message_context_info: Some(proto::MessageContextInfo {
                message_secret: Some(vec![4; 32]),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    commands.polls.learn(
        &poll,
        &json!({"remoteJid":"777@lid","remoteJidAlt":"15551234@s.whatsapp.net","fromMe":false,"id":"P1","addressingMode":"lid"}),
    );
    commands
        .dispatch(&json!({"type":"vote_poll","to":"15551234","message_key":{"id":"P1"},"selected_options":["Yes, I accept"],"correlation_id":"v1"}))
        .await
        .unwrap();
    for (cmd, error) in [
        (
            json!({"type":"vote_poll","to":"15551234","message_key":{"id":"P1"},"selected_options":["Maybe"]}),
            "vote_poll: \"Maybe\" is not an option of poll P1 (Yes, I accept, No)",
        ),
        (
            json!({"type":"vote_poll","to":"15551234","message_key":{"id":"P1"},"selected_options":["Yes, I accept","No"]}),
            "vote_poll: poll P1 allows at most 1 selected option(s), got 2",
        ),
        (
            json!({"type":"vote_poll","to":"15551234","message_key":{"id":"P2"},"selected_options":[]}),
            "vote_poll: poll P2 was not seen by this connector; pass its \"message_secret\"",
        ),
        (
            json!({"type":"vote_poll","to":"15551234","message_key":{"id":"P1"}}),
            "vote_poll requires \"selected_options\" (array of option names, empty to withdraw the vote)",
        ),
    ] {
        assert_eq!(commands.dispatch(&cmd).await.unwrap_err().0, error);
    }
    // Our own group poll: its key has no addressing mode, so the group's is used.
    commands.polls.learn(
        &poll,
        &json!({"remoteJid":"1203@g.us","fromMe":true,"id":"P4"}),
    );
    commands
        .dispatch(&json!({"type":"vote_poll","to":"1203@g.us","message_key":{"id":"P4"},"selected_options":["No"]}))
        .await
        .unwrap();
    // An unseen poll, with the secret from the caller, in a phone-number chat.
    commands
        .dispatch(&json!({"type":"vote_poll","to":"15551234","message_key":{"id":"P3","remoteJid":"15551234@s.whatsapp.net"},"selected_options":[],"message_secret":"BAQE"}))
        .await
        .unwrap();
    let acks = queues.drain("output", 1).await;
    assert_eq!(
        acks[0],
        json!({"type":"command_ack","payload":{"correlation_id":"v1","command_type":"vote_poll","to":"15551234@s.whatsapp.net","from":"100:7@s.whatsapp.net","me_lid":"900@lid","ok":true,"message_id":"SENT","poll_creator_jid":"777@lid","voter_jid":"900@lid"}})
    );
    let calls = fake.calls.lock().unwrap();
    let Call::Send {
        jid,
        content: Content::PollVote(vote),
        ..
    } = &calls[0]
    else {
        panic!("{calls:?}")
    };
    assert_eq!(jid, "15551234@s.whatsapp.net");
    assert_eq!(
        vote.poll_key,
        proto::MessageKey {
            remote_jid: Some("777@lid".into()),
            from_me: Some(false),
            id: Some("P1".into()),
            participant: None,
        }
    );
    assert_eq!(
        (vote.poll_creator_jid.as_str(), vote.voter_jid.as_str()),
        ("777@lid", "900@lid")
    );
    assert_eq!(vote.message_secret, vec![4; 32]);
    assert_eq!(vote.selected_options, ["Yes, I accept"]);
    let Call::Send {
        jid,
        content: Content::PollVote(vote),
        ..
    } = &calls[1]
    else {
        panic!("{calls:?}")
    };
    assert_eq!(jid, "1203@g.us");
    assert_eq!(
        (vote.poll_creator_jid.as_str(), vote.voter_jid.as_str()),
        ("900@lid", "900@lid")
    );
    assert_eq!(vote.poll_key.from_me, Some(true));
    let Call::Send {
        content: Content::PollVote(vote),
        ..
    } = &calls[2]
    else {
        panic!("{calls:?}")
    };
    assert_eq!(
        (vote.poll_creator_jid.as_str(), vote.voter_jid.as_str()),
        ("15551234@s.whatsapp.net", "100@s.whatsapp.net")
    );
    assert_eq!(vote.message_secret, vec![4, 4, 4]);
    assert!(vote.selected_options.is_empty());
    assert_eq!(calls.len(), 3);
}

#[tokio::test]
async fn resends_are_requested_from_the_phone_for_each_key() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    commands
        .dispatch(&json!({"type":"request_resend","to":"777@lid","correlation_id":"r1","message_keys":[{"id":"A"},{"id":"PENDING","fromMe":true}]}))
        .await
        .unwrap();
    let error = commands
        .dispatch(&json!({"type":"request_resend","to":"777@lid"}))
        .await
        .unwrap_err();
    assert_eq!(
        error.0,
        "request_resend requires \"message_keys\" (array) or \"message_key\" (single), each with an \"id\" field"
    );
    let acks = queues.drain("output", 1).await;
    assert_eq!(
        acks[0],
        json!({"type":"command_ack","payload":{"correlation_id":"r1","command_type":"request_resend","to":"777@lid","from":"100:7@s.whatsapp.net","me_lid":"900@lid","ok":true,"message_id":null,"request_ids":["REQ-A",null]}})
    );
    let calls = fake.calls.lock().unwrap();
    let keys: Vec<_> = calls
        .iter()
        .map(|c| match c {
            Call::Resend(key) => key.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(
        keys,
        [
            proto::MessageKey {
                remote_jid: Some("777@lid".into()),
                from_me: Some(false),
                id: Some("A".into()),
                participant: None,
            },
            proto::MessageKey {
                remote_jid: Some("777@lid".into()),
                from_me: Some(true),
                id: Some("PENDING".into()),
                participant: None,
            },
        ]
    );
}

#[test]
fn a_failed_session_import_leaves_no_database_behind() {
    let dir = tempfile::tempdir().unwrap();
    let source = baileys_rs::auth::SqliteAuthStore::in_memory().unwrap();
    source.load_credentials().unwrap();
    let folder = dir.path().join("session");
    source.export_baileys_folder(&folder).unwrap();
    // A lossy name the importer cannot map back to an id.
    std::fs::write(folder.join("session-a__b.json"), "{}").unwrap();
    let db = SessionDb::File(folder.join("auth.sqlite3"));
    assert!(baileys_sqs::app::open_session(&db).is_err());
    assert!(!folder.join("auth.sqlite3").exists());
    std::fs::remove_file(folder.join("session-a__b.json")).unwrap();
    std::fs::write(folder.join("ephemeral-cache.json"), "{}").unwrap();
    let store = baileys_sqs::app::open_session(&db).unwrap();
    assert_eq!(
        store.load_credentials().unwrap().registration_id,
        source.load_credentials().unwrap().registration_id
    );
}

/// Rust-only: on shutdown the connector closes the connection and still
/// publishes every event received before the close.
#[tokio::test]
async fn shutdown_publishes_the_queued_events_before_returning() {
    use baileys_rs::{messages::own::UpsertKind, socket::ConnectionState};
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let mut settings = Settings::from_env().unwrap();
    settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
    let (shutdown, shutdown_receiver) = tokio::sync::watch::channel(false);
    let app = WhatsAppLoop {
        settings,
        store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
        version: [2, 3000, 1],
        commands,
        storage: None,
        missing: Default::default(),
        shutdown: shutdown_receiver,
        pairing_code_sent: Default::default(),
    };
    let (events, receiver) = tokio::sync::broadcast::channel(64);
    let text = |id: &str| {
        Event::MessagesUpserted(baileys_rs::messages::own::Upsert {
            messages: vec![proto::WebMessageInfo {
                key: Some(proto::MessageKey {
                    remote_jid: Some("1@s.whatsapp.net".into()),
                    from_me: Some(false),
                    id: Some(id.into()),
                    participant: None,
                }),
                message_timestamp: Some(1_700_000_000),
                message: Some(proto::Message {
                    conversation: Some(format!("text {id}")),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            kind: UpsertKind::Notify,
            request_id: None,
            metadata: vec![],
            metadata_indices: vec![],
            runtime_fields: vec![],
            receipt: Default::default(),
        })
    };
    // The socket's close emits Closed after the events already emitted.
    let closer = events.clone();
    let close = move || -> futures_util::future::BoxFuture<'static, ()> {
        let closer = closer.clone();
        Box::pin(async move {
            closer
                .send(Event::Connection(ConnectionState::Closed {
                    code: 428,
                    message: "Connection Closed".into(),
                    initiated_by: None,
                }))
                .unwrap();
        })
    };
    for i in 0..5 {
        events.send(text(&format!("M{i}"))).unwrap();
    }
    shutdown.send(true).unwrap();
    let closed = app.handle_events(fake.as_ref(), receiver, &close).await;
    assert_eq!(closed, Some((428, "Connection Closed".into())));
    let published = queues.drain("output", 5).await;
    let ids: Vec<_> = published
        .iter()
        .filter(|e| e["event"] == "messages.upsert")
        .map(|e| {
            e["payload"]["messages"][0]["key"]["id"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(ids, ["M0", "M1", "M2", "M3", "M4"]);
}

/// Rust-only: an unlinked session registers again on every reconnect, so a
/// code per connection would run into WhatsApp's limit on link attempts.
#[tokio::test]
async fn one_pairing_code_is_requested_however_often_the_connection_restarts() {
    one_pairing_code_request(false).await;
}
/// A refused request counts towards the limit as well.
#[tokio::test]
async fn a_refused_pairing_code_is_not_requested_again() {
    one_pairing_code_request(true).await;
}
async fn one_pairing_code_request(refuse_pairing_code: bool) {
    use baileys_rs::socket::ConnectionState;
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake {
        refuse_pairing_code,
        ..Default::default()
    });
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let mut settings = Settings::from_env().unwrap();
    settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
    settings.use_pairing_code = true;
    settings.phone_number = Some("15550000001".into());
    let app = WhatsAppLoop {
        settings,
        store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
        version: [2, 3000, 1],
        commands,
        storage: None,
        missing: Default::default(),
        shutdown: tokio::sync::watch::channel(false).1,
        pairing_code_sent: Default::default(),
    };
    let close = || -> futures_util::future::BoxFuture<'static, ()> { Box::pin(async {}) };
    for _ in 0..3 {
        let (events, receiver) = tokio::sync::broadcast::channel(64);
        events.send(Event::Qr("first".into())).unwrap();
        events.send(Event::Qr("refreshed".into())).unwrap();
        events
            .send(Event::Connection(ConnectionState::Closed {
                code: 408,
                message: "QR refs attempts ended".into(),
                initiated_by: None,
            }))
            .unwrap();
        app.handle_events(fake.as_ref(), receiver, &close).await;
    }
    {
        let calls = fake.calls.lock().unwrap();
        assert!(
            matches!(calls.as_slice(), [Call::PairingCode(phone)] if phone == "15550000001"),
            "{calls:?}"
        );
    }
    // QR codes keep coming, so a refused code leaves a way to link.
    let sent = queues
        .drain("output", 6 + usize::from(!refuse_pairing_code))
        .await;
    let of = |kind: &str| sent.iter().filter(|body| body["type"] == kind).count();
    assert_eq!(of("qr"), 6);
    assert_eq!(of("pairing_code"), usize::from(!refuse_pairing_code));
}

/// A chat from a history sync can list its group's root keys.
#[test]
fn group_root_keys_are_removed_from_synced_chats() {
    use baileys_rs::proto_json::JsonField;
    let mut chat = proto::Conversation {
        id: "1@g.us".into(),
        group_root_keys: vec![proto::GroupRootKey {
            root_key: Some(b"GROUPROOTKEY".to_vec()),
            ..Default::default()
        }],
        ..Default::default()
    }
    .to_value();
    assert!(chat.get("groupRootKeys").is_some());
    baileys_sqs::output::strip_key_material(&mut chat);
    assert_eq!(chat["id"], "1@g.us");
    assert!(chat.get("groupRootKeys").is_none());
}

/// Bytes that embed a whole message can carry its keys past the filter.
#[test]
fn embedded_messages_are_removed_as_bytes() {
    use baileys_rs::proto_json::JsonField;
    use proto::message::peer_data_operation_request_response_message as response;
    let mut message = proto::Message {
        image_message: Some(Box::new(proto::message::ImageMessage {
            media_key: Some(b"IMAGEKEY".to_vec()),
            ..Default::default()
        })),
        protocol_message: Some(Box::new(proto::message::ProtocolMessage {
            history_sync_notification: Some(proto::message::HistorySyncNotification {
                chunk_order: Some(1),
                media_key: Some(b"HISTORYKEY".to_vec()),
                initial_hist_bootstrap_inline_payload: Some(b"HISTORY".to_vec()),
                ..Default::default()
            }),
            peer_data_operation_request_response_message: Some(
                proto::message::PeerDataOperationRequestResponseMessage {
                    stanza_id: Some("REQUEST".into()),
                    peer_data_operation_result: vec![response::PeerDataOperationResult {
                        placeholder_message_resend_response: Some(
                            response::peer_data_operation_result::PlaceholderMessageResendResponse {
                                web_message_info_bytes: Some(b"MESSAGE".to_vec()),
                            },
                        ),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            ),
            ..Default::default()
        })),
        ..Default::default()
    }
    .to_value();
    let text = message.to_string();
    assert!(text.contains("initialHistBootstrapInlinePayload"));
    assert!(text.contains("webMessageInfoBytes"));
    baileys_sqs::output::strip_key_material(&mut message);
    let text = message.to_string();
    assert!(
        !text.contains("initialHistBootstrapInlinePayload"),
        "{text}"
    );
    assert!(!text.contains("webMessageInfoBytes"), "{text}");
    // The rest of both messages stays, and so does the key of other media.
    assert!(message["imageMessage"].get("mediaKey").is_some());
    let protocol = &message["protocolMessage"];
    assert!(
        protocol["historySyncNotification"]
            .get("mediaKey")
            .is_none()
    );
    assert_eq!(protocol["historySyncNotification"]["chunkOrder"], 1);
    assert_eq!(
        protocol["peerDataOperationRequestResponseMessage"]["stanzaId"],
        "REQUEST"
    );
}

/// Rust-only: when the connector restarted while a scheduled message waited,
/// the key goes out (`scheduled-message.key`, its key kept), and
/// `decrypt_scheduled` reveals the placeholder the consumer kept, published
/// as the socket's own reveal.
#[tokio::test]
async fn a_kept_scheduled_placeholder_is_revealed_on_request() {
    use baileys_rs::{
        crypto,
        messages::{self, own::UpsertKind},
        scheduled,
        socket::ConnectionState,
    };
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use prost::Message as _;
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let mut settings = Settings::from_env().unwrap();
    settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
    let app = WhatsAppLoop {
        settings,
        store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
        version: [2, 3000, 1],
        commands: commands.clone(),
        storage: None,
        missing: Default::default(),
        shutdown: tokio::sync::watch::channel(false).1,
        pairing_code_sent: Default::default(),
    };
    let reveal_key = [7u8; 32];
    let iv = [9u8; 12];
    let secret = vec![5u8; 32];
    let inner = proto::Message {
        conversation: Some("see you at nine".into()),
        ..Default::default()
    };
    let payload = crypto::aes_encrypt_gcm(&inner.encode_to_vec(), &reveal_key, &iv, &[]).unwrap();
    let placeholder = proto::WebMessageInfo {
        key: Some(proto::MessageKey {
            remote_jid: Some("100000000000002@lid".into()),
            from_me: Some(false),
            id: Some("SCHED1".into()),
            participant: None,
        }),
        message_timestamp: Some(1_700_000_000),
        push_name: Some("Sender".into()),
        message: Some(proto::Message {
            conditional_reveal_message: Some(Box::new(proto::message::ConditionalRevealMessage {
                enc_iv: Some(iv.to_vec()),
                enc_payload: Some(payload),
                reveal_key_id: Some("RKID1".into()),
                conditional_reveal_message_type: Some(
                    proto::message::conditional_reveal_message::ConditionalRevealMessageType::ScheduledMessage
                        as i32,
                ),
            })),
            // As live placeholders carry it: bytes, longs and an int.
            message_context_info: Some(proto::MessageContextInfo {
                device_list_metadata: Some(proto::DeviceListMetadata {
                    sender_key_hash: Some(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
                    sender_timestamp: Some(1_797_721_942),
                    recipient_key_hash: Some(vec![10, 9, 8, 7, 6, 5, 4, 3, 2, 1]),
                    recipient_timestamp: Some(1_797_367_971),
                    ..Default::default()
                }),
                device_list_metadata_version: Some(2),
                message_secret: Some(secret.clone()),
                ..Default::default()
            }),
            ..Default::default()
        }),
        status: Some(proto::web_message_info::Status::ServerAck as i32),
        ..Default::default()
    };
    let key_metadata = messages::KeyMetadata::from_key(&json!({
        "remoteJid": "100000000000002@lid",
        "remoteJidAlt": "15550000002@s.whatsapp.net",
        "addressingMode": "lid",
    }))
    .unwrap();
    let (events, receiver) = tokio::sync::broadcast::channel(64);
    events
        .send(Event::MessagesUpserted(messages::own::Upsert {
            messages: vec![placeholder],
            kind: UpsertKind::Notify,
            request_id: None,
            metadata: vec![messages::EnvelopeMetadata {
                key_metadata,
                category: None,
                retry_count: None,
                author: String::new(),
                sender: String::new(),
                protobuf: false,
                plain_context_info: false,
                status: Default::default(),
            }],
            metadata_indices: vec![],
            runtime_fields: vec![],
            receipt: Default::default(),
        }))
        .unwrap();
    events
        .send(Event::ScheduledMessage(scheduled::Notice::Key {
            chat: Some("15550000002@s.whatsapp.net".into()),
            reveal_key_id: "RKID1".into(),
            reveal_key: scheduled::RevealKey(reveal_key),
            timestamp: 1_700_000_600,
            own: false,
        }))
        .unwrap();
    let close = || -> futures_util::future::BoxFuture<'static, ()> { Box::pin(async {}) };
    let consumer = async {
        let first = queues.drain("output", 2).await;
        let upsert = first
            .iter()
            .find(|e| e["event"] == "messages.upsert")
            .unwrap();
        let key = first
            .iter()
            .find(|e| e["event"] == "scheduled-message.key")
            .unwrap();
        // The one event that keeps its key.
        assert_eq!(key["payload"]["revealKey"], STANDARD.encode(reveal_key));
        assert_eq!(key["payload"]["revealKeyId"], "RKID1");
        let mut kept = upsert["payload"]["messages"][0].clone();
        assert_eq!(
            kept["message"]["conditionalRevealMessage"]["conditionalRevealMessageType"],
            "SCHEDULED_MESSAGE"
        );
        // Runtime fields a consumer may keep with it.
        kept["broadcast"] = json!(false);
        kept["_media"] = json!(null);
        let command = |fields: Value| {
            let mut cmd = json!({
                "type": "decrypt_scheduled",
                "to": "100000000000002@lid",
                "correlation_id": "c1",
                "message": kept,
                "reveal_key": key["payload"]["revealKey"],
                "timestamp": key["payload"]["timestamp"],
            });
            cmd.as_object_mut()
                .unwrap()
                .extend(fields.as_object().unwrap().clone());
            cmd
        };
        // Refused without a correlation id, or with the wrong key; the key is never echoed.
        let error = commands
            .dispatch(&command(json!({"correlation_id": null})))
            .await
            .unwrap_err();
        assert!(error.0.contains("correlation_id"), "{}", error.0);
        let wrong = STANDARD.encode([8u8; 32]);
        let error = commands
            .dispatch(&command(
                json!({"correlation_id": "c0", "reveal_key": wrong}),
            ))
            .await
            .unwrap_err();
        assert!(!error.0.contains(&wrong), "{}", error.0);
        let mut broken = kept.clone();
        broken["message"] = json!("not a message");
        let error = commands
            .dispatch(&command(json!({"correlation_id": "c2", "message": broken})))
            .await
            .unwrap_err();
        assert!(
            error.0.contains("\"message\" is missing or invalid"),
            "{}",
            error.0
        );
        commands.dispatch(&command(json!({}))).await.unwrap();
        let published = queues.drain("output", 3).await;
        events
            .send(Event::Connection(ConnectionState::Closed {
                code: 428,
                message: "Connection Closed".into(),
                initiated_by: None,
            }))
            .unwrap();
        published
    };
    let (closed, published) =
        tokio::join!(app.handle_events(fake.as_ref(), receiver, &close), consumer);
    assert_eq!(closed, Some((428, "Connection Closed".into())));
    let ack = |id: &str| {
        published
            .iter()
            .find(|e| e["type"] == "command_ack" && e["payload"]["correlation_id"] == id)
            .unwrap_or_else(|| panic!("no ack {id}: {published:#?}"))
    };
    assert_eq!(ack("c0")["payload"]["ok"], false);
    assert_eq!(ack("c1")["payload"]["ok"], true);
    assert_eq!(ack("c1")["payload"]["revealed"], true);
    assert_eq!(ack("c1")["payload"]["message_id"], "SCHED1");
    let revealed = published
        .iter()
        .find(|e| e["event"] == "messages.upsert")
        .unwrap();
    assert_eq!(revealed["payload"]["type"], "notify");
    let message = &revealed["payload"]["messages"][0];
    assert_eq!(
        message["key"],
        json!({
            "remoteJid": "100000000000002@lid",
            "fromMe": false,
            "id": "SCHED1",
            "remoteJidAlt": "15550000002@s.whatsapp.net",
            "addressingMode": "lid",
        })
    );
    assert_eq!(message["message"]["conversation"], "see you at nine");
    // The placeholder's secret filled the missing one, written as upstream writes it.
    assert_eq!(
        message["message"]["messageContextInfo"]["messageSecret"],
        json!({"type": "Buffer", "data": secret})
    );
    assert_eq!(message["messageTimestamp"], 1_700_000_600);
    assert_eq!(message["pushName"], "Sender");
}

/// Rust-only: `decrypt_scheduled` fails, never acking success, without a
/// connection or while no event loop runs.
#[tokio::test]
async fn decrypt_scheduled_needs_a_connection_and_the_event_loop() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let cmd = json!({
        "type": "decrypt_scheduled",
        "to": "100000000000002@lid",
        "correlation_id": "c1",
        "message": {"key": {"remoteJid": "100000000000002@lid", "id": "X"}, "message": {}},
        "reveal_key": "AAAA",
    });
    // Counted under its own label.
    assert_eq!(
        baileys_sqs::telemetry::command_label(Some("decrypt_scheduled")),
        "decrypt_scheduled"
    );
    let unconnected = commands(&queues, "output", None, &dir);
    let error = unconnected.dispatch(&cmd).await.unwrap_err();
    assert!(error.0.contains("Socket not initialized"), "{}", error.0);
    let fake = Arc::new(Fake::default());
    let no_loop = commands(&queues, "output", Some(fake), &dir);
    let cmd = json!({
        "type": "decrypt_scheduled",
        "to": "100000000000002@lid",
        "correlation_id": "c2",
        "message": {
            "key": {"remoteJid": "100000000000002@lid", "fromMe": false, "id": "X"},
            "message": {"conditionalRevealMessage": {
                "encIv": "AAAAAAAAAAAAAAAA",
                "encPayload": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
                "revealKeyId": "R",
            }},
        },
        "reveal_key": "not base64!",
    });
    let error = no_loop.dispatch(&cmd).await.unwrap_err();
    assert!(error.0.contains("reveal_key"), "{}", error.0);
    let published = queues.drain("output", 2).await;
    for id in ["c1", "c2"] {
        let ack = published
            .iter()
            .find(|e| e["payload"]["correlation_id"] == id)
            .unwrap_or_else(|| panic!("no ack {id}: {published:#?}"));
        assert_eq!(ack["payload"]["ok"], false);
    }
}

/// Rust-only: a command may publish into the event loop's queue, but the
/// loop still ends when the connection's events do.
#[tokio::test]
async fn the_event_loop_ends_with_its_events_although_commands_can_publish() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let mut settings = Settings::from_env().unwrap();
    settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
    let app = WhatsAppLoop {
        settings,
        store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
        version: [2, 3000, 1],
        commands: commands(&queues, "output", Some(fake.clone()), &dir),
        storage: None,
        missing: Default::default(),
        shutdown: tokio::sync::watch::channel(false).1,
        pairing_code_sent: Default::default(),
    };
    let (events, receiver) = tokio::sync::broadcast::channel::<Event>(4);
    drop(events);
    let close = || -> futures_util::future::BoxFuture<'static, ()> { Box::pin(async {}) };
    let ended = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        app.handle_events(fake.as_ref(), receiver, &close),
    )
    .await;
    assert_eq!(ended, Ok(None));
}

/// Durable inbox: a kept message is confirmed only once the queue has it, and
/// a replayed one is published as a `messages.upsert`.
#[tokio::test]
async fn messages_are_confirmed_only_once_on_the_queue() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let key = proto::MessageKey {
        remote_jid: Some("1@s.whatsapp.net".into()),
        from_me: Some(false),
        id: Some("KEPT".into()),
        participant: None,
    };
    for (queue, sent) in [("output", true), ("missing", false)] {
        let (confirm, mut confirmed) = tokio::sync::mpsc::unbounded_channel();
        let upsert = baileys_rs::messages::own::Upsert {
            messages: vec![proto::WebMessageInfo {
                key: Some(key.clone()),
                message: Some(proto::Message {
                    conversation: Some("kept".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            receipt: baileys_rs::messages::own::Receipt::detached(&[7], confirm),
            ..Default::default()
        };
        let fake = Arc::new(Fake::default());
        let commands = commands(&queues, queue, Some(fake.clone()), &dir);
        let mut settings = Settings::from_env().unwrap();
        settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
        let app = WhatsAppLoop {
            settings,
            store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
            version: [2, 3000, 1],
            commands,
            storage: None,
            missing: Default::default(),
            shutdown: tokio::sync::watch::channel(false).1,
            pairing_code_sent: Default::default(),
        };
        let event = Event::MessagesReplayed(upsert);
        app.forward(fake.as_ref(), &event).await;
        drop(event);
        let confirmed: Vec<_> = std::iter::from_fn(|| confirmed.try_recv().ok()).collect();
        if sent {
            let events = queues.drain("output", 1).await;
            assert_eq!(events[0]["event"], "messages.upsert");
            assert_eq!(events[0]["payload"]["messages"][0]["key"]["id"], "KEPT");
            assert_eq!(confirmed, vec![7]);
        } else {
            assert!(
                confirmed.is_empty(),
                "confirmed a message the queue never took"
            );
        }
    }
}

/// `DECRYPT_ADDONS` sets the library's switch; off unless set.
#[tokio::test]
async fn decrypt_addons_sets_the_library_switch() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let app = |decrypt_addons: Option<bool>| {
        let mut settings = Settings::from_env().unwrap();
        if let Some(on) = decrypt_addons {
            settings.decrypt_addons = on;
        }
        settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
        WhatsAppLoop {
            settings,
            store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
            version: [2, 3000, 1],
            commands: commands(&queues, "output", None, &dir),
            storage: None,
            missing: Default::default(),
            shutdown: tokio::sync::watch::channel(false).1,
            pairing_code_sent: Default::default(),
        }
    };
    if std::env::var_os("DECRYPT_ADDONS").is_none() {
        assert!(!app(None).config().decrypt_addons);
    }
    assert!(app(Some(true)).config().decrypt_addons);
    assert!(!app(Some(false)).config().decrypt_addons);
}

/// `GROUP_HISTORY` sets both of the library's group history switches; on
/// unless `false`.
#[tokio::test]
async fn group_history_sets_both_library_switches() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let app = |group_history: Option<bool>| {
        let mut settings = Settings::from_env().unwrap();
        if let Some(on) = group_history {
            settings.group_history = on;
        }
        settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
        WhatsAppLoop {
            settings,
            store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
            version: [2, 3000, 1],
            commands: commands(&queues, "output", None, &dir),
            storage: None,
            missing: Default::default(),
            shutdown: tokio::sync::watch::channel(false).1,
            pairing_code_sent: Default::default(),
        }
    };
    let switches = |config: baileys_rs::socket::Config| {
        (
            config.receive_group_history,
            config.auto_import_group_history,
        )
    };
    if std::env::var_os("GROUP_HISTORY").is_none() {
        assert_eq!(switches(app(None).config()), (true, true));
    }
    assert_eq!(switches(app(Some(true)).config()), (true, true));
    assert_eq!(switches(app(Some(false)).config()), (false, false));
}

/// `STATUS_SESSIONS` and `STATUS_STANZAS` set the library's status
/// switches; off unless set to exactly `true` (or `forced`).
#[tokio::test]
async fn status_switches_set_the_library_config() {
    use baileys_rs::messages::status::StatusSessionMode;
    use baileys_sqs::config::status_session_mode;
    assert_eq!(status_session_mode(None), StatusSessionMode::Disabled);
    assert_eq!(
        status_session_mode(Some("true")),
        StatusSessionMode::Receiver
    );
    assert_eq!(
        status_session_mode(Some("forced")),
        StatusSessionMode::Forced
    );
    assert_eq!(
        status_session_mode(Some("TRUE")),
        StatusSessionMode::Disabled
    );
    assert_eq!(status_session_mode(Some("1")), StatusSessionMode::Disabled);
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let app = |sessions: Option<StatusSessionMode>, stanzas: Option<bool>| {
        let mut settings = Settings::from_env().unwrap();
        if let Some(mode) = sessions {
            settings.status_sessions = mode;
        }
        if let Some(on) = stanzas {
            settings.status_stanzas = on;
        }
        settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
        WhatsAppLoop {
            settings,
            store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
            version: [2, 3000, 1],
            commands: commands(&queues, "output", None, &dir),
            storage: None,
            missing: Default::default(),
            shutdown: tokio::sync::watch::channel(false).1,
            pairing_code_sent: Default::default(),
        }
    };
    let switches =
        |config: baileys_rs::socket::Config| (config.status_session_mode, config.status_stanzas);
    if std::env::var_os("STATUS_SESSIONS").is_none() && std::env::var_os("STATUS_STANZAS").is_none()
    {
        assert_eq!(
            switches(app(None, None).config()),
            (StatusSessionMode::Disabled, true)
        );
    }
    assert_eq!(
        switches(app(Some(StatusSessionMode::Receiver), Some(true)).config()),
        (StatusSessionMode::Receiver, true)
    );
    assert_eq!(
        switches(app(Some(StatusSessionMode::Forced), Some(false)).config()),
        (StatusSessionMode::Forced, false)
    );
}

/// What the library emits for a decrypted vote and comment
/// (`Config::decrypt_addons`), built through its own add-on code.
mod addon_events {
    use baileys_rs::{
        messages::{
            self,
            addon::{self, Lookups, Parent},
            own::UpsertKind,
            secret_crypto::{self, AddonPair, UseCase},
        },
        proto,
        socket::Event,
    };
    use prost::Message as _;

    pub const ME: &str = "100:7@s.whatsapp.net";
    pub const CHAT: &str = "200@s.whatsapp.net";
    const SECRET: [u8; 32] = [7; 32];
    const IV: [u8; 12] = [9; 12];

    struct Parents;
    impl Lookups for Parents {
        fn stored_parent(&self, _: &proto::MessageKey) -> Option<Parent> {
            Some(Parent {
                message_secret: Some(SECRET.to_vec()),
                timestamp_s: None,
            })
        }
        fn app_parent(&self, _: &proto::MessageKey) -> Option<Parent> {
            None
        }
        fn alternate(&self, _: &str) -> Option<String> {
            None
        }
    }
    /// Our message, as the sender sees it.
    fn their_view(id: &str) -> proto::MessageKey {
        proto::MessageKey {
            remote_jid: Some("100@s.whatsapp.net".into()),
            from_me: Some(false),
            id: Some(id.into()),
            participant: None,
        }
    }
    fn sealed(plain: &[u8], parent: &str, use_case: UseCase) -> Vec<u8> {
        secret_crypto::encrypt_addon(
            plain,
            &SECRET,
            &IV,
            parent,
            AddonPair {
                original_sender: "100@s.whatsapp.net",
                addon_sender: CHAT,
            },
            use_case,
        )
        .unwrap()
    }
    fn event(id: &str, content: proto::Message, metadata: &messages::EnvelopeMetadata) -> Event {
        let mut message = proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                remote_jid: Some(CHAT.into()),
                from_me: Some(false),
                id: Some(id.into()),
                participant: None,
            }),
            message_timestamp: Some(1_700_000_000),
            message: Some(content),
            ..Default::default()
        };
        messages::incoming::clean_with_addons(&mut message, ME, "").unwrap();
        let input = addon::Input {
            key: message.key.as_ref().unwrap(),
            participant_alt: None,
            remote_jid_alt: None,
            message: message.message.as_ref(),
            message_timestamp: message.message_timestamp,
        };
        let me = addon::Me { id: ME, lid: None };
        let decrypted = addon::decrypt(&input, me, &Parents).unwrap();
        addon::emission(&message, Some(&metadata.key_metadata), decrypted)
            .into_event(UpsertKind::Notify, Some(metadata))
            .unwrap()
    }
    pub fn vote(metadata: &messages::EnvelopeMetadata) -> Event {
        let plain = proto::message::PollVoteMessage {
            selected_options: vec![vec![1; 32]],
        };
        event(
            "VOTE",
            proto::Message {
                poll_update_message: Some(proto::message::PollUpdateMessage {
                    poll_creation_message_key: Some(their_view("POLL")),
                    vote: Some(proto::message::PollEncValue {
                        enc_payload: Some(sealed(
                            &plain.encode_to_vec(),
                            "POLL",
                            UseCase::PollVote,
                        )),
                        enc_iv: Some(IV.to_vec()),
                    }),
                    sender_timestamp_ms: Some(1_700_000_000_123),
                    ..Default::default()
                }),
                ..Default::default()
            },
            metadata,
        )
    }
    pub fn comment(metadata: &messages::EnvelopeMetadata) -> Event {
        let plain = proto::Message {
            conversation: Some("nice".into()),
            ..Default::default()
        };
        event(
            "COMMENT",
            proto::Message {
                enc_comment_message: Some(proto::message::EncCommentMessage {
                    target_message_key: Some(their_view("POST")),
                    enc_payload: Some(sealed(&plain.encode_to_vec(), "POST", UseCase::EncComment)),
                    enc_iv: Some(IV.to_vec()),
                }),
                message_context_info: Some(proto::MessageContextInfo {
                    message_secret: Some(vec![3; 32]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            metadata,
        )
    }
}

/// With `DECRYPT_ADDONS`, a vote's `messages.update` and a decrypted
/// comment's `messages.upsert` go to the queue as the library emits them.
#[tokio::test]
async fn decrypted_votes_and_comments_are_forwarded() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let mut settings = Settings::from_env().unwrap();
    settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
    settings.decrypt_addons = true;
    let app = WhatsAppLoop {
        settings,
        store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
        version: [2, 3000, 1],
        commands,
        storage: None,
        missing: Default::default(),
        shutdown: tokio::sync::watch::channel(false).1,
        pairing_code_sent: Default::default(),
    };
    let received = baileys_rs::messages::EnvelopeMetadata {
        key_metadata: Default::default(),
        category: None,
        retry_count: None,
        author: addon_events::CHAT.into(),
        sender: addon_events::CHAT.into(),
        protobuf: false,
        plain_context_info: false,
        status: Default::default(),
    };
    let vote = addon_events::vote(&received);
    let comment = addon_events::comment(&received);
    let expected: Vec<Value> = [&vote, &comment]
        .iter()
        .map(|e| e.upstream().unwrap().remove(0).1)
        .collect();
    app.forward(fake.as_ref(), &vote).await;
    app.forward(fake.as_ref(), &comment).await;
    let events = queues.drain("output", 2).await;
    assert_eq!(events.len(), 2);
    let update = &events[0];
    assert_eq!(update["event"], "messages.update");
    // The entry is the poll's, as upstream emits it.
    assert_eq!(update["meta"], json!({"updates":[{"message_id":"POLL"}]}));
    assert_eq!(update["payload"], expected[0]);
    let poll_update = &update["payload"][0]["update"]["pollUpdates"][0];
    assert_eq!(poll_update["pollUpdateMessageKey"]["id"], "VOTE");
    assert_eq!(
        poll_update["vote"]["selectedOptions"],
        json!([base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            [1; 32]
        )])
    );
    let upsert = &events[1];
    assert_eq!(upsert["event"], "messages.upsert");
    assert_eq!(upsert["payload"], expected[1]);
    assert_eq!(
        upsert["meta"],
        json!({"messages":[{"message_id":"COMMENT","from":addon_events::CHAT,"direction":"incoming","has_media":false,"timestamp":1700000000}],"type":"notify"})
    );
    let message = &upsert["payload"]["messages"][0]["message"];
    assert_eq!(message["conversation"], "nice");
    assert_eq!(
        upsert["payload"]["messages"][0]["commentMetadata"]["commentParentKey"]["id"],
        "POST"
    );
    // The comment's secret, inherited from the envelope, is not stripped.
    assert!(message["messageContextInfo"]["messageSecret"].is_string());
}

/// A linked file session for the relink tests, with a key and a kept inbox
/// row; returns the store and its path.
fn linked_session(
    dir: &tempfile::TempDir,
) -> (baileys_rs::auth::SqliteAuthStore, std::path::PathBuf) {
    use baileys_rs::auth::{Contact, KeyMutation, KeyStore, KeyValue};
    let path = dir.path().join("auth.sqlite3");
    let store = baileys_rs::auth::SqliteAuthStore::open_file(&path).unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: "100:7@s.whatsapp.net".into(),
        ..Default::default()
    });
    store.save_credentials(&creds).unwrap();
    store
        .set(&[KeyMutation::put(
            "200@s.whatsapp.net",
            KeyValue::LidMapping("2000@lid".into()),
        )])
        .unwrap();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO inbox (key_id,stored_at,data) VALUES ('K',1,x'01')",
            [],
        )
        .unwrap();
    (store, path)
}

fn relink_app(
    queues: &Queues,
    fake: &Arc<Fake>,
    dir: &tempfile::TempDir,
    store: baileys_rs::auth::SqliteAuthStore,
    relink_on_logout: bool,
) -> WhatsAppLoop {
    let commands = commands(queues, "output", Some(fake.clone()), dir);
    let mut settings = Settings::from_env().unwrap();
    settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
    settings.use_pairing_code = true;
    settings.phone_number = Some("15550000001".into());
    settings.relink_on_logout = relink_on_logout;
    WhatsAppLoop {
        settings,
        store,
        version: [2, 3000, 1],
        commands,
        storage: None,
        missing: Default::default(),
        shutdown: tokio::sync::watch::channel(false).1,
        // The device was linked with a code earlier in this process.
        pairing_code_sent: true.into(),
    }
}

async fn close_with(app: &WhatsAppLoop, fake: &Fake, events: Vec<Event>) -> Option<(u16, String)> {
    let (sender, receiver) = tokio::sync::broadcast::channel(64);
    for event in events {
        sender.send(event).unwrap();
    }
    let close = || -> futures_util::future::BoxFuture<'static, ()> { Box::pin(async {}) };
    app.handle_events(fake, receiver, &close).await
}

fn closed(code: u16, message: &str) -> Event {
    Event::Connection(baileys_rs::socket::ConnectionState::Closed {
        code,
        message: message.into(),
        initiated_by: None,
    })
}

/// Rust-only, `RELINK_ON_LOGOUT=true`: a logout from the server resets the
/// session (keeping a backup and the inbox), publishes `logged_out`, and
/// allows one new pairing code for the device linked next.
#[tokio::test]
async fn a_server_logout_relinks_when_asked_to() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let (store, path) = linked_session(&dir);
    let app = relink_app(&queues, &fake, &dir, store.clone(), true);
    let ended = close_with(&app, &fake, vec![closed(401, "Connection Failure")]).await;
    assert_eq!(ended, Some((401, "Connection Failure".into())));
    assert!(app.after_connection(ended).await, "the loop goes on");
    let published = queues.drain("output", 2).await;
    let statuses: Vec<_> = published
        .iter()
        .map(|e| (e["type"].clone(), e["payload"].clone()))
        .collect();
    assert_eq!(
        statuses,
        [
            (
                json!("connection"),
                json!({"status":"disconnected","error":"Connection Failure","code":401})
            ),
            (
                json!("connection"),
                json!({"status":"logged_out","error":"Connection Failure","code":401})
            ),
        ]
    );
    // A new identity; the old one is in the backup.
    assert!(store.load_credentials().unwrap().me.is_none());
    let backup = dir.path().join("auth.sqlite3.logged-out.bak");
    let old = baileys_rs::auth::SqliteAuthStore::open_file(&backup).unwrap();
    assert_eq!(
        old.load_credentials().unwrap().me.as_ref().unwrap().id,
        "100:7@s.whatsapp.net"
    );
    let raw = rusqlite::Connection::open(&path).unwrap();
    let count = |table: &str| -> i64 {
        raw.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    };
    assert_eq!(count("signal_keys"), 0);
    assert_eq!(count("inbox"), 1);
    // Commands fail clearly until a new device is linked.
    assert!(app.commands.socket.read().await.is_none());
    let error = app
        .commands
        .dispatch(
            &json!({"type":"send_text","to":"1@s.whatsapp.net","text":"hi","correlation_id":"c1"}),
        )
        .await
        .unwrap_err();
    assert!(error.0.contains("logged out"), "{}", error.0);
    let ack = queues.drain("output", 1).await;
    assert_eq!(ack[0]["payload"]["ok"], false, "{ack:?}");
    // One new code for the new link, however often it reconnects.
    for _ in 0..2 {
        let qr = Event::Qr("ref".into());
        close_with(
            &app,
            &fake,
            vec![qr.clone(), qr, closed(408, "QR refs attempts ended")],
        )
        .await;
    }
    {
        let calls = fake.calls.lock().unwrap();
        assert!(
            matches!(calls.as_slice(), [Call::PairingCode(phone)] if phone == "15550000001"),
            "{calls:?}"
        );
    }
    let sent = queues.drain("output", 5).await;
    assert_eq!(
        sent.iter().filter(|e| e["type"] == "pairing_code").count(),
        1
    );
    // Once the new device's connection opens, commands go through again.
    close_with(
        &app,
        &fake,
        vec![
            Event::Connection(baileys_rs::socket::ConnectionState::Open),
            closed(428, "Connection Closed"),
        ],
    )
    .await;
    assert!(!app.commands.lifecycle.unlinked());
}

/// With `RELINK_ON_LOGOUT` off (the default) a logout stops the loop and
/// leaves the session alone, as the TypeScript connector does; on, our own
/// logout does the same.
#[tokio::test]
async fn a_logout_stops_without_a_reset_by_default_and_after_our_own_logout() {
    for (relink, message) in [(false, "Connection Failure"), (true, "Intentional Logout")] {
        let queues = Queues::start(&[("output", false)]).await;
        let dir = tempfile::tempdir().unwrap();
        let fake = Arc::new(Fake::default());
        let (store, _) = linked_session(&dir);
        let app = relink_app(&queues, &fake, &dir, store.clone(), relink);
        let ended = close_with(&app, &fake, vec![closed(401, message)]).await;
        assert!(!app.after_connection(ended).await, "stops");
        let published = queues.drain("output", 1).await;
        assert_eq!(published.len(), 1, "{published:?}");
        assert_eq!(published[0]["payload"]["status"], "disconnected");
        assert!(store.load_credentials().unwrap().me.is_some());
        assert!(!dir.path().join("auth.sqlite3.logged-out.bak").exists());
        assert!(app.commands.socket.read().await.is_some());
        assert!(!app.commands.lifecycle.unlinked());
    }
}

/// Rust-only `{"type":"relink"}`: only in relink mode and only while no
/// device is linked; it never logs a device out.
#[tokio::test]
async fn the_relink_command_is_refused_unless_relink_mode_has_no_device() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let (store, _) = linked_session(&dir);
    let commands = commands(&queues, "output", Some(fake), &dir);
    let relink = |id: &str| json!({"type":"relink","correlation_id":id});
    let off = commands.dispatch(&relink("off")).await.unwrap_err();
    assert!(off.0.contains("RELINK_ON_LOGOUT"), "{}", off.0);
    commands.lifecycle.enable_relink(store.clone());
    let linked = commands.dispatch(&relink("linked")).await.unwrap_err();
    assert!(linked.0.contains("never logs out"), "{}", linked.0);
    assert!(store.load_credentials().unwrap().me.is_some());
    store.forget_pairing(None).unwrap();
    commands.dispatch(&relink("unlinked")).await.unwrap();
    assert_eq!(
        baileys_sqs::telemetry::command_label(Some("relink")),
        "relink"
    );
    let acks = queues.drain("output", 3).await;
    let ack = |id: &str| {
        acks.iter()
            .find(|e| e["payload"]["correlation_id"] == id)
            .unwrap_or_else(|| panic!("no ack {id}: {acks:#?}"))["payload"]
            .clone()
    };
    assert_eq!(ack("off")["ok"], false);
    assert_eq!(ack("linked")["ok"], false);
    assert_eq!(ack("unlinked")["ok"], true);
    assert_eq!(ack("unlinked")["command_type"], "relink");
    assert_eq!(ack("unlinked")["to"], Value::Null);
}

/// Rust-only: with no device linked once `RELINK_WINDOW` has passed, the
/// connector publishes `pairing_paused` and waits; `relink` resumes it with
/// one more pairing code.
#[tokio::test]
async fn a_paused_pairing_window_resumes_on_relink_with_one_more_code() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let queues = Queues::start(&[("output", false)]).await;
        let dir = tempfile::tempdir().unwrap();
        let fake = Arc::new(Fake::default());
        let (store, _) = linked_session(&dir);
        store.forget_pairing(None).unwrap();
        let mut app = relink_app(&queues, &fake, &dir, store.clone(), true);
        app.settings.relink_window = std::time::Duration::ZERO;
        app.commands.lifecycle.enable_relink(store);
        let returned = std::sync::atomic::AtomicBool::new(false);
        let (resumed, ()) = tokio::join!(
            async {
                let resumed = app
                    .after_connection(Some((408, "QR refs attempts ended".into())))
                    .await;
                returned.store(true, std::sync::atomic::Ordering::Relaxed);
                resumed
            },
            async {
                let published = queues.drain("output", 2).await;
                let statuses: Vec<_> = published
                    .iter()
                    .map(|e| e["payload"]["status"].clone())
                    .collect();
                assert_eq!(statuses, [json!("disconnected"), json!("pairing_paused")]);
                // Still paused a while later.
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                assert!(!returned.load(std::sync::atomic::Ordering::Relaxed));
                app.commands
                    .dispatch(&json!({"type":"relink"}))
                    .await
                    .unwrap();
            }
        );
        assert!(resumed);
        for _ in 0..2 {
            let qr = Event::Qr("ref".into());
            close_with(
                &app,
                &fake,
                vec![qr.clone(), qr, closed(408, "QR refs attempts ended")],
            )
            .await;
        }
        let calls = fake.calls.lock().unwrap();
        assert!(
            matches!(calls.as_slice(), [Call::PairingCode(_)]),
            "{calls:?}"
        );
    })
    .await
    .unwrap();
}

/// Over HTTP, `relink` needs no `to` and no socket, but needs `AUTH_TOKEN`.
#[tokio::test]
async fn relink_over_http_needs_a_token() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = linked_session(&dir);
    store.forget_pairing(None).unwrap();
    let client = reqwest::Client::new();
    for token in [None, Some("secret")] {
        // No socket: the old one went with the relink.
        let commands = commands(&queues, "output", None, &dir);
        commands.lifecycle.enable_relink(store.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let router = http::router(http::Endpoint {
            commands,
            auth_token: token.map(Into::into),
        });
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let mut request = client
            .post(format!("{base}/commands"))
            .body(r#"{"type":"relink"}"#);
        if let Some(token) = token {
            request = request.header("Authorization", format!("Bearer {token}"));
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap();
        match token {
            None => assert_eq!(
                (status, body),
                (
                    403,
                    json!({"ok":false,"error":"relink over HTTP needs AUTH_TOKEN"})
                )
            ),
            Some(_) => assert_eq!((status, body), (200, json!({"ok":true}))),
        }
        // Other commands still need the socket.
        let mut request = client
            .post(format!("{base}/commands"))
            .body(r#"{"type":"send_text","to":"1","text":"x"}"#);
        if let Some(token) = token {
            request = request.header("Authorization", format!("Bearer {token}"));
        }
        assert_eq!(request.send().await.unwrap().status().as_u16(), 503);
    }
}

/// Rust-only: in relink mode a wait between pairing attempts ends early on a
/// `relink` command (connect now) or a shutdown (stop).
#[tokio::test]
async fn pairing_waits_end_on_relink_or_shutdown() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let (store, _) = linked_session(&dir);
    store.forget_pairing(None).unwrap();
    let mut app = relink_app(&queues, &fake, &dir, store.clone(), true);
    let (shutdown, receiver) = tokio::sync::watch::channel(false);
    app.shutdown = receiver;
    app.commands.lifecycle.enable_relink(store);
    let started = std::time::Instant::now();
    let (again, ()) = tokio::join!(
        app.after_connection(Some((408, "QR refs attempts ended".into()))),
        async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            app.commands
                .dispatch(&json!({"type":"relink"}))
                .await
                .unwrap();
        }
    );
    assert!(again);
    // The first wait is 5 s.
    assert!(started.elapsed() < std::time::Duration::from_secs(4));
    let started = std::time::Instant::now();
    let (again, ()) = tokio::join!(
        app.after_connection(Some((408, "QR refs attempts ended".into()))),
        async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            shutdown.send(true).unwrap();
        }
    );
    assert!(!again);
    assert!(started.elapsed() < std::time::Duration::from_secs(4));
}

/// Rust-only `RECONNECT_POLICY=upstream`: stop without a reset on codes
/// reconnecting can't fix, restart at once after 515, and count attempts
/// from the last open connection.
#[tokio::test]
async fn the_upstream_policy_stops_restarts_and_backs_off() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let (store, _) = linked_session(&dir);
    let mut app = relink_app(&queues, &fake, &dir, store.clone(), false);
    app.settings.reconnect_policy = baileys_sqs::lifecycle::ReconnectPolicy::Upstream;
    let started = std::time::Instant::now();
    assert!(
        app.after_connection(Some((515, "Stream Errored (restart required)".into())))
            .await
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
    // The 515 was the first reconnect; a drop now is the second (2 s).
    assert_eq!(app.commands.lifecycle.attempt(), 2);
    close_with(
        &app,
        &fake,
        vec![
            Event::Connection(baileys_rs::socket::ConnectionState::Open),
            closed(428, "Connection Closed"),
        ],
    )
    .await;
    assert_eq!(app.commands.lifecycle.attempt(), 1);
    assert!(
        !app.after_connection(Some((440, "Stream Errored (replaced)".into())))
            .await
    );
    let published = queues.drain("output", 3).await;
    let statuses: Vec<_> = published
        .iter()
        .filter(|e| e["type"] == "connection")
        .map(|e| e["payload"]["status"].clone())
        .collect();
    assert_eq!(statuses, ["disconnected", "connected", "disconnected"]);
    assert!(store.load_credentials().unwrap().me.is_some());
    assert!(!dir.path().join("auth.sqlite3.logged-out.bak").exists());
}

/// If the session can't be reset (here the backup can't be written), the
/// connector stops as after a logout: no `logged_out`, and the session and
/// the closed socket kept, so commands reach it as after any logout.
#[tokio::test]
async fn a_failed_reset_stops_as_a_logout() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let (store, _) = linked_session(&dir);
    // A non-empty directory where the backup goes: the rename fails.
    let backup = dir.path().join("auth.sqlite3.logged-out.bak");
    std::fs::create_dir(&backup).unwrap();
    std::fs::write(backup.join("keep"), b"x").unwrap();
    let app = relink_app(&queues, &fake, &dir, store.clone(), true);
    assert!(
        !app.after_connection(Some((401, "Connection Failure".into())))
            .await
    );
    let published = queues.drain("output", 1).await;
    let statuses: Vec<_> = published
        .iter()
        .map(|e| e["payload"]["status"].clone())
        .collect();
    assert_eq!(statuses, ["disconnected"]);
    assert!(store.load_credentials().unwrap().me.is_some());
    assert!(app.commands.socket.read().await.is_some());
    assert!(!app.commands.lifecycle.unlinked());
}

/// Upstream 7.3.0's group admin reports as commands: the setting, the
/// reports (in the ack, upstream-shaped) and a report by message id or key.
#[tokio::test]
async fn group_admin_report_commands_reach_the_socket() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    for cmd in [
        json!({"type":"group_allow_admin_reports","to":"123-456@g.us","allow":true,"correlation_id":"a"}),
        json!({"type":"group_allow_admin_reports","to":"123-456@g.us","allow":false}),
        json!({"type":"group_fetch_admin_reports","to":"123-456@g.us","correlation_id":"f"}),
        json!({"type":"group_report_message_to_admins","to":"123-456@g.us","message_id":"3EB0AAA","correlation_id":"r"}),
        json!({"type":"group_report_message_to_admins","to":"123-456@g.us","message_key":{"id":"3EB0BBB"}}),
    ] {
        commands.dispatch(&cmd).await.unwrap();
    }
    for (cmd, error) in [
        (
            json!({"type":"group_allow_admin_reports","to":"123-456@g.us","allow":"yes"}),
            "group_allow_admin_reports requires \"allow\" (true or false)",
        ),
        (
            json!({"type":"group_report_message_to_admins","to":"123-456@g.us","message_id":""}),
            "group_report_message_to_admins requires \"message_id\" or \"message_key.id\"",
        ),
    ] {
        assert_eq!(commands.dispatch(&cmd).await.unwrap_err().0, error);
    }
    let acks = queues.drain("output", 3).await;
    let base = |id: &str, kind: &str| json!({"correlation_id":id,"command_type":kind,"to":"123-456@g.us","from":"100:7@s.whatsapp.net","me_lid":"900@lid","ok":true,"message_id":null});
    assert_eq!(acks[0]["payload"], base("a", "group_allow_admin_reports"));
    let mut fetched = base("f", "group_fetch_admin_reports");
    fetched["reports"] =
        json!([{"messageId":"3EB0AAA","reporters":[{"jid":"200@lid","timestamp":1700000001}]}]);
    assert_eq!(acks[1]["payload"], fetched);
    let mut reported = base("r", "group_report_message_to_admins");
    reported["message_id"] = json!("3EB0AAA");
    assert_eq!(acks[2]["payload"], reported);
    let calls = fake.calls.lock().unwrap();
    let g = || "123-456@g.us".to_string();
    assert!(
        matches!(&calls[..], [
        Call::AllowAdminReports(a, true),
        Call::AllowAdminReports(b, false),
        Call::FetchAdminReports(c),
        Call::ReportToAdmins(d, first),
        Call::ReportToAdmins(e, second),
    ] if [a, b, c, d, e].iter().all(|j| **j == g()) && first == "3EB0AAA" && second == "3EB0BBB"),
        "{calls:?}"
    );
}

/// Upstream 7.3.1's sendGroupHistory as a command: receivers as JIDs or
/// phone numbers, upstream-shaped messages and options, and an ack with the
/// bundle's ID, the notice's, the shared IDs and a failed notice's error.
#[tokio::test]
async fn send_group_history_reaches_the_socket() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let g = "120363000000000000@g.us";
    let messages = json!([
        {"key": {"remoteJid": g, "fromMe": false, "id": "OLD1", "participant": "93333@lid"}, "message": {"conversation": "first"}, "messageTimestamp": 1_800_000_000u64},
        {"key": {"remoteJid": g, "fromMe": true, "id": "OLD2"}, "message": {"conversation": "second"}, "messageTimestamp": "1800000100", "statusKind": "group", "isGroupStatus": true},
        {"key": {"remoteJid": g, "id": "OPT"}, "pollAddOption": {"addOption": {"optionName": "Friday"}}},
    ]);
    for cmd in [
        json!({"type":"send_group_history","to":g,"receivers":["92222@lid","+1 555 0100"],"messages":messages,"correlation_id":"h"}),
        json!({"type":"send_group_history","to":g,"receivers":["92222@lid"],"messages":[],"options":{"sendNotice":false,"limit":5,"timeLimitSeconds":3600,"mediaUploadTimeoutMs":2000,"pinnedMessages":[{"key":{"remoteJid":g,"id":"P"}}],"themeMessage":{"key":{"remoteJid":g,"id":"T"}}},"correlation_id":"n"}),
    ] {
        commands.dispatch(&cmd).await.unwrap();
    }
    for (cmd, error) in [
        (
            json!({"type":"send_group_history","to":g,"messages":[]}),
            "send_group_history requires \"receivers\" (a list of JIDs or phone numbers)",
        ),
        (
            json!({"type":"send_group_history","to":g,"receivers":["1@lid", 5],"messages":[]}),
            "send_group_history requires \"receivers\" (a list of JIDs or phone numbers)",
        ),
        (
            json!({"type":"send_group_history","to":g,"receivers":["1@lid"]}),
            "send_group_history requires \"messages\" (a list of messages)",
        ),
        (
            json!({"type":"send_group_history","to":g,"receivers":["1@lid"],"messages":[],"options":{"limit":"5"}}),
            "invalid option limit",
        ),
    ] {
        assert!(
            commands.dispatch(&cmd).await.unwrap_err().0.contains(error),
            "{cmd}"
        );
    }
    let acks = queues.drain("output", 2).await;
    let base = |id: &str| json!({"correlation_id":id,"command_type":"send_group_history","to":g,"from":"100:7@s.whatsapp.net","me_lid":"900@lid","ok":true,"message_id":"BUNDLE"});
    let mut sent = base("h");
    sent["notice_id"] = json!("NOTICE");
    sent["shared_message_ids"] = json!(["OLD1", "OLD2", "OPT"]);
    assert_eq!(acks[0]["payload"], sent);
    let mut quiet = base("n");
    quiet["notice_id"] = Value::Null;
    quiet["shared_message_ids"] = json!([]);
    quiet["notice_error"] = json!(acks[1]["payload"]["notice_error"].as_str().unwrap());
    assert_eq!(acks[1]["payload"], quiet);
    let calls = fake.calls.lock().unwrap();
    let [
        Call::GroupHistory {
            jid,
            receivers,
            messages,
            options,
        },
        Call::GroupHistory {
            receivers: second,
            options: given,
            ..
        },
    ] = &calls[..]
    else {
        panic!("{calls:?}")
    };
    assert_eq!(jid, g);
    assert_eq!(receivers, &["92222@lid", "15550100@s.whatsapp.net"]);
    assert_eq!(messages.len(), 3);
    assert_eq!(messages[1].info.message_timestamp, Some(1_800_000_100));
    assert!(messages[1].status.is_group_status);
    assert!(
        messages[2]
            .info
            .message
            .as_ref()
            .unwrap()
            .poll_add_option_message
            .is_some()
    );
    assert!(options.send_notice);
    assert_eq!(second, &["92222@lid"]);
    assert!(!given.send_notice);
    assert_eq!(given.limit, Some(5));
    assert_eq!(given.time_limit_seconds, Some(3600.0));
    assert_eq!(
        given.media_upload_timeout,
        Some(std::time::Duration::from_millis(2000))
    );
    assert_eq!(given.pinned_messages.len(), 1);
    assert!(given.theme_message.is_some());
}

#[tokio::test]
async fn group_admin_reports_switch_reaches_the_socket() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let app = |on: bool| {
        let mut settings = Settings::from_env().unwrap();
        settings.group_admin_reports = on;
        settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
        WhatsAppLoop {
            settings,
            store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
            version: [2, 3000, 1],
            commands: commands(&queues, "output", None, &dir),
            storage: None,
            missing: Default::default(),
            shutdown: tokio::sync::watch::channel(false).1,
            pairing_code_sent: Default::default(),
        }
    };
    assert!(app(true).config().group_admin_reports);
    assert!(!app(false).config().group_admin_reports);
    if std::env::var_os("GROUP_ADMIN_REPORTS").is_none() {
        assert!(Settings::from_env().unwrap().group_admin_reports);
    }
}

#[tokio::test]
async fn streaming_sidecar_switch_reaches_the_socket() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let app = |on: bool| {
        let mut settings = Settings::from_env().unwrap();
        settings.streaming_sidecar = on;
        settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
        WhatsAppLoop {
            settings,
            store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
            version: [2, 3000, 1],
            commands: commands(&queues, "output", None, &dir),
            storage: None,
            missing: Default::default(),
            shutdown: tokio::sync::watch::channel(false).1,
            pairing_code_sent: Default::default(),
        }
    };
    assert!(app(true).config().streaming_sidecar);
    assert!(!app(false).config().streaming_sidecar);
    if std::env::var_os("STREAMING_SIDECAR").is_none() {
        assert!(!Settings::from_env().unwrap().streaming_sidecar);
    }
}

#[tokio::test]
async fn channel_posts_switch_reaches_the_socket() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let app = |on: bool| {
        let mut settings = Settings::from_env().unwrap();
        settings.channel_posts = on;
        settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
        WhatsAppLoop {
            settings,
            store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
            version: [2, 3000, 1],
            commands: commands(&queues, "output", None, &dir),
            storage: None,
            missing: Default::default(),
            shutdown: tokio::sync::watch::channel(false).1,
            pairing_code_sent: Default::default(),
        }
    };
    assert!(app(true).config().channel_posts);
    assert!(!app(false).config().channel_posts);
    if std::env::var_os("CHANNEL_POSTS").is_none() {
        assert!(Settings::from_env().unwrap().channel_posts);
    }
}

#[tokio::test]
async fn rotate_group_sender_keys_switch_reaches_the_socket() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let app = |on: bool| {
        let mut settings = Settings::from_env().unwrap();
        settings.rotate_group_sender_keys = on;
        settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
        WhatsAppLoop {
            settings,
            store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
            version: [2, 3000, 1],
            commands: commands(&queues, "output", None, &dir),
            storage: None,
            missing: Default::default(),
            shutdown: tokio::sync::watch::channel(false).1,
            pairing_code_sent: Default::default(),
        }
    };
    assert!(app(true).config().rotate_group_sender_keys);
    assert!(!app(false).config().rotate_group_sender_keys);
    if std::env::var_os("ROTATE_GROUP_SENDER_KEYS").is_none() {
        assert!(Settings::from_env().unwrap().rotate_group_sender_keys);
    }
}

#[tokio::test]
async fn pairwise_status_reactions_switch_reaches_the_socket() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let app = |on: bool| {
        let mut settings = Settings::from_env().unwrap();
        settings.status_reactions_pairwise = on;
        settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
        WhatsAppLoop {
            settings,
            store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
            version: [2, 3000, 1],
            commands: commands(&queues, "output", None, &dir),
            storage: None,
            missing: Default::default(),
            shutdown: tokio::sync::watch::channel(false).1,
            pairing_code_sent: Default::default(),
        }
    };
    assert!(app(true).config().pairwise_status_reactions);
    assert!(!app(false).config().pairwise_status_reactions);
    if std::env::var_os("STATUS_REACTIONS_PAIRWISE").is_none() {
        assert!(!Settings::from_env().unwrap().status_reactions_pairwise);
    }
}

#[tokio::test]
async fn sound_sticker_forwards_switch_reaches_the_socket() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let app = |on: bool| {
        let mut settings = Settings::from_env().unwrap();
        settings.sound_sticker_forwards = on;
        settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
        WhatsAppLoop {
            settings,
            store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
            version: [2, 3000, 1],
            commands: commands(&queues, "output", None, &dir),
            storage: None,
            missing: Default::default(),
            shutdown: tokio::sync::watch::channel(false).1,
            pairing_code_sent: Default::default(),
        }
    };
    assert!(app(true).config().sound_sticker_forwards);
    assert!(!app(false).config().sound_sticker_forwards);
    if std::env::var_os("SOUND_STICKER_FORWARDS").is_none() {
        assert!(!Settings::from_env().unwrap().sound_sticker_forwards);
    }
}

/// A channel post's `server_id` in `message_key` reaches the send as
/// `target_server_id` (upstream reads it from the key), and
/// `options.newsletterSubscriberOnly` as the subscriber-only mark.
#[tokio::test]
async fn channel_server_ids_and_subscriber_only_reach_the_send() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let channel = "120363000000000001@newsletter";
    for cmd in [
        json!({"type":"send_reaction","to":channel,"reaction":"👍","message_key":{"id":"P1","server_id":"101"}}),
        json!({"type":"send_delete","to":channel,"message_key":{"id":"P2","server_id":"102"}}),
        json!({"type":"send_text","to":channel,"text":"for subscribers","options":{"newsletterSubscriberOnly":true}}),
        json!({"type":"send_reaction","to":channel,"reaction":"👍","message_key":{"id":"P3"}}),
    ] {
        commands.dispatch(&cmd).await.unwrap();
    }
    let calls = fake.calls.lock().unwrap();
    let sends: Vec<_> = calls
        .iter()
        .filter_map(|call| match call {
            Call::Send {
                content, options, ..
            } => Some((content, options)),
            _ => None,
        })
        .collect();
    assert_eq!(sends.len(), 4);
    assert!(matches!(sends[0].0, Content::Reaction(_)));
    assert_eq!(sends[0].1.target_server_id.as_deref(), Some("101"));
    assert!(matches!(sends[1].0, Content::Delete(key) if key.id.as_deref() == Some("P2")));
    assert_eq!(sends[1].1.target_server_id.as_deref(), Some("102"));
    assert!(sends[2].1.newsletter_subscriber_only);
    assert!(!sends[0].1.newsletter_subscriber_only);
    assert_eq!(sends[3].1.target_server_id, None);
}

/// Upstream 7.3.1's add-on content (34ec72ed, 28914faf) through `raw`, and
/// its status options (#3032) on `send_text`, reach the send.
#[tokio::test]
async fn addon_content_and_status_options_reach_the_send() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let group = "120363000000000001@g.us";
    let key = json!({"remoteJid":group,"id":"P1","participant":"800@lid","participantAlt":"555@s.whatsapp.net"});
    for cmd in [
        json!({"type":"raw","to":group,"body":{"pollVote":{"key":key,"selectedOptions":["A"]}}}),
        json!({"type":"raw","to":group,"body":{"eventResponse":{"key":key,"response":"going","extraGuestCount":1}}}),
        json!({"type":"raw","to":group,"body":{"keep":key}}),
        json!({"type":"raw","to":group,"body":{"unkeep":key}}),
        json!({"type":"raw","to":group,"body":{"addPollOption":{"key":key,"optionName":"C"}}}),
        json!({"type":"send_text","to":group,"text":"group status","options":{"groupStatus":true}}),
        json!({"type":"send_text","to":"status@broadcast","text":"status","options":{"statusJidList":["800@lid"],"statusMentions":["800@lid",group]}}),
    ] {
        commands.dispatch(&cmd).await.unwrap();
    }
    let calls = fake.calls.lock().unwrap();
    let sends: Vec<_> = calls
        .iter()
        .filter_map(|call| match call {
            Call::Send {
                content, options, ..
            } => Some((content, options)),
            _ => None,
        })
        .collect();
    assert_eq!(sends.len(), 7);
    assert!(matches!(sends[0].0, Content::AnswerPoll(vote)
        if vote.key.key.id.as_deref() == Some("P1")
            && vote.key.participant_alt.as_deref() == Some("555@s.whatsapp.net")
            && vote.selected_options.as_ref().is_some_and(|o| o.len() == 1)));
    assert!(matches!(sends[1].0, Content::AnswerEvent(answer)
        if answer.response == "going" && answer.extra_guest_count == Some(1.0)));
    assert!(matches!(sends[2].0, Content::Keep { undo: false, .. }));
    assert!(matches!(sends[3].0, Content::Keep { undo: true, .. }));
    assert!(matches!(sends[4].0, Content::AddPollOption(option) if option.option_name == "C"));
    assert!(sends[5].1.group_status);
    assert!(!sends[6].1.group_status);
    assert_eq!(sends[6].1.status_mentions, ["800@lid", group]);
    assert_eq!(sends[6].1.status_jid_list, ["800@lid"]);
}

/// HD photos, albums and image polls (upstream 7.3.1, track 9): the
/// `association` option on `raw` and `send_media` content, and an image
/// poll's `contentType` and `optionImageHashes` on `send_poll` and `raw`.
#[tokio::test]
async fn associations_and_image_polls_reach_the_send() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let group = "120363000000000001@g.us";
    let parent = json!({"remoteJid":group,"fromMe":true,"id":"P1"});
    let digest = json!({"type":"Buffer","data":"AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="});
    for cmd in [
        json!({"type":"send_media","to":group,"media":{"type":"image","data_base64":"aGQ=","mimetype":"image/jpeg"},"message":{"association":{"type":"HD","parent":parent}}}),
        json!({"type":"raw","to":group,"body":{"album":{"expectedImageCount":2}}}),
        json!({"type":"raw","to":group,"body":{"image":{"type":"Buffer","data":"aGQ="},"association":{"type":"MEDIA_ALBUM","parent":{"key":parent}}}}),
        json!({"type":"send_poll","to":group,"poll":{"name":"Color?","values":["Red","Blue"],"contentType":"IMAGE","optionImageHashes":[digest,digest]}}),
        json!({"type":"send_media","to":group,"media":{"type":"image","data_base64":"aGQ="},"message":{"text":"Red","association":{"type":"MEDIA_POLL","parent":parent}}}),
        json!({"type":"send_poll","to":group,"poll":{"name":"Plain","values":["a","b"]}}),
    ] {
        commands.dispatch(&cmd).await.unwrap();
    }
    let calls = fake.calls.lock().unwrap();
    let sends: Vec<_> = calls
        .iter()
        .filter_map(|call| match call {
            Call::Send {
                content, modifiers, ..
            } => Some((content, modifiers)),
            _ => None,
        })
        .collect();
    assert_eq!(sends.len(), 6);
    let kind = |i: usize| sends[i].1.association.as_ref().map(|a| a.kind.as_str());
    assert_eq!(kind(0), Some("HD"));
    assert_eq!(
        sends[0]
            .1
            .association
            .as_ref()
            .unwrap()
            .parent
            .id
            .as_deref(),
        Some("P1")
    );
    assert!(matches!(
        sends[1].0,
        Content::Album {
            expected_image_count: Some(2),
            ..
        }
    ));
    assert_eq!(kind(1), None);
    assert_eq!(kind(2), Some("MEDIA_ALBUM"));
    assert!(matches!(sends[3].0, Content::Poll(poll)
        if poll.content_type == Some(proto::message::PollContentType::Image)
            && poll.option_image_hashes == Some(vec![vec![1; 32], vec![1; 32]])));
    assert_eq!(kind(4), Some("MEDIA_POLL"));
    assert!(matches!(sends[4].0, Content::Media(request)
        if matches!(&request.payload, baileys_rs::media::Payload::Image(image) if image.caption.as_deref() == Some("Red"))));
    assert!(matches!(sends[5].0, Content::Poll(poll)
        if poll.content_type.is_none() && poll.option_image_hashes.is_none()));
}

/// Stickers with sound and sticker packs (upstream 7.3.1, track 11): `sound`
/// on `send_media` and `raw` sticker content, and `stickerPack` on `raw`.
#[tokio::test]
async fn sound_stickers_and_sticker_packs_reach_the_send() {
    use baileys_rs::media::Input;
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    let group = "120363000000000001@g.us";
    let buffer = |data: &str| json!({"type":"Buffer","data":data});
    for cmd in [
        json!({"type":"send_media","to":group,"media":{"type":"sticker","data_base64":"UklGRg=="},"message":{"sound":buffer("T2dnUw=="),"mentions":["800@lid"]}}),
        json!({"type":"raw","to":group,"body":{"sticker":buffer("UklGRg=="),"sound":{"url":"https://example.test/s.ogg"},"isAnimated":true}}),
        json!({"type":"send_media","to":group,"media":{"type":"sticker","data_base64":"UklGRg=="}}),
        json!({"type":"raw","to":group,"body":{"stickerPack":{"name":"Cats","publisher":"Me","description":"d","packId":"cats","cover":buffer("iVBORw=="),"stickers":[{"data":buffer("UklGRg=="),"emojis":["😺"],"accessibilityLabel":"cat"},{"data":{"url":"https://example.test/2.webp"}}]}}}),
    ] {
        commands.dispatch(&cmd).await.unwrap();
    }
    let calls = fake.calls.lock().unwrap();
    let sends: Vec<_> = calls
        .iter()
        .filter_map(|call| match call {
            Call::Send {
                content, modifiers, ..
            } => Some((content, modifiers)),
            _ => None,
        })
        .collect();
    assert_eq!(sends.len(), 4);
    assert!(matches!(sends[0].0, Content::SoundSticker(sticker)
        if matches!(&sticker.input, Input::Bytes(b) if &b[..] == b"RIFF")
            && matches!(&sticker.sound, Input::Bytes(b) if &b[..] == b"OggS")));
    assert_eq!(sends[0].1.mentions, ["800@lid"]);
    assert!(matches!(sends[1].0, Content::SoundSticker(sticker)
        if matches!(&sticker.sound, Input::Url(url) if url == "https://example.test/s.ogg")
            && sticker.sticker.is_animated == Some(true)));
    assert!(matches!(sends[2].0, Content::Media(request)
        if matches!(request.payload, baileys_rs::media::Payload::Sticker(_))));
    let Content::StickerPack(pack) = sends[3].0 else {
        panic!("{:?}", sends[3].0)
    };
    assert_eq!(
        (pack.name.as_str(), pack.publisher.as_str()),
        ("Cats", "Me")
    );
    assert_eq!(
        (pack.description.as_deref(), pack.pack_id.as_deref()),
        (Some("d"), Some("cats"))
    );
    assert!(matches!(&pack.cover, Some(Input::Bytes(b)) if &b[..] == b"\x89PNG"));
    assert_eq!(pack.stickers.len(), 2);
    assert_eq!(
        pack.stickers[0].emojis.as_deref(),
        Some(&["😺".to_string()][..])
    );
    assert_eq!(pack.stickers[0].accessibility_label.as_deref(), Some("cat"));
    assert!(
        matches!(&pack.stickers[1].data, Input::Url(url) if url == "https://example.test/2.webp")
    );
}

/// Upstream 7.2.0's `resetGroupSenderKeyMemory` as a command.
#[tokio::test]
async fn resetting_a_groups_sender_key_memory_reaches_the_socket() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let commands = commands(&queues, "output", Some(fake.clone()), &dir);
    commands
        .dispatch(&json!({"type":"reset_group_sender_key_memory","to":"123-456@g.us","correlation_id":"k"}))
        .await
        .unwrap();
    let acks = queues.drain("output", 1).await;
    assert_eq!(
        acks[0]["payload"],
        json!({"correlation_id":"k","command_type":"reset_group_sender_key_memory","to":"123-456@g.us","from":"100:7@s.whatsapp.net","me_lid":"900@lid","ok":true,"message_id":null})
    );
    let calls = fake.calls.lock().unwrap();
    assert!(
        matches!(&calls[..], [Call::ResetSenderKeyMemory(jid)] if jid == "123-456@g.us"),
        "{calls:?}"
    );
}

#[tokio::test]
async fn retry_missing_pre_key_switch_reaches_the_socket() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let app = |on: bool| {
        let mut settings = Settings::from_env().unwrap();
        settings.retry_missing_pre_key = on;
        settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
        WhatsAppLoop {
            settings,
            store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
            version: [2, 3000, 1],
            commands: commands(&queues, "output", None, &dir),
            storage: None,
            missing: Default::default(),
            shutdown: tokio::sync::watch::channel(false).1,
            pairing_code_sent: Default::default(),
        }
    };
    assert!(app(true).config().retry_missing_pre_key);
    assert!(!app(false).config().retry_missing_pre_key);
    if std::env::var_os("RETRY_MISSING_PRE_KEY").is_none() {
        assert!(Settings::from_env().unwrap().retry_missing_pre_key);
    }
}

#[tokio::test]
async fn receipt_fields_switch_reaches_the_socket() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let app = |on: bool| {
        let mut settings = Settings::from_env().unwrap();
        settings.receipt_fields_by_status = on;
        settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
        WhatsAppLoop {
            settings,
            store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
            version: [2, 3000, 1],
            commands: commands(&queues, "output", None, &dir),
            storage: None,
            missing: Default::default(),
            shutdown: tokio::sync::watch::channel(false).1,
            pairing_code_sent: Default::default(),
        }
    };
    assert!(app(true).config().receipt_fields_by_status);
    assert!(!app(false).config().receipt_fields_by_status);
    if std::env::var_os("RECEIPT_FIELDS_BY_STATUS").is_none() {
        assert!(!Settings::from_env().unwrap().receipt_fields_by_status);
    }
}

/// A save of many pairs goes out as one `lid-mapping.update` per pair, as
/// upstream emits them, sent ten to a request.
#[tokio::test]
async fn saved_lid_pairs_are_published_one_per_pair() {
    let queues = Queues::start(&[("output", false)]).await;
    let dir = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let mut settings = Settings::from_env().unwrap();
    settings.session_db = SessionDb::File(dir.path().join("auth.sqlite3"));
    let app = WhatsAppLoop {
        settings,
        store: baileys_rs::auth::SqliteAuthStore::in_memory().unwrap(),
        version: [2, 3000, 1],
        commands: commands(&queues, "output", Some(fake.clone()), &dir),
        storage: None,
        missing: Default::default(),
        shutdown: tokio::sync::watch::channel(false).1,
        pairing_code_sent: Default::default(),
    };
    let pairs: Vec<_> = (0..23)
        .map(|i| baileys_rs::signal::mapping::Mapping {
            lid: format!("{}@lid", 1000 + i),
            pn: format!("{}@s.whatsapp.net", 2000 + i),
        })
        .collect();
    app.forward(fake.as_ref(), &Event::LidMappingsSaved(pairs))
        .await;
    let events = queues.drain("output", 23).await;
    assert_eq!(events.len(), 23);
    let mut seen: Vec<_> = events
        .iter()
        .map(|e| {
            assert_eq!(e["type"], "baileys_event");
            assert_eq!(e["event"], "lid-mapping.update");
            assert_eq!(e["meta"], json!({}));
            (
                e["payload"]["lid"].as_str().unwrap().to_owned(),
                e["payload"]["pn"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    seen.sort();
    let expected: Vec<_> = (0..23)
        .map(|i| {
            (
                format!("{}@lid", 1000 + i),
                format!("{}@s.whatsapp.net", 2000 + i),
            )
        })
        .collect();
    assert_eq!(seen, expected);
}
