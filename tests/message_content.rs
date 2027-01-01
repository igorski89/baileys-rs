use baileys_rs::{
    messages::generation::{self, *},
    proto,
};
use prost::Message as _;
use serde_json::{Value, json};
use std::sync::{
    Mutex,
    atomic::{AtomicI64, AtomicU8, Ordering},
};
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/message_content.json")).unwrap()
}
fn hex(value: &str) -> Vec<u8> {
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
        .collect()
}
fn string(v: &Value) -> Option<String> {
    v.as_str().map(str::to_owned)
}
fn bytes(v: &Value) -> Option<Vec<u8>> {
    v.as_array()
        .map(|a| a.iter().map(|v| v.as_u64().unwrap() as u8).collect())
}
fn key(v: &Value) -> proto::MessageKey {
    serde_json::from_value(v.clone()).unwrap()
}
struct Hooks {
    config: Value,
    calls: Mutex<Vec<Value>>,
    clock: AtomicI64,
    random: AtomicU8,
}
impl Hooks {
    fn new(config: Value) -> Self {
        Self {
            config,
            calls: Mutex::default(),
            clock: AtomicI64::new(1_700_000_000_123),
            random: AtomicU8::new(0),
        }
    }
}
impl ContentHooks for Hooks {
    fn now_ms(&self) -> Result<i64, Error> {
        Ok(self.clock.fetch_add(1, Ordering::SeqCst) + 1)
    }
    fn message_secret(&self) -> Result<Vec<u8>, Error> {
        Ok(vec![self.random.fetch_add(1, Ordering::SeqCst) + 1; 32])
    }
    fn link_preview(&self, url: String) -> HookFuture<'_, Option<LinkPreview>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(json!(["preview", url]));
            if self.config["previewError"] == true {
                return Err(Error::Hook("preview failed".into()));
            }
            Ok((self.config["preview"] == true).then_some(LinkPreview {
                matched_text: Some(url),
                title: Some("hook preview".into()),
                ..Default::default()
            }))
        })
    }
    fn invite_thumbnail(&self, jid: String) -> HookFuture<'_, Option<Vec<u8>>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(json!(["thumbnail", jid]));
            if self.config["thumbnail"] != true {
                return Ok(None);
            }
            if self.config["thumbnailError"] == true {
                return Err(Error::Hook("thumbnail failed".into()));
            }
            Ok((self.config["thumbnailOk"] != false).then_some(vec![9, 8, 7]))
        })
    }
    fn call_link(&self, kind: CallKind, start: i64) -> HookFuture<'_, Option<String>> {
        Box::pin(async move {
            if self.config["noCall"] == true {
                return Ok(None);
            }
            self.calls.lock().unwrap().push(json!([
                "call",
                if kind == CallKind::Audio {
                    "audio"
                } else {
                    "video"
                },
                start
            ]));
            if self.config["callError"] == true {
                return Err(Error::Hook("call failed".into()));
            }
            Ok(Some("TOKEN".into()))
        })
    }
}
fn input(case: &Value) -> Content {
    let payload =
        proto::Message::decode(hex(case["payload"].as_str().unwrap()).as_slice()).unwrap();
    let r = &case["request"];
    match case["kind"].as_str().unwrap() {
        "text" => Content::Text(Box::new(Text {
            text: r["text"].as_str().unwrap().into(),
            link_preview: match r.get("linkPreview") {
                None => Preview::Automatic,
                Some(Value::Null) => Preview::Disabled,
                Some(p) => Preview::Provided(Box::new(LinkPreview {
                    matched_text: string(&p["matched-text"]),
                    jpeg_thumbnail: bytes(&p["jpegThumbnail"]),
                    description: string(&p["description"]),
                    title: string(&p["title"]),
                    high_quality_thumbnail: payload.image_message.map(|m| *m),
                })),
            },
        })),
        "contacts" => Content::Contacts(payload.contacts_array_message.unwrap()),
        "location" => Content::Location(payload.location_message.unwrap()),
        "react" => Content::Reaction(Box::new(payload.reaction_message.unwrap())),
        "delete" => Content::Delete(
            proto::MessageKey::decode(hex(case["keyWire"].as_str().unwrap()).as_slice()).unwrap(),
        ),
        "forward" => Content::Forward {
            message: Box::new(
                proto::WebMessageInfo::decode(hex(case["forward"].as_str().unwrap()).as_slice())
                    .unwrap(),
            ),
            force: r["force"] == true,
        },
        "disappearingMessagesInChat" => {
            Content::Disappearing(match &r["disappearingMessagesInChat"] {
                Value::Bool(true) => Disappearing::Enabled,
                Value::Bool(false) => Disappearing::Disabled,
                v => Disappearing::Seconds(v.as_u64().unwrap() as u32),
            })
        }
        "groupInvite" => Content::GroupInvite(payload.group_invite_message.unwrap()),
        "pin" => Content::Pin {
            key: proto::MessageKey::decode(hex(case["keyWire"].as_str().unwrap()).as_slice())
                .unwrap(),
            kind: r["type"].as_i64().unwrap() as i32,
            duration_seconds: r["time"].as_u64().map(|n| n as u32),
        },
        "buttonReply" => {
            if r["type"] == "template" {
                Content::TemplateButtonReply {
                    id: r["buttonReply"]["id"].as_str().unwrap().into(),
                    display_text: r["buttonReply"]["displayText"].as_str().unwrap().into(),
                    index: r["buttonReply"]["index"].as_u64().unwrap() as u32,
                }
            } else {
                Content::ButtonReply {
                    id: r["buttonReply"]["id"].as_str().unwrap().into(),
                    display_text: r["buttonReply"]["displayText"].as_str().unwrap().into(),
                }
            }
        }
        "listReply" => Content::ListReply(payload.list_response_message.unwrap()),
        "event" => {
            let event = payload.event_message.unwrap();
            let e = &r["event"];
            Content::Event(Box::new(Event {
                name: event.name.unwrap(),
                description: event.description,
                start_time: event.start_time.unwrap(),
                end_time: event.end_time,
                location: event.location,
                call: e["call"].as_str().map(|s| {
                    if s == "audio" {
                        CallKind::Audio
                    } else {
                        CallKind::Video
                    }
                }),
                is_canceled: e["isCancelled"].as_bool(),
                is_schedule_call: e["isScheduleCall"].as_bool(),
                extra_guests_allowed: e["extraGuestsAllowed"].as_bool(),
                message_secret: bytes(&e["messageSecret"]),
                reminder_offset_sec: None,
            }))
        }
        "poll" => {
            let p = &r["poll"];
            Content::Poll(Box::new(Poll {
                name: p["name"].as_str().unwrap().into(),
                values: p["values"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().into())
                    .collect(),
                selectable_count: p["selectableCount"].as_i64(),
                to_announcement_group: p["toAnnouncementGroup"] == true,
                message_secret: bytes(&p["messageSecret"]),
                content_type: None,
                option_image_hashes: None,
            }))
        }
        "album" => Content::Album {
            expected_image_count: r["album"]["expectedImageCount"].as_u64().map(|v| v as u32),
            expected_video_count: r["album"]["expectedVideoCount"].as_u64().map(|v| v as u32),
        },
        "sharePhoneNumber" => Content::SharePhoneNumber,
        "requestPhoneNumber" => Content::RequestPhoneNumber,
        "limitSharing" => Content::LimitSharing(r["limitSharing"] == true),
        "prepared" => Content::PreparedMedia(Box::new(payload)),
        kind => panic!("unknown kind {kind}"),
    }
}
fn modifiers(case: &Value) -> Modifiers {
    let m = &case["modifier"];
    Modifiers {
        view_once: m["viewOnce"] == true,
        mention_all: m["mentionAll"] == true,
        mentions: m["mentions"]
            .as_array()
            .map(|v| v.iter().map(|s| s.as_str().unwrap().into()).collect())
            .unwrap_or_default(),
        edit: m.get("edit").map(key),
        album_parent_key: m.get("albumParentKey").map(key),
        association: None,
        context: case["context"].as_str().map(|s| ContextPatch {
            value: proto::ContextInfo::decode(hex(s).as_slice()).unwrap(),
            clear_fields: {
                let mut fields = vec![];
                if m["contextInfo"]["mentionedJid"]
                    .as_array()
                    .is_some_and(Vec::is_empty)
                {
                    fields.push(ContextField::MentionedJid);
                }
                if m["contextInfo"]
                    .get("participant")
                    .is_some_and(Value::is_null)
                {
                    fields.push(ContextField::Participant);
                }
                fields
            },
        }),
    }
}
#[tokio::test]
async fn high_level_content_and_hook_order_match_original_upstream() {
    for (i, case) in fixture()["cases"].as_array().unwrap().iter().enumerate() {
        let hooks = Hooks::new(case["hooks"].clone());
        let o = &case["options"];
        let options = ContentOptions {
            media: Default::default(),
            background_color: o.get("backgroundColor").map(|v| match v {
                Value::String(s) => Color::Hex(s.clone()),
                _ => Color::Number(v.as_f64().unwrap()),
            }),
            font: o["font"].as_i64().map(|v| v as i32),
            sound_sticker_forwards: false,
        };
        let actual = generation::content(&input(case), &modifiers(case), &options, &hooks).await;
        if !case["error"].is_null() {
            let error = actual.expect_err(&format!("case {i}: {case}"));
            assert_eq!(
                error.status_code(),
                case["error"]["status"].as_u64().map(|v| v as u16),
                "case {i}: {case}"
            );
        } else {
            assert_eq!(
                actual.unwrap().encode_to_vec(),
                hex(case["output"].as_str().unwrap()),
                "case {i}: {case}"
            );
        }
        assert_eq!(
            *hooks.calls.lock().unwrap(),
            case["calls"].as_array().unwrap().clone(),
            "calls in case {i}"
        );
    }
}
#[test]
fn url_extraction_matches_source_regex_and_whitespace() {
    for case in fixture()["urls"].as_array().unwrap() {
        assert_eq!(
            extract_url(case["text"].as_str().unwrap()),
            case["url"].as_str(),
            "{case}"
        );
    }
}
#[tokio::test]
async fn default_entropy_and_combined_generation_produce_relay_ready_messages() {
    let hooks = DefaultContentHooks;
    let content = Content::text("hello");
    let first = generation::content(
        &content,
        &Modifiers::default(),
        &ContentOptions::default(),
        &hooks,
    )
    .await
    .unwrap();
    let second = generation::content(
        &content,
        &Modifiers::default(),
        &ContentOptions::default(),
        &hooks,
    )
    .await
    .unwrap();
    let a = first.message_context_info.unwrap().message_secret.unwrap();
    assert_eq!(a.len(), 32);
    assert_ne!(
        a,
        second.message_context_info.unwrap().message_secret.unwrap()
    );
    let full = generate(
        "group@g.us",
        &content,
        &Modifiers::default(),
        &ContentOptions::default(),
        &Options {
            user_jid: "100:7@s.whatsapp.net".into(),
            message_id: Some("GENERATED".into()),
            ephemeral_expiration: Some(60),
            ..Default::default()
        },
        &hooks,
    )
    .await
    .unwrap();
    assert_eq!(full.participant.as_deref(), Some("100:7@s.whatsapp.net"));
    assert_eq!(full.key.unwrap().id.as_deref(), Some("GENERATED"));
    assert_eq!(
        full.message
            .unwrap()
            .extended_text_message
            .unwrap()
            .context_info
            .unwrap()
            .expiration,
        Some(60)
    );
    let reaction = Content::Reaction(Box::new(proto::message::ReactionMessage {
        text: Some("💚".into()),
        ..Default::default()
    }));
    let generated = generation::content(
        &reaction,
        &Modifiers::default(),
        &ContentOptions::default(),
        &hooks,
    )
    .await
    .unwrap();
    assert!(generated.message_context_info.is_none());
    assert!(
        generated
            .reaction_message
            .unwrap()
            .sender_timestamp_ms
            .unwrap()
            > 0
    );
}
#[tokio::test]
async fn upstream_content_objects_parse_to_the_same_messages() {
    let mut checked = 0;
    for (i, case) in fixture()["cases"].as_array().unwrap().iter().enumerate() {
        if case["kind"] == "prepared" {
            continue;
        }
        let mut request = case["request"].clone();
        for (name, value) in case["modifier"].as_object().unwrap() {
            request[name] = value.clone();
        }
        let hooks = Hooks::new(case["hooks"].clone());
        let o = &case["options"];
        let options = ContentOptions {
            media: Default::default(),
            background_color: o.get("backgroundColor").map(|v| match v {
                Value::String(s) => Color::Hex(s.clone()),
                _ => Color::Number(v.as_f64().unwrap()),
            }),
            font: o["font"].as_i64().map(|v| v as i32),
            sound_sticker_forwards: false,
        };
        let actual = match content_from_json(&request) {
            Ok((content, modifiers)) => {
                generation::content(&content, &modifiers, &options, &hooks).await
            }
            Err(error) => Err(error),
        };
        if !case["error"].is_null() {
            let error = actual.expect_err(&format!("case {i}: {case}"));
            assert_eq!(
                error.status_code(),
                case["error"]["status"].as_u64().map(|v| v as u16),
                "case {i}: {case}"
            );
        } else {
            assert_eq!(
                actual
                    .unwrap_or_else(|e| panic!("case {i}: {e} {case}"))
                    .encode_to_vec(),
                hex(case["output"].as_str().unwrap()),
                "case {i}: {case}"
            );
        }
        checked += 1;
    }
    assert!(checked > 300, "{checked}");
}
#[test]
fn upstream_media_objects_become_media_requests_and_options_parse() {
    use baileys_rs::media::{Input, Payload};
    let (content, modifiers) = content_from_json(&json!({
        "image":{"url":"https://example.com/a.png"},
        "caption":"look","mimetype":"image/png","viewOnce":true,"mentions":["300@lid"]
    }))
    .unwrap();
    let Content::Media(request) = content else {
        panic!()
    };
    assert!(matches!(&request.input, Input::Url(url) if url == "https://example.com/a.png"));
    let Payload::Image(image) = &request.payload else {
        panic!()
    };
    assert_eq!(image.caption.as_deref(), Some("look"));
    assert_eq!(image.mimetype.as_deref(), Some("image/png"));
    assert_eq!(image.view_once, Some(true));
    assert!(modifiers.view_once);
    assert_eq!(modifiers.mentions, vec!["300@lid"]);
    // Upstream keeps the last media key present in MEDIA_KEYS order.
    let (content, _) = content_from_json(&json!({
        "image":{"type":"Buffer","data":[1]},"document":{"type":"Buffer","data":"Ag=="},"fileName":"a.pdf"
    }))
    .unwrap();
    let Content::Media(request) = content else {
        panic!()
    };
    assert!(matches!(&request.input, Input::Bytes(b) if b.as_ref() == [2]));
    assert!(
        matches!(&request.payload, Payload::Document(d) if d.file_name.as_deref() == Some("a.pdf"))
    );
    // Text takes precedence over media, as in generateWAMessageContent.
    assert!(matches!(
        content_from_json(&json!({"text":"hi","image":{"url":"x"}}))
            .unwrap()
            .0,
        Content::Text(_)
    ));
    assert!(matches!(
        content_from_json(&json!({"ptv":true,"video":{"url":"v.mp4"}}))
            .unwrap()
            .0,
        Content::VideoNote {
            input: Input::Url(_),
            ..
        }
    ));
    let error = content_from_json(&json!({"unknown":1})).unwrap_err();
    assert_eq!(error.to_string(), "Invalid media type");
    assert_eq!(error.status_code(), Some(400));
    assert!(content_from_json(&json!("text")).is_err());

    let options = baileys_rs::socket::SendOptions::from_json(&json!({
        "quoted":{"key":{"remoteJid":"200@s.whatsapp.net","remoteJidAlt":"900@lid","id":"Q","fromMe":false},"message":{"conversation":"q"}},
        "ephemeralExpiration":"86400","messageId":"ID","timestamp":1_700_000_000_999u64,
        "statusJidList":["200@s.whatsapp.net"],"font":2
    }))
    .unwrap();
    assert_eq!(options.quoted_remote_jid_alt.as_deref(), Some("900@lid"));
    let quoted = options.quoted.unwrap();
    assert_eq!(quoted.key.unwrap().id.as_deref(), Some("Q"));
    assert_eq!(options.ephemeral_expiration, Some(86400));
    assert_eq!(options.message_id.as_deref(), Some("ID"));
    assert_eq!(options.timestamp_seconds, Some(1_700_000_000));
    assert_eq!(options.status_jid_list, vec!["200@s.whatsapp.net"]);
    assert_eq!(options.content.font, Some(2));
    assert!(baileys_rs::socket::SendOptions::from_json(&json!({"messageId":5})).is_err());
}

/// `requestLocation` (upstream 7.3.0, 8f3acd03) against 7.3.1's
/// generateWAMessageFromContent (`scripts/generate-small-batch-fixtures.mjs`):
/// an empty `requestLocationMessage` with a message secret, which takes a
/// quote, a disappearing timer and mentions like any message with context
/// info.
#[tokio::test]
async fn request_location_matches_upstream_7_3_1() {
    use baileys_rs::messages::generation::{self as g, ContentHooks};
    struct Secret(Vec<u8>);
    impl ContentHooks for Secret {
        fn message_secret(&self) -> Result<Vec<u8>, g::Error> {
            Ok(self.0.clone())
        }
    }
    let fixture: Value = serde_json::from_str(include_str!("fixtures/small_batch.json")).unwrap();
    let cases = fixture["location"].as_array().unwrap();
    assert_eq!(cases.len(), 4);
    let quoted = proto::WebMessageInfo {
        key: Some(proto::MessageKey {
            remote_jid: Some("200@s.whatsapp.net".into()),
            from_me: Some(false),
            id: Some("3EB0QUOTED".into()),
            ..Default::default()
        }),
        message: Some(proto::Message {
            conversation: Some("where are you?".into()),
            ..Default::default()
        }),
        ..Default::default()
    };
    for (i, case) in cases.iter().enumerate() {
        let expected =
            proto::Message::decode(hex(case["message"].as_str().unwrap()).as_slice()).unwrap();
        let secret = expected
            .message_context_info
            .as_ref()
            .and_then(|c| c.message_secret.clone())
            .unwrap();
        let mut input = json!({"requestLocation": true});
        if !case["mentions"].is_null() {
            input["mentions"] = case["mentions"].clone();
        }
        let (content, modifiers) = g::content_from_json(&input).unwrap();
        assert!(matches!(content, g::Content::RequestLocation));
        let message = g::content(&content, &modifiers, &Default::default(), &Secret(secret))
            .await
            .unwrap();
        let options = g::Options {
            user_jid: "100:1@s.whatsapp.net".into(),
            message_id: Some("3EB0LOCATION".into()),
            timestamp_seconds: Some(1700000000),
            quoted: (case["options"]["quoted"] == true).then(|| quoted.clone()),
            quoted_remote_jid_alt: None,
            ephemeral_expiration: case["options"]["ephemeralExpiration"]
                .as_u64()
                .map(|v| v as u32),
            channel_quotes: false,
            group_status: false,
            sound_sticker_quotes: false,
        };
        let built = g::from_content("200@s.whatsapp.net", message, &options).unwrap();
        assert_eq!(built.message.unwrap(), expected, "case {i}");
    }
    // A falsy value still asks, as upstream's hasNonNullishProperty; null doesn't.
    let (content, _) = g::content_from_json(&json!({"requestLocation": false})).unwrap();
    assert!(matches!(content, g::Content::RequestLocation));
    assert!(g::content_from_json(&json!({"requestLocation": null})).is_err());
}
