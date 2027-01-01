use baileys_rs::{
    auth::*,
    binary::{self, BinaryNode},
    devices::Device,
    messages, privacy, proto, relay,
    signal::{self, group},
};
use prost::Message as _;
use serde_json::Value;
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/relay-stanza.json")).unwrap()
}
fn hex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn decode(v: &Value) -> BinaryNode {
    binary::decode(&hex(v.as_str().unwrap())).unwrap()
}
struct RetryOracle;
impl relay::Encryptor for RetryOracle {
    fn encrypt(&self, _: &str, data: &[u8]) -> Result<signal::direct::Encrypted, relay::Error> {
        Ok(signal::direct::Encrypted {
            kind: signal::direct::MessageType::Signal,
            ciphertext: data.to_vec(),
        })
    }
}
#[test]
fn assemblies_match_original_routing_identity_reporting_privacy_and_node_order() {
    for case in fixture()["assembled"].as_array().unwrap() {
        let config = &case["config"];
        let destination = config["destination"]
            .as_str()
            .unwrap_or("200@s.whatsapp.net");
        let message =
            proto::Message::decode(hex(case["message"].as_str().unwrap()).as_slice()).unwrap();
        let account = proto::AdvSignedDeviceIdentity::decode(
            hex(case["account"].as_str().unwrap()).as_slice(),
        )
        .unwrap();
        let options = relay::StanzaOptions {
            retry: config.get("participant").map(|p| relay::Retry {
                jid: p["jid"].as_str().unwrap().into(),
                count: p["count"].as_u64().unwrap() as u32,
            }),
            additional_attributes: config
                .get("attrs")
                .map(|v| serde_json::from_value(v.clone()).unwrap())
                .unwrap_or_default(),
            additional_nodes: if config["additional"].as_bool() == Some(true) {
                vec![BinaryNode::new("extra")]
            } else {
                vec![]
            },
        };
        let store = SqliteAuthStore::in_memory().unwrap();
        let repo = privacy::Repository::new(store.clone());
        if let Some(token) = config.get("token") {
            store
                .set(&[KeyMutation::put(
                    destination,
                    KeyValue::Tctoken(TcToken {
                        token: serde_json::from_value(token.clone()).unwrap(),
                        timestamp: config["timestamp"].as_str().map(Into::into),
                        sender_timestamp: Some(1700000000),
                        extra: Default::default(),
                    }),
                )])
                .unwrap();
        }
        let token = if relay::is_one_to_one(destination, &options).unwrap() {
            repo.relay_token(destination, 1700000000).unwrap()
        } else {
            None
        };
        let cleared = store
            .get(KeyCategory::Tctoken, &[destination.into()])
            .unwrap()
            .get(destination)
            .is_some_and(|v| matches!(v,KeyValue::Tctoken(t) if t.token.is_empty()));
        assert_eq!(cleared, case["cleared"].as_bool().unwrap());
        let report_bytes = messages::pad_with_byte(&message.encode_to_vec(), 8);
        let pkmsg = case["content"]
            .as_array()
            .unwrap()
            .iter()
            .map(decode)
            .any(|n| n.attrs.get("type").is_some_and(|t| t == "pkmsg"));
        let result = relay::assemble(relay::Stanza {
            destination,
            id: "STANZA-ID",
            message: &message,
            me: "100:7@s.whatsapp.net",
            me_lid: Some("900:7@lid"),
            options: &options,
            content: case["content"]
                .as_array()
                .unwrap()
                .iter()
                .map(decode)
                .collect(),
            participants: case["participants"]
                .as_array()
                .unwrap()
                .iter()
                .map(decode)
                .collect(),
            // Rust-only: a resend names our device only with a pkmsg.
            include_device_identity: config["identity"].as_bool().unwrap_or(false)
                || (options.retry.is_some() && pkmsg),
            account: Some(&account),
            reporting: config["report"]
                .as_bool()
                .unwrap_or(false)
                .then_some((&message, report_bytes.as_slice())),
            privacy_token: token.as_deref(),
            privacy_token_on_1_to_1: config["privacyEnabled"].as_bool().unwrap_or(false),
            cstoken: None,
        })
        .unwrap();
        assert!(result.reporting_error.is_none());
        let mut expected = binary::decode(&hex(case["wire"].as_str().unwrap())).unwrap();
        if options.retry.is_some() && !pkmsg {
            // Upstream names our device on every resend; the server drops
            // a `msg` resend that does (lab check of 2026-12-26).
            let Some(baileys_rs::binary::NodeContent::Children(children)) = &mut expected.content
            else {
                panic!("a resend without children")
            };
            let before = children.len();
            children.retain(|c| c.tag != "device-identity");
            assert_eq!(children.len(), before - 1, "{config}");
        }
        assert_eq!(
            binary::encode(&result.node).unwrap(),
            binary::encode(&expected).unwrap(),
            "{config}"
        );
    }
}
#[test]
fn retry_payload_and_newsletter_bytes_match_original() {
    let fixture = fixture();
    for case in fixture["retries"].as_array().unwrap() {
        let message =
            proto::Message::decode(hex(case["message"].as_str().unwrap()).as_slice()).unwrap();
        let destination = case["destination"].as_str().unwrap();
        let distribution = (destination != "200@s.whatsapp.net"
            && !case["available"].as_array().unwrap().is_empty())
        .then_some([3, 4]);
        // Upstream 7.3.0: the resend goes through the patch hook. The modes
        // mirror the generator's synthetic hooks.
        let calls = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
        let seen = calls.clone();
        let mode = case["patch"].as_str().map(str::to_owned);
        let patch = relay::MessagePatch::new(move |message, recipients| {
            seen.lock()
                .unwrap()
                .push(recipients.map(<[String]>::to_vec));
            let mut patched = message.clone();
            Ok(match mode.as_deref() {
                Some("shared") => {
                    patched.conversation = Some("patched shared".into());
                    relay::Patch::Shared(Box::new(patched))
                }
                Some("array") => {
                    patched.conversation = Some("patched array".into());
                    relay::Patch::PerRecipient(match recipients {
                        Some(recipients) => recipients
                            .iter()
                            .map(|jid| relay::PatchedMessage {
                                recipient_jid: Some(jid.clone()),
                                message: patched.clone(),
                            })
                            .collect(),
                        None => vec![relay::PatchedMessage {
                            recipient_jid: None,
                            message: patched,
                        }],
                    })
                }
                Some("missing") => relay::Patch::PerRecipient(vec![relay::PatchedMessage {
                    recipient_jid: Some("999:9@s.whatsapp.net".into()),
                    message: patched,
                }]),
                _ => relay::Patch::Shared(Box::new(patched)),
            })
        });
        let payload = relay::retry_payload(
            destination,
            &message,
            case["recipient"].as_str().unwrap(),
            "100:7@s.whatsapp.net",
            Some("900:7@lid"),
            distribution.as_ref().map(|b| b.as_slice()),
            &patch,
        );
        if case.get("error").is_some() {
            assert_eq!(case["error"], 400, "{case}");
            assert!(matches!(payload, Err(relay::Error::Patch(_))), "{case}");
            continue;
        }
        let payload = payload.unwrap();
        if let Some(hook) = case.get("hook") {
            assert_eq!(serde_json::json!(*calls.lock().unwrap()), *hook, "{case}");
        }
        assert_eq!(
            messages::pad_with_byte(&payload.encode_to_vec(), 8),
            hex(case["wire"].as_str().unwrap())
        );
        let retry = relay::Retry {
            jid: case["recipient"].as_str().unwrap().into(),
            count: 2,
        };
        let attributes = case
            .get("extraAttrs")
            .map(|v| serde_json::from_value(v.clone()).unwrap())
            .unwrap_or_default();
        let node =
            relay::encrypt_retry_with_byte(&retry, &payload, &attributes, &RetryOracle, 8).unwrap();
        assert_eq!(
            binary::encode(&node).unwrap(),
            hex(case["node"].as_str().unwrap())
        );
    }
    for case in fixture["newsletters"].as_array().unwrap() {
        let message =
            proto::Message::decode(hex(case["message"].as_str().unwrap()).as_slice()).unwrap();
        let options = relay::StanzaOptions {
            additional_attributes: serde_json::from_value(case["attrs"].clone()).unwrap(),
            additional_nodes: vec![BinaryNode::new("extra")],
            ..Default::default()
        };
        let node =
            relay::newsletter_stanza("123@newsletter", "STANZA-ID", &message, &message, &options)
                .unwrap();
        assert_eq!(
            binary::encode(&node).unwrap(),
            hex(case["wire"].as_str().unwrap())
        );
    }
    // As upstream, a device whose JID does not parse is not ours.
    let odd = [Device {
        jid: "odd".into(),
        ..serde_json::from_value(fixture["splits"][1]["devices"][0].clone()).unwrap()
    }];
    let recipients = relay::direct_recipients(&odd, "100:7@s.whatsapp.net", None).unwrap();
    assert_eq!(recipients.other, ["odd"]);
    for case in fixture["splits"].as_array().unwrap() {
        let devices: Vec<Device> = serde_json::from_value(case["devices"].clone()).unwrap();
        let recipients =
            relay::direct_recipients(&devices, "100:7@s.whatsapp.net", Some("900:7@lid")).unwrap();
        assert_eq!(
            serde_json::json!({"all":recipients.all,"own":recipients.own,"other":recipients.other}),
            case["expected"]
        );
    }
}
#[test]
fn retry_prefers_lid_sender_key_and_retains_corrupt_record_on_warning() {
    let store = SqliteAuthStore::in_memory().unwrap();
    let group = group::Repository::new(store.clone());
    let pn = signal::SenderKeyName::new("group@g.us", "100:7@s.whatsapp.net").unwrap();
    let lid = signal::SenderKeyName::new("group@g.us", "900:7@lid").unwrap();
    assert!(
        relay::retry_distribution(
            &group,
            "group@g.us",
            "100:7@s.whatsapp.net",
            Some("900:7@lid")
        )
        .unwrap()
        .bytes
        .is_none()
    );
    let pn_bytes = group.distribution(&pn).unwrap();
    assert_eq!(
        relay::retry_distribution(&group, "group@g.us", "100:7@s.whatsapp.net", Some(""))
            .unwrap()
            .bytes,
        Some(pn_bytes.clone())
    );
    assert_eq!(
        relay::retry_distribution(
            &group,
            "group@g.us",
            "100:7@s.whatsapp.net",
            Some("900:7@lid")
        )
        .unwrap()
        .bytes,
        Some(pn_bytes)
    );
    let lid_bytes = group.distribution(&lid).unwrap();
    assert_eq!(
        relay::retry_distribution(
            &group,
            "group@g.us",
            "100:7@s.whatsapp.net",
            Some("900:7@lid")
        )
        .unwrap()
        .bytes,
        Some(lid_bytes)
    );
    store
        .set(&[KeyMutation::put(
            lid.to_string(),
            KeyValue::SenderKey(vec![0xff]),
        )])
        .unwrap();
    let result = relay::retry_distribution(
        &group,
        "group@g.us",
        "100:7@s.whatsapp.net",
        Some("900:7@lid"),
    )
    .unwrap();
    assert!(result.warning.is_some());
    assert!(result.bytes.is_none());
    assert!(
        relay::retry_distribution(
            &group,
            "200@s.whatsapp.net",
            "100:7@s.whatsapp.net",
            Some("900:7@lid")
        )
        .unwrap()
        .bytes
        .is_none()
    );
    let reaction = proto::Message {
        reaction_message: Some(Default::default()),
        ..Default::default()
    };
    assert_eq!(
        relay::encrypted_attributes(&reaction)["decrypt-fail"],
        "hide"
    );
    let vote = proto::Message {
        poll_update_message: Some(proto::message::PollUpdateMessage {
            vote: Some(Default::default()),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(relay::encrypted_attributes(&vote)["decrypt-fail"], "hide");
    // Upstream master #3275: a scheduled message's placeholder and its unschedule.
    let scheduled = proto::Message {
        conditional_reveal_message: Some(Default::default()),
        ..Default::default()
    };
    assert_eq!(
        relay::encrypted_attributes(&scheduled)["decrypt-fail"],
        "hide"
    );
    let unschedule = proto::Message {
        protocol_message: Some(Box::new(proto::message::ProtocolMessage {
            r#type: Some(proto::message::protocol_message::Type::MessageUnschedule as i32),
            ..Default::default()
        })),
        ..Default::default()
    };
    assert_eq!(
        relay::encrypted_attributes(&unschedule)["decrypt-fail"],
        "hide"
    );
    let image = proto::Message {
        image_message: Some(Default::default()),
        ..Default::default()
    };
    assert_eq!(relay::encrypted_attributes(&image)["mediatype"], "image");
    let invalid_retry = relay::StanzaOptions {
        retry: Some(relay::Retry {
            jid: "invalid".into(),
            count: 1,
        }),
        ..Default::default()
    };
    assert!(
        relay::newsletter_stanza("123@newsletter", "id", &image, &image, &invalid_retry).is_err()
    );
    let options = relay::StanzaOptions::default();
    assert!(matches!(
        relay::assemble(relay::Stanza {
            destination: "200@s.whatsapp.net",
            id: "id",
            message: &image,
            me: "100@s.whatsapp.net",
            me_lid: None,
            options: &options,
            content: vec![],
            participants: vec![],
            include_device_identity: true,
            account: None,
            reporting: None,
            privacy_token: None,
            privacy_token_on_1_to_1: false,
            cstoken: None,
        }),
        Err(relay::Error::Identity)
    ));
}

/// Upstream 7.2.1 (#3090), cases of its `enc-mediatype.test.ts`, and the album
/// parent of 7.2.2 (#3119).
#[test]
fn the_encrypted_media_type_looks_inside_wrappers() {
    use proto::message as m;
    let of = |fill: &dyn Fn(&mut proto::Message)| {
        let mut message = proto::Message::default();
        fill(&mut message);
        message
    };
    let wrap = |inner: &proto::Message| {
        Some(Box::new(m::FutureProofMessage {
            message: Some(Box::new(inner.clone())),
        }))
    };
    let text = of(&|x| x.conversation = Some("hi".into()));
    let image = of(&|x| x.image_message = Some(Default::default()));
    let video = of(&|x| x.video_message = Some(Default::default()));
    let document = of(&|x| x.document_message = Some(Default::default()));
    let voice = of(&|x| {
        x.audio_message = Some(Box::new(m::AudioMessage {
            ptt: Some(true),
            ..Default::default()
        }))
    });
    let once = of(&|x| x.view_once_message = wrap(&image));
    let location = |live| {
        of(&|x| {
            x.location_message = Some(Box::new(m::LocationMessage {
                is_live: live,
                ..Default::default()
            }))
        })
    };
    let mut deep = image.clone();
    for _ in 0..11 {
        deep = of(&|x| x.ephemeral_message = wrap(&deep));
    }
    for (label, message, media, stanza) in [
        ("view once image", once.clone(), "image", "media"),
        (
            "view once video",
            of(&|x| x.view_once_message = wrap(&video)),
            "video",
            "media",
        ),
        (
            "view once voice note",
            of(&|x| x.view_once_message_v2_extension = wrap(&voice)),
            "ptt",
            "media",
        ),
        (
            "view once v2 image",
            of(&|x| x.view_once_message_v2 = wrap(&image)),
            "image",
            "media",
        ),
        (
            "disappearing image",
            of(&|x| x.ephemeral_message = wrap(&image)),
            "image",
            "media",
        ),
        (
            "disappearing view once image",
            of(&|x| x.ephemeral_message = wrap(&once)),
            "image",
            "media",
        ),
        (
            "document with caption",
            of(&|x| x.document_with_caption_message = wrap(&document)),
            "document",
            "media",
        ),
        // The stanza type unwraps it since upstream master #3309.
        (
            "group mention",
            of(&|x| x.group_mentioned_message = wrap(&image)),
            "image",
            "media",
        ),
        (
            "associated child",
            of(&|x| x.associated_child_message = wrap(&image)),
            "image",
            "media",
        ),
        (
            "round video",
            of(&|x| x.ptv_message = Some(Default::default())),
            "ptv",
            "media",
        ),
        // Since upstream master #3313 (dbc03174) the stanza type follows the
        // `<enc>` media type, so these are `media` too.
        ("location", location(None), "location", "media"),
        (
            "live location",
            location(Some(true)),
            "livelocation",
            "media",
        ),
        // Upstream master 799ed30304 (ported early): group status posts are unwrapped too.
        (
            "group status image",
            of(&|x| x.group_status_message_v2 = wrap(&image)),
            "image",
            "media",
        ),
        (
            "group status v1 document",
            of(&|x| x.group_status_message = wrap(&document)),
            "document",
            "media",
        ),
        ("plain image", image, "image", "media"),
        (
            "album",
            of(&|x| x.album_message = Some(Default::default())),
            "collection",
            "media",
        ),
        ("text", text.clone(), "", "text"),
        (
            "view once text",
            of(&|x| x.view_once_message = wrap(&text)),
            "",
            "text",
        ),
        // Upstream too (relay.json's classifications, b3c2d0c5): `<enc>` gives
        // up past ten wrappers, but the stanza type reads the normalized
        // message, five wrappers in, whose media type is found.
        ("too deep", deep, "", "media"),
    ] {
        assert_eq!(relay::enc_media_type(&message), media, "{label}");
        assert_eq!(
            relay::encrypted_attributes(&message)
                .get("mediatype")
                .map(String::as_str),
            Some(media).filter(|m| !m.is_empty()),
            "{label}"
        );
        // The stanza's own type reads the media type of the normalized message.
        assert_eq!(relay::message_type(Some(&message)), stanza, "{label}");
    }
}

/// Upstream 7.2.0, #3026, with its own cases.
#[test]
fn view_once_media_is_marked_on_the_stanza() {
    let of = |edit: &dyn Fn(&mut proto::Message)| {
        let mut message = proto::Message::default();
        edit(&mut message);
        message
    };
    let wrap = |message: &proto::Message| {
        Some(Box::new(proto::message::FutureProofMessage {
            message: Some(Box::new(message.clone())),
        }))
    };
    let image = of(&|m| m.image_message = Some(Default::default()));
    let video = of(&|m| m.video_message = Some(Default::default()));
    let round = of(&|m| m.ptv_message = Some(Default::default()));
    let voice = of(&|m| m.audio_message = Some(Default::default()));
    let text = of(&|m| m.conversation = Some("hi".into()));
    let once = of(&|m| m.view_once_message = wrap(&image));
    let retry = relay::StanzaOptions {
        retry: Some(relay::Retry {
            jid: "200@s.whatsapp.net".into(),
            count: 1,
        }),
        ..Default::default()
    };
    let first = relay::StanzaOptions::default();
    for (label, message, options, marked) in [
        ("image", once.clone(), &first, true),
        ("image, resent", once.clone(), &retry, true),
        (
            "V2",
            of(&|m| m.view_once_message_v2 = wrap(&image)),
            &first,
            true,
        ),
        (
            "voice in V2 extension",
            of(&|m| m.view_once_message_v2_extension = wrap(&voice)),
            &first,
            true,
        ),
        (
            "video",
            of(&|m| m.view_once_message = wrap(&video)),
            &first,
            true,
        ),
        (
            "round video",
            of(&|m| m.view_once_message_v2 = wrap(&round)),
            &first,
            true,
        ),
        (
            "disappearing",
            of(&|m| m.ephemeral_message = wrap(&once)),
            &first,
            true,
        ),
        ("plain image", image.clone(), &first, false),
        ("text", text.clone(), &first, false),
        (
            "view once text",
            of(&|m| m.view_once_message = wrap(&text)),
            &first,
            false,
        ),
    ] {
        let account = proto::AdvSignedDeviceIdentity::default();
        let node = relay::assemble(relay::Stanza {
            destination: "200@s.whatsapp.net",
            id: "id",
            message: &message,
            me: "100@s.whatsapp.net",
            me_lid: None,
            options,
            content: vec![],
            participants: vec![],
            include_device_identity: false,
            account: Some(&account),
            reporting: None,
            privacy_token: None,
            privacy_token_on_1_to_1: false,
            cstoken: None,
        })
        .unwrap()
        .node;
        let expected = marked.then(|| BinaryNode::new("meta").attr("view_once", "true"));
        assert_eq!(node.child("meta"), expected.as_ref(), "{label}");
    }
}
/// Upstream master #2438: a `<cstoken>` goes only when no `<tctoken>` does,
/// in a 1:1 send, and not when the caller adds either node itself.
#[test]
fn a_cstoken_goes_only_without_a_tctoken() {
    let message = proto::Message {
        conversation: Some("hi".into()),
        ..Default::default()
    };
    let tags =
        |destination: &str, options: &relay::StanzaOptions, token: Option<&[u8]>, on: bool| {
            let node = relay::assemble(relay::Stanza {
                destination,
                id: "id",
                message: &message,
                me: "100@s.whatsapp.net",
                me_lid: Some("900@lid"),
                options,
                content: vec![],
                participants: vec![],
                include_device_identity: false,
                account: None,
                reporting: None,
                privacy_token: token,
                privacy_token_on_1_to_1: on,
                cstoken: Some(vec![9]),
            })
            .unwrap()
            .node;
            node.all_children()
                .iter()
                .map(|n| n.tag.clone())
                .collect::<Vec<_>>()
        };
    let plain = relay::StanzaOptions::default();
    assert_eq!(tags("922@lid", &plain, None, true), ["cstoken"]);
    assert_eq!(tags("922@lid", &plain, Some(&[]), true), ["cstoken"]);
    assert_eq!(tags("922@lid", &plain, Some(&[1]), true), ["tctoken"]);
    // A token that doesn't go (AB prop 10518 off) leaves room for the cstoken.
    assert_eq!(tags("922@lid", &plain, Some(&[1]), false), ["cstoken"]);
    assert!(tags("1@g.us", &plain, None, true).is_empty());
    for tag in ["tctoken", "cstoken"] {
        let options = relay::StanzaOptions {
            additional_nodes: vec![BinaryNode::new(tag)],
            ..Default::default()
        };
        assert_eq!(tags("922@lid", &options, None, true), [tag]);
    }
}
