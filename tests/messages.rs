use baileys_rs::{
    auth::{Credentials, KeyCategory, KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
    binary::{self, BinaryNode, NodeContent},
    crypto,
    messages::{self, Decryptor, Error, SignalDecryptor},
    proto,
    signal::{self, SenderKeyName, direct},
};
use prost::Message as _;
use serde_json::Value;

fn hex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .chunks(2)
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/messages.json")).unwrap()
}
fn node(v: &Value) -> BinaryNode {
    binary::decode(&hex(v["wire"].as_str().unwrap())).unwrap()
}
/// Envelope 3 (our own message with `sender_lid` and no recipient alternate)
/// expects our own LID as `remoteJidAlt` from 7.3.1; upstream #3267 leaves it
/// unset. A status posted under our LID is ours since 7.3.1 (#2904), where
/// the fixture's 7.0.2 took only our number.
#[test]
fn matches_upstream_envelopes_and_addressing_context() {
    let f = fixture();
    let lid_user = f["lid"].as_str().unwrap().split([':', '@']).next().unwrap();
    for (index, case) in f["envelopes"].as_array().unwrap().iter().enumerate() {
        let envelope = messages::decode_node(
            &node(case),
            f["me"].as_str().unwrap(),
            f["lid"].as_str().unwrap(),
        );
        if case.get("error").is_some() {
            assert!(envelope.is_err());
            continue;
        }
        let envelope = envelope.unwrap();
        let mut message =
            proto::WebMessageInfo::decode(hex(case["message"].as_str().unwrap()).as_slice())
                .unwrap();
        let key = message.key.as_mut().unwrap();
        if key.remote_jid.as_deref() == Some("status@broadcast")
            && key
                .participant
                .as_deref()
                .is_some_and(|p| p.starts_with(&format!("{lid_user}:")) && p.ends_with("@lid"))
        {
            assert_eq!(key.from_me, Some(false), "{index}");
            key.from_me = Some(true);
            message.status = Some(proto::web_message_info::Status::ServerAck as i32);
        }
        assert_eq!(envelope.message.encode_to_vec(), message.encode_to_vec());
        let mut expected = case["metadata"].clone();
        if index == 3 {
            assert_eq!(expected["remoteJidAlt"], "900@lid");
            expected["remoteJidAlt"] = Value::Null;
        }
        assert_eq!(
            serde_json::to_value(envelope.key_metadata).unwrap(),
            expected
        );
        assert_eq!(envelope.author, case["author"]);
        assert_eq!(envelope.sender, case["sender"]);
    }
    let missing_time = BinaryNode::new("message")
        .attr("id", "A")
        .attr("from", "200@s.whatsapp.net");
    assert!(messages::decode_node(&missing_time, "100@s.whatsapp.net", "900@lid").is_err());
}

struct Oracle {
    calls: std::sync::Mutex<Vec<Value>>,
}
impl Decryptor for Oracle {
    fn decrypt_direct(
        &self,
        author: &str,
        kind: direct::MessageType,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error> {
        self.calls.lock().unwrap().push(serde_json::json!({"kind":if kind == direct::MessageType::PreKey {"pkmsg"} else {"msg"},"author":author}));
        Ok(ciphertext.into())
    }
    fn decrypt_group(
        &self,
        sender: &str,
        author: &str,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error> {
        self.calls
            .lock()
            .unwrap()
            .push(serde_json::json!({"kind":"skmsg","group":sender,"author":author}));
        Ok(ciphertext.into())
    }
    fn process_distribution(
        &self,
        author: &str,
        distribution: &proto::message::SenderKeyDistributionMessage,
    ) -> Result<(), Error> {
        self.calls.lock().unwrap().push(serde_json::json!({"kind":"distribution","group":distribution.group_id,"author":author}));
        Ok(())
    }
}
#[test]
fn matches_upstream_payload_unwrapping_shallow_merge_and_stubs() {
    let f = fixture();
    for case in f["decryptions"].as_array().unwrap() {
        let oracle = Oracle {
            calls: Default::default(),
        };
        let decrypted = messages::decrypt_node(
            &node(case),
            f["me"].as_str().unwrap(),
            f["lid"].as_str().unwrap(),
            &oracle,
        )
        .unwrap();
        let mut expected =
            proto::WebMessageInfo::decode(hex(case["message"].as_str().unwrap()).as_slice())
                .unwrap();
        let mut actual = decrypted.envelope.message;
        // Upstream master #3271: a view-once message without content gets
        // the "absent" stub too (7.3.1 left it without one).
        if decrypted.envelope.key_metadata.is_view_once
            && expected.message.is_none()
            && expected.message_stub_type.is_none()
        {
            expected.message_stub_type = Some(proto::web_message_info::StubType::Ciphertext as i32);
            expected.message_stub_parameters = vec!["Message absent from node".into()];
        }
        if expected.message_stub_type.is_some() {
            assert!(!actual.message_stub_parameters.is_empty());
            // Prost and protobufjs use different diagnostic text for invalid protobufs/types.
            expected.message_stub_parameters.clear();
            actual.message_stub_parameters.clear();
        }
        assert_eq!(actual, expected);
        assert_eq!(
            serde_json::to_value(decrypted.envelope.key_metadata).unwrap(),
            case["metadata"]
        );
        assert_eq!(
            serde_json::to_value(decrypted.envelope.retry_count).unwrap(),
            case["retryCount"]
        );
        assert_eq!(
            *oracle.calls.lock().unwrap(),
            *case["calls"].as_array().unwrap()
        );
        assert!(decrypted.distribution_errors.is_empty());
    }
}

#[test]
fn matches_upstream_ids_and_padding_including_source_edge_behavior() {
    let f = fixture();
    for case in f["ids"].as_array().unwrap() {
        assert_eq!(
            messages::id_v2_with(case["user"].as_str(), 1700000000, &[7; 16]).unwrap(),
            case["id"]
        );
    }
    for case in f["pads"].as_array().unwrap() {
        let padded = messages::pad_with_byte(&[1, 2, 3], case["byte"].as_u64().unwrap() as u8);
        assert_eq!(padded, hex(case["wire"].as_str().unwrap()));
        assert_eq!(messages::unpad(&padded).unwrap(), [1, 2, 3]);
    }
    assert!(messages::unpad(&[]).is_err());
    assert!(messages::unpad(&[1, 4]).is_err());
    assert_eq!(messages::unpad(&[1, 0]).unwrap(), [1, 0]);
    assert_eq!(messages::unpad(&[1, 99, 2]).unwrap(), [1]);
    assert!(messages::unpad(&[17; 17]).unwrap().is_empty());
    assert!(messages::id_v2_with(Some(&format!("{}@lid", "a".repeat(40))), 0, &[0; 16]).is_err());
    let a = messages::generate_id().unwrap();
    let b = messages::generate_id().unwrap();
    assert!(a.starts_with("3EB0"));
    assert_eq!(a.len(), 40);
    assert_ne!(a, b);
    assert_eq!(messages::generate_id_v2(None).unwrap().len(), 22);
}

fn credentials(identity: u8, signed: u8, pre: u8) -> (SqliteAuthStore, Credentials) {
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = Credentials::generate().unwrap();
    creds.signed_identity_key = crypto::KeyPair::from_private([identity; 32]);
    creds.signed_pre_key = crypto::signed_key_pair(&creds.signed_identity_key, 5).unwrap();
    creds.signed_pre_key.key_pair = crypto::KeyPair::from_private([signed; 32]);
    creds.signed_pre_key.signature = creds
        .signed_identity_key
        .sign(&crypto::signal_public_key(&creds.signed_pre_key.key_pair.public).unwrap())
        .to_vec();
    store.save_credentials(&creds).unwrap();
    store
        .set(&[KeyMutation::put(
            "7",
            KeyValue::PreKey(crypto::KeyPair::from_private([pre; 32])),
        )])
        .unwrap();
    (store, creds)
}
fn message_node(from: &str, participant: Option<&str>, kind: &str, bytes: Vec<u8>) -> BinaryNode {
    let mut node = BinaryNode::new("message")
        .attr("id", "ABC")
        .attr("t", "1700000000")
        .attr("from", from);
    if let Some(participant) = participant {
        node = node.attr("participant", participant);
    }
    node.with_content(NodeContent::Children(vec![
        BinaryNode::new("enc")
            .attr("type", kind)
            .with_content(NodeContent::Bytes(bytes)),
    ]))
}

#[test]
fn native_signal_decrypts_direct_distributions_groups_and_rejects_replay() {
    let (a, _) = credentials(10, 11, 12);
    let (b, bc) = credentials(20, 21, 22);
    let alice = direct::Repository::new(a.clone());
    let bundle = direct::Bundle {
        registration_id: bc.registration_id.into(),
        identity: crypto::signal_public_key(&bc.signed_identity_key.public)
            .unwrap()
            .to_vec(),
        signed: direct::PublicPreKey {
            id: 5,
            public: crypto::signal_public_key(&bc.signed_pre_key.key_pair.public)
                .unwrap()
                .to_vec(),
        },
        signature: bc.signed_pre_key.signature.clone(),
        pre_key: Some(direct::PublicPreKey {
            id: 7,
            public: crypto::signal_public_key(&crypto::KeyPair::from_private([22; 32]).public)
                .unwrap()
                .to_vec(),
        }),
    };
    alice
        .inject_session("200:1@s.whatsapp.net", &bundle)
        .unwrap();
    let bob = SignalDecryptor::new(b.clone());
    let message = proto::Message {
        conversation: Some("hello encrypted peer".into()),
        ..Default::default()
    };
    let enc = alice
        .encrypt("200:1@s.whatsapp.net", &messages::encode(&message).unwrap())
        .unwrap();
    assert_eq!(enc.kind, direct::MessageType::PreKey);
    let node = message_node("100:1@s.whatsapp.net", None, "pkmsg", enc.ciphertext);
    let result = messages::decrypt_node(&node, "200@s.whatsapp.net", "800@lid", &bob).unwrap();
    assert_eq!(result.envelope.message.message, Some(message));
    assert!(result.envelope.message.message_stub_type.is_none());
    assert!(
        b.get(KeyCategory::PreKey, &["7".into()])
            .unwrap()
            .is_empty()
    );
    let replay = messages::decrypt_node(&node, "200@s.whatsapp.net", "800@lid", &bob).unwrap();
    assert_eq!(
        replay.envelope.message.message_stub_type,
        Some(proto::web_message_info::StubType::Ciphertext as i32)
    );
    // libsignal's text for a used message key: Baileys nacks the stanza (487)
    // and drops it, without a retry receipt.
    assert_eq!(
        replay
            .envelope
            .message
            .message_stub_parameters
            .first()
            .map(String::as_str),
        Some(messages::incoming::MISSING_KEYS)
    );
    assert!(matches!(
        messages::incoming::plan(&replay.envelope, &node, true, 0),
        messages::incoming::Plan::Drop { nack: Some(487) }
    ));

    let name = SenderKeyName::new("123@g.us", "100:1@s.whatsapp.net").unwrap();
    let group = signal::group::Repository::new(a);
    let group_message = proto::Message {
        conversation: Some("hello encrypted group".into()),
        ..Default::default()
    };
    let encrypted = group
        .encrypt(&name, &messages::encode(&group_message).unwrap())
        .unwrap();
    let distribution = proto::Message {
        sender_key_distribution_message: Some(proto::message::SenderKeyDistributionMessage {
            group_id: Some("123@g.us".into()),
            axolotl_sender_key_distribution_message: Some(encrypted.distribution),
        }),
        ..Default::default()
    };
    let enc = alice
        .encrypt(
            "200:1@s.whatsapp.net",
            &messages::encode(&distribution).unwrap(),
        )
        .unwrap();
    let mut node = message_node(
        "123@g.us",
        Some("100:1@s.whatsapp.net"),
        if enc.kind == direct::MessageType::PreKey {
            "pkmsg"
        } else {
            "msg"
        },
        enc.ciphertext,
    );
    let Some(NodeContent::Children(children)) = &mut node.content else {
        unreachable!()
    };
    children.push(
        BinaryNode::new("enc")
            .attr("type", "skmsg")
            .with_content(NodeContent::Bytes(encrypted.ciphertext)),
    );
    let result = messages::decrypt_node(&node, "200@s.whatsapp.net", "800@lid", &bob).unwrap();
    assert!(result.distribution_errors.is_empty());
    assert!(result.envelope.message.message_stub_type.is_none());
    let message = result.envelope.message.message.unwrap();
    assert_eq!(message.conversation, group_message.conversation);
    assert_eq!(
        message.sender_key_distribution_message,
        distribution.sender_key_distribution_message
    );
    assert!(bob.group.has_sender_key(&name).unwrap());
    // Clear Alice's pending prekey with a reply, so a recreated session could not
    // accidentally mask a lost session during envelope migration.
    let reply = bob
        .direct
        .encrypt("100:1@s.whatsapp.net", b"acknowledged")
        .unwrap();
    alice
        .decrypt("200:1@s.whatsapp.net", reply.kind, &reply.ciphertext)
        .unwrap();
    b.set(&[KeyMutation::put(
        "100",
        KeyValue::DeviceList(vec!["1".into()]),
    )])
    .unwrap();
    let message = proto::Message {
        conversation: Some("ordinary ratchet after LID migration".into()),
        ..Default::default()
    };
    let encrypted = alice
        .encrypt("200:1@s.whatsapp.net", &messages::encode(&message).unwrap())
        .unwrap();
    assert_eq!(encrypted.kind, direct::MessageType::Signal);
    let node = message_node("100:1@s.whatsapp.net", None, "msg", encrypted.ciphertext)
        .attr("sender_lid", "900@lid");
    let result = messages::decrypt_node(&node, "200@s.whatsapp.net", "800@lid", &bob).unwrap();
    assert!(result.mapping_errors.is_empty());
    assert!(result.envelope.message.message_stub_type.is_none());
    assert_eq!(result.envelope.message.message, Some(message));
    assert!(
        b.get(KeyCategory::Session, &["100.1".into()])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        b.get(KeyCategory::Session, &["900_1.1".into()])
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        bob.direct
            .lid_mapping()
            .get_lid_for_pn("100:1@s.whatsapp.net")
            .unwrap()
            .as_deref(),
        Some("900:1@lid")
    );
    // Existing mappings win over an alternative address on a later envelope.
    let encrypted = alice
        .encrypt(
            "200:1@s.whatsapp.net",
            &messages::encode(&proto::Message {
                conversation: Some("follow-up".into()),
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap();
    let node = message_node("100:1@s.whatsapp.net", None, "msg", encrypted.ciphertext)
        .attr("sender_lid", "901@lid");
    let result = messages::decrypt_node(&node, "200@s.whatsapp.net", "800@lid", &bob).unwrap();
    assert!(result.envelope.message.message_stub_type.is_none());
    assert_eq!(
        bob.direct
            .lid_mapping()
            .get_lid_for_pn("100@s.whatsapp.net")
            .unwrap()
            .as_deref(),
        Some("900@lid")
    );
}

#[test]
fn failed_distribution_is_reported_without_discarding_decoded_content() {
    let (store, _) = credentials(30, 31, 32);
    let message = proto::Message {
        conversation: Some("visible content".into()),
        sender_key_distribution_message: Some(Default::default()),
        ..Default::default()
    };
    let mut node = message_node(
        "100:1@s.whatsapp.net",
        None,
        "plaintext",
        message.encode_to_vec(),
    );
    // An explicit plaintext tag also exercises the newsletter/plaintext path.
    if let Some(NodeContent::Children(children)) = &mut node.content {
        children[0].tag = "plaintext".into();
    }
    let result = messages::decrypt_node(
        &node,
        "200@s.whatsapp.net",
        "800@lid",
        &SignalDecryptor::new(store),
    )
    .unwrap();
    assert_eq!(result.envelope.message.message, Some(message));
    assert!(result.envelope.message.message_stub_type.is_none());
    assert_eq!(result.distribution_errors.len(), 1);
    assert!(
        format!("{:?}", result.envelope)
            .find("visible content")
            .is_none()
    );
}

#[test]
fn failed_envelope_migration_reports_warning_and_preserves_source_mapping_order() {
    // Upstream 7.3.1 leaves an unusable row where it is, so the failure here
    // is the store's: the write of the moved row is refused.
    let (_, creds) = credentials(30, 31, 32);
    let folder = tempfile::tempdir().unwrap();
    let store = SqliteAuthStore::open(folder.path()).unwrap();
    store.save_credentials(&creds).unwrap();
    let fixtures: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/migration.json")).unwrap();
    let open = fixtures["cases"][0]["data"]["session"]["100.0"].clone();
    store
        .set(&[
            KeyMutation::put("100", KeyValue::DeviceList(vec!["1".into()])),
            KeyMutation::put("100.1", KeyValue::Session(open)),
        ])
        .unwrap();
    rusqlite::Connection::open(store.path().unwrap())
        .unwrap()
        .execute_batch("CREATE TRIGGER reject_move BEFORE INSERT ON signal_keys WHEN NEW.id='900_1.1' BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END;")
        .unwrap();
    let repo = SignalDecryptor::new(store.clone());
    let plaintext = proto::Message {
        conversation: Some("plaintext does not learn mappings".into()),
        ..Default::default()
    };
    let mut plain = message_node(
        "100:1@s.whatsapp.net",
        None,
        "plaintext",
        plaintext.encode_to_vec(),
    )
    .attr("sender_lid", "900@lid");
    if let Some(NodeContent::Children(children)) = &mut plain.content {
        children[0].tag = "plaintext".into();
    }
    let result = messages::decrypt_node(&plain, "200@s.whatsapp.net", "800@lid", &repo).unwrap();
    assert!(result.mapping_errors.is_empty());
    assert!(
        repo.direct
            .lid_mapping()
            .get_lid_for_pn("100@s.whatsapp.net")
            .unwrap()
            .is_none()
    );
    let node =
        message_node("100:1@s.whatsapp.net", None, "msg", vec![1]).attr("sender_lid", "900@lid");
    let result = messages::decrypt_node(&node, "200@s.whatsapp.net", "800@lid", &repo).unwrap();
    assert_eq!(result.mapping_errors.len(), 1);
    assert!(result.envelope.message.message_stub_type.is_some());
    assert_eq!(
        repo.direct
            .lid_mapping()
            .get_lid_for_pn("100@s.whatsapp.net")
            .unwrap()
            .as_deref(),
        Some("900@lid")
    );
    assert!(
        store
            .get(KeyCategory::Session, &["100.1".into()])
            .unwrap()
            .contains_key("100.1")
    );
    assert!(
        store
            .get(KeyCategory::Session, &["900_1.1".into()])
            .unwrap()
            .is_empty()
    );
}

/// Upstream 7.0.2 (GHSA-6v5f-rv4q-qmqr): a sender key distribution names its
/// group, which becomes part of a key store id; only group and broadcast
/// JIDs are accepted.
#[test]
fn sender_key_group_ids_must_be_group_or_broadcast_jids() {
    use baileys_rs::messages::is_sender_key_group_id;
    for id in [
        "123-456@g.us",
        "120363012345678901@g.us",
        "status@broadcast",
        "123@broadcast",
    ] {
        assert!(is_sender_key_group_id(id), "{id}");
    }
    for id in [
        "../../creds@g.us",
        "..\\creds@g.us",
        "123-@g.us",
        "-456@g.us",
        "1-2-3@g.us",
        "abc@g.us",
        "@g.us",
        "123@s.whatsapp.net",
        "123@lid",
        "status@g.us",
        "status@broadcast/x",
        "",
    ] {
        assert!(!is_sender_key_group_id(id), "{id}");
    }
}
#[test]
fn unwrapping_our_phones_message_keeps_the_wrapper_context() {
    // A poll created on our phone, seen live on 2026-12-07: the inner message
    // has no messageContextInfo, so the poll secret can only be on the wrapper.
    let wrap = |inner: proto::Message, outer: proto::MessageContextInfo| proto::Message {
        device_sent_message: Some(Box::new(proto::message::DeviceSentMessage {
            destination_jid: Some("100@s.whatsapp.net".into()),
            message: Some(Box::new(inner)),
            phash: None,
        })),
        message_context_info: Some(outer),
        ..Default::default()
    };
    let poll = proto::Message {
        poll_creation_message_v3: Some(Box::new(proto::message::PollCreationMessage {
            name: Some("Parity test".into()),
            selectable_options_count: Some(1),
            ..Default::default()
        })),
        ..Default::default()
    };
    let secret = vec![7u8; 32];
    let thread = proto::ThreadId {
        thread_type: Some(1),
        thread_key: None,
    };
    let unwrapped = messages::unwrap_device_sent_message(wrap(
        poll.clone(),
        proto::MessageContextInfo {
            message_secret: Some(secret.clone()),
            thread_id: vec![thread.clone()],
            ..Default::default()
        },
    ));
    assert!(unwrapped.device_sent_message.is_none());
    assert_eq!(
        unwrapped
            .poll_creation_message_v3
            .as_ref()
            .unwrap()
            .name
            .as_deref(),
        Some("Parity test")
    );
    let context = unwrapped.message_context_info.unwrap();
    assert_eq!(context.message_secret, Some(secret.clone()));
    assert_eq!(context.thread_id, vec![thread.clone()]);

    // The inner message's own fields win; the rest come from the wrapper
    // (upstream's cf1b1ed test).
    let mut inner = poll.clone();
    inner.message_context_info = Some(proto::MessageContextInfo {
        message_secret: Some(vec![1u8; 32]),
        support_payload: Some("inner".into()),
        capi_created_group: Some(false),
        ..Default::default()
    });
    let context = messages::unwrap_device_sent_message(wrap(
        inner,
        proto::MessageContextInfo {
            message_secret: Some(secret.clone()),
            support_payload: Some("outer".into()),
            capi_created_group: Some(true),
            reporting_token_version: Some(1),
            thread_id: vec![thread.clone()],
            ..Default::default()
        },
    ))
    .message_context_info
    .unwrap();
    assert_eq!(context.message_secret, Some(vec![1u8; 32]));
    assert_eq!(context.support_payload.as_deref(), Some("inner"));
    assert_eq!(context.capi_created_group, Some(false));
    assert_eq!(context.reporting_token_version, Some(1));
    assert_eq!(context.thread_id, vec![thread]);

    // Without a wrapper context the inner message is returned unchanged, and a
    // message that isn't wrapped is left alone.
    let bare = proto::Message {
        device_sent_message: Some(Box::new(proto::message::DeviceSentMessage {
            message: Some(Box::new(poll.clone())),
            ..Default::default()
        })),
        ..Default::default()
    };
    assert_eq!(messages::unwrap_device_sent_message(bare), poll);
    assert_eq!(messages::unwrap_device_sent_message(poll.clone()), poll);
}

/// Upstream 7.2.2 (#3113): the reason named in a retry receipt.
#[test]
fn a_failed_decryption_gives_whatsapp_webs_retry_reason() {
    use baileys_rs::{crypto, retry::Reason, signal::Error as Signal};
    struct Failing(
        Box<dyn Fn() -> Result<Vec<u8>, Error>>,
        Box<dyn Fn() -> Result<Vec<u8>, Error>>,
    );
    impl Decryptor for Failing {
        fn decrypt_direct(
            &self,
            _: &str,
            _: direct::MessageType,
            _: &[u8],
        ) -> Result<Vec<u8>, Error> {
            (self.0)()
        }
        fn decrypt_group(&self, _: &str, _: &str, _: &[u8]) -> Result<Vec<u8>, Error> {
            (self.1)()
        }
        fn process_distribution(
            &self,
            _: &str,
            _: &proto::message::SenderKeyDistributionMessage,
        ) -> Result<(), Error> {
            Ok(())
        }
    }
    let reason = |types: &[&str], pairwise: fn() -> Signal, group: fn() -> Signal| {
        let node = BinaryNode::new("message")
            .attr("id", "FAILED")
            .attr("from", "120363000000000001@g.us")
            .attr("participant", "222:5@lid")
            .attr("t", "1700000000")
            .with_content(NodeContent::Children(
                types
                    .iter()
                    .map(|kind| {
                        BinaryNode::new("enc")
                            .attr("type", *kind)
                            .with_content(NodeContent::Bytes(b"ct".to_vec()))
                    })
                    .collect(),
            ));
        let failing = Failing(
            Box::new(move || Err(pairwise().into())),
            Box::new(move || Err(group().into())),
        );
        messages::decrypt_node(&node, "200@s.whatsapp.net", "800@lid", &failing)
            .unwrap()
            .retry_reason
    };
    let no_key: fn() -> Signal = || Signal::NoSession;
    for (error, expected) in [
        (
            (|| Signal::NoSession) as fn() -> Signal,
            Some(Reason::SignalErrorNoSession),
        ),
        (
            || crypto::Error::PublicKey.into(),
            Some(Reason::SignalErrorInvalidKey),
        ),
        (|| Signal::Mac, Some(Reason::SignalErrorBadMac)),
        (|| Signal::Future, Some(Reason::SignalErrorFutureMessage)),
        (
            || Signal::Signature,
            Some(Reason::SignalErrorInvalidMessage),
        ),
        (|| Signal::Invalid, Some(Reason::SignalErrorInvalidMessage)),
        (|| Signal::MissingPreKey, None),
        (|| Signal::Replay, None),
    ] {
        assert_eq!(reason(&["msg"], error, no_key), expected, "{:?}", error());
    }
    assert_eq!(
        reason(&["skmsg"], no_key, no_key),
        Some(Reason::SignalErrorNoSession)
    );
    // The pairwise failure, not the missing sender key it causes, even when it
    // has no reason of its own.
    let both = &["pkmsg", "skmsg"];
    assert_eq!(
        reason(both, || Signal::Mac, no_key),
        Some(Reason::SignalErrorBadMac)
    );
    assert_eq!(reason(both, || Signal::MissingPreKey, no_key), None);
    // An already used pairwise key is not a failure to report.
    assert_eq!(
        reason(both, || Signal::Replay, no_key),
        Some(Reason::SignalErrorNoSession)
    );
}

fn bundle_to(creds: &Credentials, pre_key: u32) -> direct::Bundle {
    direct::Bundle {
        registration_id: creds.registration_id.into(),
        identity: crypto::signal_public_key(&creds.signed_identity_key.public)
            .unwrap()
            .to_vec(),
        signed: direct::PublicPreKey {
            id: 5,
            public: crypto::signal_public_key(&creds.signed_pre_key.key_pair.public)
                .unwrap()
                .to_vec(),
        },
        signature: creds.signed_pre_key.signature.clone(),
        pre_key: Some(direct::PublicPreKey {
            id: pre_key,
            public: crypto::signal_public_key(&crypto::KeyPair::from_private([22; 32]).public)
                .unwrap()
                .to_vec(),
        }),
    }
}

#[test]
fn a_failed_part_of_a_stanza_undoes_only_its_own_writes() {
    // One stanza, two parts from the same author: a good pkmsg, then a pkmsg
    // from another identity for a pre-key bob never had. The second part
    // stores the new identity before it fails; that write must be undone,
    // while the first part's session and pre-key use stay committed.
    let (a, ac) = credentials(10, 11, 12);
    let (c, _) = credentials(30, 31, 32);
    let (b, bc) = credentials(20, 21, 22);
    let alice = direct::Repository::new(a);
    alice
        .inject_session("200:1@s.whatsapp.net", &bundle_to(&bc, 7))
        .unwrap();
    let impostor = direct::Repository::new(c);
    impostor
        .inject_session("200:1@s.whatsapp.net", &bundle_to(&bc, 99))
        .unwrap();
    let message = proto::Message {
        conversation: Some("first part".into()),
        ..Default::default()
    };
    let good = alice
        .encrypt("200:1@s.whatsapp.net", &messages::encode(&message).unwrap())
        .unwrap();
    let bad = impostor
        .encrypt("200:1@s.whatsapp.net", &messages::encode(&message).unwrap())
        .unwrap();
    let mut node = message_node("100:1@s.whatsapp.net", None, "pkmsg", good.ciphertext);
    let Some(NodeContent::Children(children)) = &mut node.content else {
        unreachable!()
    };
    children.push(
        BinaryNode::new("enc")
            .attr("type", "pkmsg")
            .with_content(NodeContent::Bytes(bad.ciphertext)),
    );
    let bob = SignalDecryptor::new(b.clone());
    let result = messages::decrypt_node(&node, "200@s.whatsapp.net", "800@lid", &bob).unwrap();
    assert_eq!(result.envelope.message.message, Some(message));
    assert_eq!(
        result.envelope.message.message_stub_type,
        Some(proto::web_message_info::StubType::Ciphertext as i32)
    );
    // The first part used pre-key 7.
    assert!(
        b.get(KeyCategory::PreKey, &["7".into()])
            .unwrap()
            .is_empty()
    );
    // The identity is still alice's.
    let identity = b
        .get(KeyCategory::IdentityKey, &["100.1".into()])
        .unwrap()
        .remove("100.1");
    let Some(KeyValue::IdentityKey(identity)) = identity else {
        panic!("no identity stored: {identity:?}")
    };
    assert_eq!(
        identity,
        crypto::signal_public_key(&ac.signed_identity_key.public)
            .unwrap()
            .to_vec()
    );
    // And alice's session goes on.
    let next = proto::Message {
        conversation: Some("next".into()),
        ..Default::default()
    };
    let enc = alice
        .encrypt("200:1@s.whatsapp.net", &messages::encode(&next).unwrap())
        .unwrap();
    let kind = if enc.kind == direct::MessageType::PreKey {
        "pkmsg"
    } else {
        "msg"
    };
    let node = message_node("100:1@s.whatsapp.net", None, kind, enc.ciphertext);
    let result = messages::decrypt_node(&node, "200@s.whatsapp.net", "800@lid", &bob).unwrap();
    assert_eq!(result.envelope.message.message, Some(next));
}

/// A handshake whose one-time pre-key is gone, against 7.3.1's
/// decryptMessageNode with its own repository as the receiver
/// (`scripts/generate-small-batch-fixtures.mjs`): a CIPHERTEXT stub, no
/// retry reason, and the pre-key stays gone; with the pre-key there the
/// same handshake decrypts. The stub carries upstream's own text
/// (`MISSING_PRE_KEY`).
#[test]
fn missing_one_time_pre_key_matches_upstream_7_3_1() {
    use baileys_rs::crypto::{KeyPair, SignedKeyPair};
    let unhex = |s: &str| -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    };
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/small_batch.json")).unwrap();
    let cases = fixture["prekey"].as_array().unwrap();
    assert_eq!(cases.len(), 3);
    for case in cases {
        let keys = &case["receiver"];
        let pair = |v: &serde_json::Value| {
            KeyPair::from_private(unhex(v.as_str().unwrap()).try_into().unwrap())
        };
        let store = SqliteAuthStore::in_memory().unwrap();
        let mut creds = store.load_credentials().unwrap();
        creds.signed_identity_key = pair(&keys["identity"]);
        creds.signed_pre_key = SignedKeyPair {
            key_pair: pair(&keys["signed"]),
            signature: unhex(keys["signature"].as_str().unwrap()),
            key_id: keys["signedId"].as_u64().unwrap() as u32,
            timestamp_s: None,
        };
        creds.registration_id = keys["registration"].as_u64().unwrap() as u16;
        store.save_credentials(&creds).unwrap();
        if let Some(private) = case["prekeyPrivate"].as_str() {
            store
                .set(&[KeyMutation::put(
                    "1",
                    KeyValue::PreKey(KeyPair::from_private(unhex(private).try_into().unwrap())),
                )])
                .unwrap();
        }
        let stanza = &case["stanza"];
        let mut node = BinaryNode::new("message");
        for (name, value) in stanza["attrs"].as_object().unwrap() {
            node.attrs
                .insert(name.clone(), value.as_str().unwrap().to_owned());
        }
        let mut children = vec![
            BinaryNode::new("enc")
                .attr("type", stanza["type"].as_str().unwrap())
                .attr("v", "2")
                .with_content(NodeContent::Bytes(unhex(
                    stanza["ciphertext"].as_str().unwrap(),
                ))),
        ];
        if let Some(scope) = stanza["scope"].as_str() {
            children.push(BinaryNode::new("meta").attr("session_scope", scope));
        }
        node.content = Some(NodeContent::Children(children));
        let decryptor = SignalDecryptor::new(store.clone());
        let result = messages::decrypt_node(
            &node,
            fixture["me"].as_str().unwrap(),
            fixture["meLid"].as_str().unwrap(),
            &decryptor,
        )
        .unwrap();
        let message = &result.envelope.message;
        let name = case["name"].as_str().unwrap();
        assert_eq!(
            serde_json::json!(message.message_stub_type),
            case["stubType"],
            "{name}"
        );
        if let Some(parameters) = case["stubParameters"].as_array() {
            assert_eq!(parameters, &[messages::incoming::MISSING_PRE_KEY]);
        }
        assert_eq!(
            serde_json::json!(
                (!message.message_stub_parameters.is_empty())
                    .then_some(&message.message_stub_parameters)
            ),
            case["stubParameters"],
            "{name}"
        );
        assert_eq!(
            serde_json::json!(result.retry_reason.map(|r| r as i32)),
            case["retryReason"],
            "{name}"
        );
        let decoded = message.message.as_ref().map(|m| {
            m.encode_to_vec()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        });
        assert_eq!(serde_json::json!(decoded), case["message"], "{name}");
        assert_eq!(
            store
                .get(KeyCategory::PreKey, &["1".into()])
                .unwrap()
                .is_empty(),
            !case["prekeyLeft"].as_bool().unwrap(),
            "{name}"
        );
        if case["stubParameters"].is_array() {
            assert_eq!(
                messages::incoming::plan(&result.envelope, &node, true, 1_700_000_000),
                messages::incoming::Plan::Retry
            );
        }
    }
}

/// Upstream master #3563: a group stanza whose group part decrypts to real
/// content is delivered when every failed part was only an already used
/// pairwise key (a redelivery after the handshake was read); any other
/// failure, or a group part without content, keeps the stub.
#[test]
fn a_group_message_whose_group_part_was_read_is_delivered() {
    use baileys_rs::signal::Error as Signal;
    struct Parts(fn() -> Signal, proto::Message);
    impl Decryptor for Parts {
        fn decrypt_direct(
            &self,
            _: &str,
            _: direct::MessageType,
            _: &[u8],
        ) -> Result<Vec<u8>, Error> {
            Err((self.0)().into())
        }
        fn decrypt_group(&self, _: &str, _: &str, _: &[u8]) -> Result<Vec<u8>, Error> {
            Ok(messages::encode(&self.1).unwrap())
        }
        fn process_distribution(
            &self,
            _: &str,
            _: &proto::message::SenderKeyDistributionMessage,
        ) -> Result<(), Error> {
            Ok(())
        }
    }
    let node = BinaryNode::new("message")
        .attr("id", "READ")
        .attr("from", "120363000000000001@g.us")
        .attr("participant", "222:5@lid")
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(
            ["pkmsg", "skmsg"]
                .iter()
                .map(|kind| {
                    BinaryNode::new("enc")
                        .attr("type", *kind)
                        .with_content(NodeContent::Bytes(b"ct".to_vec()))
                })
                .collect(),
        ));
    let text = proto::Message {
        conversation: Some("read once".into()),
        ..Default::default()
    };
    let keys_only = proto::Message {
        sender_key_distribution_message: Some(proto::message::SenderKeyDistributionMessage {
            group_id: Some("120363000000000001@g.us".into()),
            axolotl_sender_key_distribution_message: Some(vec![1]),
        }),
        message_context_info: Some(Default::default()),
        ..Default::default()
    };
    let decrypt = |pairwise: fn() -> Signal, group: &proto::Message| {
        messages::decrypt_node(
            &node,
            "200@s.whatsapp.net",
            "800@lid",
            &Parts(pairwise, group.clone()),
        )
        .unwrap()
    };
    let read = decrypt(|| Signal::Replay, &text);
    assert_eq!(read.envelope.message.message_stub_type, None);
    assert!(read.envelope.message.message_stub_parameters.is_empty());
    assert_eq!(
        read.envelope
            .message
            .message
            .as_ref()
            .and_then(|m| m.conversation.as_deref()),
        Some("read once")
    );
    assert!(!matches!(
        messages::incoming::plan(&read.envelope, &node, true, 0),
        messages::incoming::Plan::Drop { .. }
    ));
    for (pairwise, group) in [
        ((|| Signal::Replay) as fn() -> Signal, &keys_only),
        (|| Signal::Mac, &text),
        (|| Signal::NoSession, &text),
    ] {
        let failed = decrypt(pairwise, group);
        assert!(
            failed.envelope.message.message_stub_type.is_some(),
            "{:?}",
            pairwise()
        );
    }
}

/// Upstream #3267: in our own phone-sent message the alternate of the chat
/// is the recipient's, never our own number from `sender_pn`.
#[test]
fn our_own_message_takes_the_recipients_alternate() {
    let me = "100@s.whatsapp.net";
    let me_lid = "900@lid";
    let own = |attrs: &[(&str, &str)]| {
        let mut node = BinaryNode::new("message")
            .attr("id", "A")
            .attr("t", "1")
            .attr("from", "900:2@lid")
            .attr("recipient", "300@lid");
        for (name, value) in attrs {
            node = node.attr(*name, *value);
        }
        messages::decode_node(&node, me, me_lid).unwrap()
    };
    let both = own(&[
        ("sender_pn", "100@s.whatsapp.net"),
        ("peer_recipient_pn", "300@s.whatsapp.net"),
    ]);
    assert_eq!(both.message.key.as_ref().unwrap().from_me, Some(true));
    assert_eq!(
        both.key_metadata.remote_jid_alt.as_deref(),
        Some("300@s.whatsapp.net")
    );
    let recipient_pn = own(&[
        ("sender_pn", "100@s.whatsapp.net"),
        ("recipient_pn", "300@s.whatsapp.net"),
    ]);
    assert_eq!(
        recipient_pn.key_metadata.remote_jid_alt.as_deref(),
        Some("300@s.whatsapp.net")
    );
    // An empty attribute is no alternate.
    let empty = own(&[
        ("peer_recipient_pn", ""),
        ("recipient_pn", "300@s.whatsapp.net"),
    ]);
    assert_eq!(
        empty.key_metadata.remote_jid_alt.as_deref(),
        Some("300@s.whatsapp.net")
    );
    let none = own(&[("sender_pn", "100@s.whatsapp.net")]);
    assert_eq!(none.key_metadata.remote_jid_alt, None);
    // A message someone sent us still names its sender's alternate.
    let incoming = messages::decode_node(
        &BinaryNode::new("message")
            .attr("id", "B")
            .attr("t", "1")
            .attr("from", "300@lid")
            .attr("sender_pn", "300@s.whatsapp.net"),
        me,
        me_lid,
    )
    .unwrap();
    assert_eq!(
        incoming.key_metadata.remote_jid_alt.as_deref(),
        Some("300@s.whatsapp.net")
    );
    let context = messages::addressing_context(
        &BinaryNode::new("message")
            .attr("from", "900@lid")
            .attr("recipient", "300@s.whatsapp.net")
            .attr("peer_recipient_lid", "300@lid")
            .attr("peer_recipient_pn", "1@s.whatsapp.net"),
    );
    assert_eq!(context.sender_alt, None);
    assert_eq!(context.recipient_alt.as_deref(), Some("300@lid"));
}

/// Upstream #3421: a number and a LID with the same digits are different
/// accounts, so neither makes the other's message ours.
#[test]
fn a_number_sharing_our_lids_digits_is_not_us() {
    let me = "100@s.whatsapp.net";
    let me_lid = "900@lid";
    let decode = |from: &str, participant: Option<&str>| {
        let mut node = BinaryNode::new("message")
            .attr("id", "A")
            .attr("t", "1")
            .attr("from", from);
        if let Some(participant) = participant {
            node = node.attr("participant", participant);
        }
        let envelope = messages::decode_node(&node, me, me_lid).unwrap();
        envelope.message.key.unwrap().from_me.unwrap_or(false)
    };
    assert!(!decode("900@s.whatsapp.net", None));
    assert!(!decode("100@lid", None));
    assert!(!decode("1@g.us", Some("100@lid")));
    assert!(!decode("1@g.us", Some("900@s.whatsapp.net")));
    assert!(!decode("status@broadcast", Some("900@s.whatsapp.net")));
    assert!(!decode("1@broadcast", Some("100@lid")));
    assert!(decode("100:3@s.whatsapp.net", None));
    assert!(decode("900:3@lid", None));
    assert!(decode("1@g.us", Some("900@lid")));
    assert!(decode("1@g.us", Some("100@s.whatsapp.net")));
    assert!(
        !messages::decode_node(
            &BinaryNode::new("message")
                .attr("id", "A")
                .attr("t", "1")
                .attr("from", "900@lid"),
            me,
            ""
        )
        .unwrap()
        .message
        .key
        .unwrap()
        .from_me
        .unwrap_or(false)
    );
}
