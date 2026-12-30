use baileys_rs::receipts;
// Shared parsing helpers also contain receipt-only fixtures.
#[allow(dead_code)]
#[path = "support/receipt_helpers.rs"]
mod support;
#[test]
fn incoming_receipt_events_match_original_handler() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/incoming_receipts.json")).unwrap();
    // Off (the default), the 7.3.1 fixture as it is; on, with master's changes.
    for (by_status, case) in [false, true].into_iter().flat_map(|on| {
        fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .map(move |c| (on, c))
    }) {
        let incoming = receipts::incoming_with(
            &support::node(&case["node"]),
            fixture["me"].as_str().unwrap(),
            fixture["lid"].as_str(),
            by_status,
        )
        .unwrap();
        let events = case["events"].as_array().unwrap();
        let messages = events
            .iter()
            .find(|e| e["name"] == "messages.update")
            .map(|e| e["data"].as_array().unwrap().clone())
            .unwrap_or_default();
        let mut users = events
            .iter()
            .find(|e| e["name"] == "message-receipt.update")
            .map(|e| e["data"].as_array().unwrap().clone())
            .unwrap_or_default();
        // With `receipt_fields_by_status`, upstream master ad4b9dd9's group
        // and status receipts: a sender receipt has no receipt update, a
        // played one is `playedTimestamp` (7.3.1 said `readTimestamp`), and
        // one without a whole positive time has none.
        let attrs = &case["node"]["attrs"];
        let from = attrs["from"].as_str().unwrap_or("");
        if by_status && (from.ends_with("@g.us") || from == "status@broadcast") {
            let kind = attrs["type"].as_str();
            users.retain(|u| {
                kind != Some("sender")
                    && u["receipt"].as_object().unwrap().iter().any(|(k, v)| {
                        k != "userJid" && v.as_f64().is_some_and(|t| t > 0.0 && t.fract() == 0.0)
                    })
            });
            if kind == Some("played") {
                for u in &mut users {
                    let time = u["receipt"]
                        .as_object_mut()
                        .unwrap()
                        .remove("readTimestamp")
                        .unwrap();
                    u["receipt"]["playedTimestamp"] = time;
                }
            }
        }
        assert_eq!(incoming.messages.len(), messages.len(), "{case}");
        assert_eq!(incoming.users.len(), users.len(), "{case}");
        for (actual, expected) in incoming.messages.iter().zip(messages) {
            check_key(&actual.key, &expected["key"]);
            assert_eq!(
                actual.status as i64,
                expected["update"]["status"].as_i64().unwrap()
            );
            // Since 7.2.0 the receipt's time is in the receipt update only.
            assert!(expected["update"].get("messageTimestamp").is_none());
        }
        for (actual, expected) in incoming.users.iter().zip(users) {
            check_key(&actual.key, &expected["key"]);
            assert_eq!(
                actual.user_jid,
                expected["receipt"]["userJid"].as_str().unwrap()
            );
            for (field, time) in [
                ("receiptTimestamp", actual.receipt_timestamp),
                ("readTimestamp", actual.read_timestamp),
                ("playedTimestamp", actual.played_timestamp),
            ] {
                if let Some(time) = time {
                    if expected["receipt"][field].is_null() {
                        assert!(!time.is_finite());
                    } else {
                        assert_eq!(time, expected["receipt"][field].as_f64().unwrap());
                    }
                } else {
                    assert!(expected["receipt"].get(field).is_none());
                }
            }
        }
    }
}
fn check_key(key: &baileys_rs::proto::MessageKey, expected: &serde_json::Value) {
    assert_eq!(key.remote_jid.as_deref(), expected["remoteJid"].as_str());
    assert_eq!(key.participant.as_deref(), expected["participant"].as_str());
    assert_eq!(key.id.as_deref(), expected["id"].as_str());
    assert_eq!(key.from_me, expected["fromMe"].as_bool());
}

/// Upstream master ad4b9dd9: the extra ids come only from `<list>`; an
/// aggregated group or status receipt reports each `<user>` of its
/// `<participants>` for the message it names, with the user's own type when
/// the receipt is per message; `delivery` and `played-self` are statuses.
#[test]
fn aggregated_and_listed_receipts_apply_to_the_original_message() {
    use baileys_rs::binary::{BinaryNode, NodeContent};
    let me = "1@s.whatsapp.net";
    type Row = (String, String, Option<f64>, Option<f64>, Option<f64>);
    let users = |incoming: &receipts::Incoming| -> Vec<Row> {
        incoming
            .users
            .iter()
            .map(|u| {
                (
                    u.key.id.clone().unwrap(),
                    u.user_jid.clone(),
                    u.receipt_timestamp,
                    u.read_timestamp,
                    u.played_timestamp,
                )
            })
            .collect()
    };
    // Items outside `<list>` are not ids.
    let node = BinaryNode::new("receipt")
        .attr("id", "A")
        .attr("from", "200@s.whatsapp.net")
        .attr("t", "1700000000")
        .attr("type", "read")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("other").with_content(NodeContent::Children(vec![
                BinaryNode::new("item").attr("id", "X"),
            ])),
            BinaryNode::new("list").with_content(NodeContent::Children(vec![
                BinaryNode::new("item").attr("id", "B"),
            ])),
        ]));
    let incoming = receipts::incoming(&node, me, None).unwrap();
    assert_eq!(incoming.ids, [Some("A".into()), Some("B".into())]);
    // Aggregated, per message: each user's own type.
    let node = BinaryNode::new("receipt")
        .attr("id", "BATCH")
        .attr("from", "300@g.us")
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("participants")
                .attr("message_id", "M")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("user")
                        .attr("jid", "400:2@lid")
                        .attr("t", "1700000001")
                        .attr("type", "delivery")
                        .attr("participant_username", "dora"),
                    BinaryNode::new("user")
                        .attr("jid", "401@s.whatsapp.net")
                        .attr("t", "1700000002")
                        .attr("type", "played-self"),
                    // skipped: no whole time, unknown type, not a user JID
                    BinaryNode::new("user")
                        .attr("jid", "402@lid")
                        .attr("t", "x")
                        .attr("type", "read"),
                    BinaryNode::new("user")
                        .attr("jid", "403@lid")
                        .attr("t", "5")
                        .attr("type", "inactive"),
                    BinaryNode::new("user")
                        .attr("jid", "404@g.us")
                        .attr("t", "5")
                        .attr("type", "read"),
                ])),
        ]));
    let incoming = receipts::incoming(&node, me, None).unwrap();
    assert!(incoming.messages.is_empty());
    assert_eq!(
        users(&incoming),
        [
            ("M".into(), "400@lid".into(), Some(1700000001.0), None, None),
            (
                "M".into(),
                "401@s.whatsapp.net".into(),
                None,
                None,
                Some(1700000002.0)
            ),
        ]
    );
    assert!(
        incoming
            .users
            .iter()
            .all(|u| u.key.from_me == Some(true) && u.key.participant.is_none())
    );
    assert_eq!(incoming.usernames.len(), 1);
    // By key: the receipt's own type for every user.
    let node = BinaryNode::new("receipt")
        .attr("id", "BATCH")
        .attr("from", "status@broadcast")
        .attr("t", "1700000000")
        .attr("type", "read")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("participants")
                .attr("key", "S")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("user")
                        .attr("jid", "405@lid")
                        .attr("t", "7")
                        .attr("type", "played"),
                ])),
        ]));
    let incoming = receipts::incoming(&node, me, None).unwrap();
    assert_eq!(
        users(&incoming),
        [("S".into(), "405@lid".into(), None, Some(7.0), None)]
    );
    // Not a group: nothing.
    let node = BinaryNode::new("receipt")
        .attr("id", "BATCH")
        .attr("from", "200@s.whatsapp.net")
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("participants")
                .attr("key", "S")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("user")
                        .attr("jid", "405@lid")
                        .attr("t", "7"),
                ])),
        ]));
    let incoming = receipts::incoming(&node, me, None).unwrap();
    assert!(incoming.users.is_empty() && incoming.messages.is_empty());
}

/// `receipt_fields_by_status` off keeps 7.3.1's group fields: a played receipt
/// is `readTimestamp`, a sender one still reports, a missing time is NaN. On,
/// master's: `playedTimestamp`, and none for the others.
#[test]
fn group_receipt_fields_follow_the_switch() {
    use baileys_rs::binary::BinaryNode;
    let me = "1@s.whatsapp.net";
    let receipt = |kind: &str, t: Option<&str>| {
        let mut node = BinaryNode::new("receipt")
            .attr("id", "M")
            .attr("from", "300@g.us")
            .attr("participant", "400@lid")
            .attr("type", kind);
        if let Some(t) = t {
            node.attrs.insert("t".into(), t.into());
        }
        node
    };
    let fields = |node: &BinaryNode, on: bool| {
        receipts::incoming_with(node, me, None, on)
            .unwrap()
            .users
            .iter()
            .map(|u| (u.receipt_timestamp, u.read_timestamp, u.played_timestamp))
            .collect::<Vec<_>>()
    };
    let played = receipt("played", Some("7"));
    assert_eq!(fields(&played, false), [(None, Some(7.0), None)]);
    assert_eq!(fields(&played, true), [(None, None, Some(7.0))]);
    let sender = receipt("sender", Some("7"));
    assert_eq!(fields(&sender, false), [(None, Some(7.0), None)]);
    assert!(fields(&sender, true).is_empty());
    let untimed = receipt("read", None);
    let off = fields(&untimed, false);
    assert!(
        off.len() == 1 && off[0].1.is_some_and(f64::is_nan),
        "{off:?}"
    );
    assert!(fields(&untimed, true).is_empty());
    let delivered = receipt("delivery", Some("7"));
    assert_eq!(fields(&delivered, false), [(Some(7.0), None, None)]);
    assert_eq!(fields(&delivered, true), [(Some(7.0), None, None)]);
    // the default `incoming` is the switch off
    assert_eq!(
        receipts::incoming(&played, me, None).unwrap().users[0].read_timestamp,
        Some(7.0)
    );
}
