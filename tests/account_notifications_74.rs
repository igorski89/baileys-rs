//! Upstream v7.4.0's contacts, account_sync and LID change handlers
//! (#3397), from `scripts/generate-account-notification-fixtures-74.mjs`.
#[path = "support/json_numbers.rs"]
mod json_numbers;
use baileys_rs::{
    account_notifications::{self as account, AddressChangeFilter, ContactsNotification},
    auth::{Contact, DisappearingMode},
    binary::{BinaryNode, NodeContent},
    newsletters,
    notifications::{self, Effect},
    socket::Event,
};
use json_numbers::canonical;
use serde_json::{Value, json};
use std::{cell::RefCell, sync::Mutex};

fn node(v: &Value) -> BinaryNode {
    let mut n = BinaryNode::new(v["tag"].as_str().unwrap());
    n.attrs = serde_json::from_value(v["attrs"].clone()).unwrap();
    n.content = match &v["content"] {
        Value::Array(children) => Some(NodeContent::Children(children.iter().map(node).collect())),
        Value::String(text) => Some(NodeContent::Text(text.clone())),
        _ => None,
    };
    n
}
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/account_notifications_74.json")).unwrap()
}
fn stored(settings: &Value) -> Option<DisappearingMode> {
    let mode = settings.get("defaultDisappearingMode")?;
    Some(DisappearingMode {
        ephemeral_expiration: mode["ephemeralExpiration"].as_u64().map(|v| v as u32),
        ephemeral_setting_timestamp: mode["ephemeralSettingTimestamp"].as_i64(),
    })
}
fn mode_json(mode: &DisappearingMode) -> Value {
    let mut value = json!({});
    if let Some(e) = mode.ephemeral_expiration {
        value["ephemeralExpiration"] = json!(e);
    }
    if let Some(t) = mode.ephemeral_setting_timestamp {
        value["ephemeralSettingTimestamp"] = json!(t);
    }
    value
}
fn events(event: Event) -> Vec<Value> {
    event
        .upstream()
        .unwrap()
        .into_iter()
        .map(|(name, data)| json!({"event": name, "data": data}))
        .collect()
}

#[tokio::test]
async fn account_sync_contacts_and_lid_changes_match_upstream_v740() {
    let fixture = fixture();
    let scenarios = fixture["scenarios"].as_array().unwrap();
    assert_eq!(scenarios.len(), 327);
    let mut emitted = 0;
    for scenario in scenarios {
        let ignored: Vec<String> = serde_json::from_value(scenario["ignored"].clone()).unwrap();
        let is_ignored = |jid: &str| ignored.iter().any(|i| i == jid);
        let mut current = stored(&scenario["settings"]);
        let numbers = Mutex::new(AddressChangeFilter::default());
        let mut lids = AddressChangeFilter::default();
        let failures = RefCell::new(0);
        for (step, expected) in scenario["steps"]
            .as_array()
            .unwrap()
            .iter()
            .zip(scenario["results"].as_array().unwrap())
        {
            let record = RefCell::new(vec![]);
            if let Some(n) = step.get("fail") {
                *failures.borrow_mut() = n.as_u64().unwrap();
            } else if let Some(input) = step.get("node") {
                let result =
                    notifications::process(&node(input), "100@s.whatsapp.net", None).unwrap();
                for effect in result.effects {
                    match effect {
                        Effect::DisappearingMode { mode, refetch } => {
                            if let Some(mode) = mode
                                && let Some(update) =
                                    account::with_disappearing_mode(current.as_ref(), mode)
                            {
                                record.borrow_mut().push(json!({"event": "creds.update",
                                    "data": {"accountSettings": {"defaultDisappearingMode": mode_json(&update)}}}));
                                current = Some(update);
                            }
                            if refetch {
                                record
                                    .borrow_mut()
                                    .push(json!({"fetch": "disappearing_mode"}));
                            }
                        }
                        Effect::Notices(notices) => record
                            .borrow_mut()
                            .extend(events(Event::AccountNotices(notices))),
                        Effect::Blocklist { jid, add } => {
                            record.borrow_mut().extend(events(Event::BlocklistUpdated {
                                blocklist: vec![jid],
                                add,
                            }))
                        }
                        Effect::Contacts(ContactsNotification::NumberChange(Some(change))) => {
                            let change =
                                account::number_change(&numbers, change, is_ignored, |pairs| {
                                    record.borrow_mut().push(json!({"learn": pairs
                                    .iter()
                                    .map(|p| json!({"lid": p.lid, "pn": p.pn}))
                                    .collect::<Vec<_>>()}));
                                    let mut left = failures.borrow_mut();
                                    let fail = *left > 0;
                                    if fail {
                                        *left -= 1;
                                    }
                                    async move { if fail { Err("store down") } else { Ok(()) } }
                                })
                                .await;
                            if let Some(change) = change {
                                record
                                    .borrow_mut()
                                    .extend(events(Event::ContactsNumberChanged(change)));
                            }
                        }
                        Effect::Contacts(ContactsNotification::NumberChange(None))
                        | Effect::Contacts(ContactsNotification::None) => {}
                        Effect::Contacts(ContactsNotification::Updated(id)) => {
                            if !is_ignored(&id) {
                                record
                                    .borrow_mut()
                                    .extend(events(Event::ContactsUpdated(vec![Contact {
                                        id,
                                        img_url: Some(Some("changed".into())),
                                        ..Default::default()
                                    }])));
                            }
                        }
                        Effect::Contacts(ContactsNotification::SyncRequest { after }) => record
                            .borrow_mut()
                            .extend(events(Event::ContactsSyncRequested { after })),
                        other => panic!("unexpected {other:?}"),
                    }
                }
            } else {
                let mut mex = BinaryNode::new("notification")
                    .attr("type", "mex")
                    .attr("from", "s.whatsapp.net")
                    .attr("id", "N");
                if let Some(t) = step["t"].as_str() {
                    mex = mex.attr("t", t);
                }
                let update = BinaryNode::new("update")
                    .attr("op_name", "LidChangeNotification")
                    .with_content(NodeContent::Text(json!({"data": step["mex"]}).to_string()));
                let mex = mex.with_content(NodeContent::Children(vec![update]));
                for effect in newsletters::mex_notification(&mex, 0.0).unwrap() {
                    let newsletters::Effect::LidChange { change, timestamp } = effect else {
                        panic!("unexpected {effect:?}");
                    };
                    if let Some(change) =
                        account::lid_change(&mut lids, change, timestamp.as_deref(), is_ignored)
                    {
                        record
                            .borrow_mut()
                            .extend(events(Event::ContactsLidChanged(change)));
                    }
                }
            }
            let record = record.into_inner();
            emitted += record.len();
            // Our `creds.update` carries no payload: only the stored timer
            // of upstream's is compared.
            let expected: Vec<Value> = expected
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| match entry["event"].as_str() {
                    Some("creds.update") => json!({"event": "creds.update", "data": {"accountSettings": {
                        "defaultDisappearingMode": entry["data"]["accountSettings"]["defaultDisappearingMode"]}}}),
                    _ => entry.clone(),
                })
                .collect();
            assert_eq!(
                canonical(&json!(record)),
                canonical(&json!(expected)),
                "{} step {step}",
                scenario["name"]
            );
        }
        let final_mode = scenario["final"].get("defaultDisappearingMode");
        assert_eq!(
            current.as_ref().map(mode_json).map(|v| canonical(&v)),
            final_mode.map(canonical),
            "{}",
            scenario["name"]
        );
    }
    assert_eq!(emitted, 191);
}

#[test]
fn login_failures_match_upstream_v740() {
    let fixture = fixture();
    let now = fixture["now"].as_f64().unwrap();
    let cases = fixture["failures"].as_array().unwrap();
    assert_eq!(cases.len(), 155);
    for case in cases {
        let mut failure = BinaryNode::new("failure");
        failure.attrs = serde_json::from_value(case["attrs"].clone()).unwrap();
        let entries = Event::LoginFailed(account::parse_login_failure(&failure, now))
            .upstream()
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0, "connection.update");
        assert_eq!(
            canonical(&entries[0].1),
            canonical(&json!({"loginFailure": case["result"]})),
            "{case}"
        );
    }
}

#[test]
fn disclosures_and_the_timer_reply_match_upstream_v740() {
    let fixture = fixture();
    for case in fixture["disclosures"].as_array().unwrap() {
        let result = account::parse_account_disclosures(&node(&case["reply"]));
        assert_eq!(
            canonical(&serde_json::to_value(result).unwrap()),
            canonical(&case["result"]),
            "{case}"
        );
    }
    let fetches = fixture["fetches"].as_array().unwrap();
    assert_eq!(fetches.len(), 79);
    for case in fetches {
        let reply = node(&case["reply"]);
        let mode = account::parse_disappearing_mode(reply.child("disappearing_mode"));
        assert_eq!(
            mode.map(|m| json!({"duration": m.duration, "timestamp": m.timestamp}))
                .unwrap_or(Value::Null),
            case["mode"],
            "{case}"
        );
        let update = mode.and_then(|mode| {
            account::with_disappearing_mode(stored(&case["settings"]).as_ref(), mode)
        });
        assert_eq!(
            update.as_ref().map(mode_json).map(|v| canonical(&v)),
            case["update"].get("defaultDisappearingMode").map(canonical),
            "{case}"
        );
    }
}

#[test]
fn an_address_change_filter_forgets_the_oldest_addresses() {
    let mut filter = AddressChangeFilter::default();
    let first = filter.accept("a", "b", Some(10.0), &[]).unwrap();
    filter.mark_handled(first);
    assert!(filter.accept("a", "b", Some(10.0), &[]).is_none());
    assert!(filter.accept("b", "c", Some(9.0), &[]).is_none());
    // 8192 other addresses push "a" and "b" out; "handled" keeps the change.
    for n in 0..4096 {
        filter.accept(&format!("x{n}"), &format!("y{n}"), Some(1.0), &[]);
    }
    assert!(filter.accept("a", "b", Some(10.0), &[]).is_none());
    assert!(filter.accept("b", "c", Some(9.0), &[]).is_some());
}
