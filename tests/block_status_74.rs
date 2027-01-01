//! Upstream v7.4.0's `updateBlockStatus` (#3397), from
//! `scripts/generate-block-status-fixtures-74.mjs`.
use baileys_rs::{
    binary::{BinaryNode, NodeContent},
    chats::{self, BlockLookup},
};
use serde_json::Value;

fn node(v: &Value) -> BinaryNode {
    let mut n = BinaryNode::new(v["tag"].as_str().unwrap());
    n.attrs = serde_json::from_value(v["attrs"].clone()).unwrap();
    n.content = match &v["content"] {
        Value::Array(children) => Some(NodeContent::Children(children.iter().map(node).collect())),
        _ => None,
    };
    n
}

#[test]
fn block_stanzas_match_upstream_v740() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/block_status_74.json")).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 28);
    for case in cases {
        let jid = case["jid"].as_str().unwrap();
        let block = case["action"] == "block";
        let built = chats::block_lookup(jid).and_then(|lookup| {
            // The phone number is only looked up when blocking, the username
            // only when there is none.
            let mapped = match &lookup {
                BlockLookup::PnForLid(lid) => block.then(|| fixture["pns"][lid].as_str()).flatten(),
                BlockLookup::LidForPn(pn) => fixture["lids"][pn].as_str(),
            };
            let username = match &lookup {
                BlockLookup::PnForLid(lid) if block && mapped.is_none() => {
                    fixture["usernames"][lid].as_str()
                }
                _ => None,
            };
            chats::block_status_query(jid, block, &lookup, mapped, username)
        });
        match (&case["error"], built) {
            (Value::Null, Ok(query)) => {
                assert_eq!(
                    vec![query],
                    case["sent"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(node)
                        .collect::<Vec<_>>(),
                    "{case}"
                )
            }
            (error, Err(built)) if !error.is_null() => {
                assert_eq!(error["message"], built.to_string(), "{case}");
                assert_eq!(error["statusCode"], built.status_code(), "{case}");
                assert!(case["sent"].as_array().unwrap().is_empty());
            }
            (_, built) => panic!("{case}: {built:?}"),
        }
    }
}

/// The cases of upstream v7.4.0's `newsletter-admin-capabilities.test.ts`
/// and `fetchNewChatThreadCap`'s null handling (#3397); a copy of that test
/// file is in the lab dir's `oracle/r35/`.
#[test]
fn admin_capabilities_and_the_thread_cap_read_as_upstream_v740() {
    use baileys_rs::newsletters;
    use serde_json::json;
    let channels = json!([
        {"id": "120363000000000001@newsletter", "capabilities": ["SEND_POLLS", "SOMETHING_NEW"]},
        {"id": "120363000000000002@newsletter", "capabilities": []},
        {"id": "120363000000000003@newsletter", "capabilities": null},
        null
    ]);
    assert_eq!(
        json!(newsletters::admin_capabilities(&channels)),
        json!({
            "120363000000000001@newsletter": ["SEND_POLLS", "SOMETHING_NEW"],
            "120363000000000002@newsletter": [],
            "120363000000000003@newsletter": []
        })
    );
    assert_eq!(
        json!(newsletters::admin_capabilities(&Value::Null)),
        json!({})
    );
    let query = newsletters::query(
        &json!({}),
        newsletters::query_id::NEWSLETTERS_ADMIN_CAPABILITIES,
    );
    assert_eq!(query.attrs["xmlns"], "w:mex");
    assert_eq!(
        query.all_children()[0].attrs["query_id"],
        "29854140540934001"
    );
    assert_eq!(newsletters::thread_cap(&Value::Null), None);
    assert_eq!(
        newsletters::thread_cap(
            &json!({"total_quota": 10, "used_quota": null, "subscription_status": null})
        ),
        Some(json!({"total_quota": 10}))
    );
}
