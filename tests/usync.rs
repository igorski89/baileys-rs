use baileys_rs::{
    binary::{self, BinaryNode, NodeContent},
    signal::{direct::Bundle, wire},
    usync::{self, Protocol, Query, User},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/usync.json")).unwrap()
}
fn hex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .chunks(2)
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn node(f: &Value, key: &str) -> BinaryNode {
    binary::decode(&hex(f[key].as_str().unwrap())).unwrap()
}
#[test]
fn query_bytes_and_all_protocol_results_match_upstream() {
    let f = fixture();
    let response = node(&f, "response");
    for case in f["queries"].as_array().unwrap() {
        let query: Query = serde_json::from_value(case["config"].clone()).unwrap();
        assert_eq!(
            binary::encode(&query.stanza("sid").unwrap()).unwrap(),
            hex(case["wire"].as_str().unwrap())
        );
        let parsed = query.parse(&response).unwrap().unwrap();
        assert_eq!(serde_json::to_value(&parsed).unwrap(), case["parsed"]);
        let reloaded: usync::ResultList =
            serde_json::from_value(serde_json::to_value(parsed).unwrap()).unwrap();
        assert_eq!(serde_json::to_value(reloaded).unwrap(), case["parsed"]);
    }
    let bot = node(&f, "bot");
    let parsed = Protocol::Bot.parse(&bot).unwrap().unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), f["botParsed"]);
    // A bot without a public profile.
    assert_eq!(f["emptyBotParsed"], serde_json::Value::Null);
    assert!(
        Protocol::Bot
            .parse(&BinaryNode::new("bot"))
            .unwrap()
            .is_none()
    );
}
#[test]
fn device_selection_scopes_the_hosted_domain_per_device_and_filters_own_device() {
    let f = fixture();
    let query = Query::default().with_protocol(Protocol::Devices);
    let parsed = query.parse(&node(&f, "response")).unwrap().unwrap();
    for case in f["devices"].as_array().unwrap() {
        let selected = usync::extract_device_jids(
            &parsed.list,
            "100:7@s.whatsapp.net",
            "900",
            case["exclude"].as_bool().unwrap(),
        )
        .unwrap();
        let result:Vec<_>=selected.into_iter().map(|j|json!({"user":j.user,"server":j.server,"device":j.device,"domainType":j.domain_type})).collect();
        assert_eq!(json!(result), case["result"]);
    }
}
fn bundle_json(bundle: &Bundle) -> Value {
    let bytes = |b: &[u8]| json!({"type":"Buffer","data":STANDARD.encode(b)});
    let mut result = json!({"registrationId":bundle.registration_id,"identityKey":bytes(&bundle.identity),"signedPreKey":{"keyId":bundle.signed.id,"publicKey":bytes(&bundle.signed.public),"signature":bytes(&bundle.signature)}});
    if let Some(pre) = &bundle.pre_key {
        result["preKey"] = json!({"keyId":pre.id,"publicKey":bytes(&pre.public)});
    }
    result
}
#[test]
fn encrypt_iq_and_retry_bundles_match_upstream() {
    let f = fixture();
    let signal = &f["signal"];
    let (bundles, refused) = wire::parse_session_bundles(&node(signal, "bundles")).unwrap();
    assert!(refused.is_none());
    assert_eq!(bundles.len(), 1);
    assert_eq!(
        json!({"jid":bundles[0].jid,"session":bundle_json(&bundles[0].bundle)}),
        signal["injected"][0]
    );
    let retry = wire::extract_retry_bundle(&node(signal, "receipt")).unwrap();
    assert_eq!(bundle_json(&retry), signal["retry"]);
    let stanza = wire::session_query(&["200:1@s.whatsapp.net".into()]).unwrap();
    assert_eq!(
        stanza.child("key").unwrap().all_children()[0].attrs["jid"],
        "200:1@s.whatsapp.net"
    );
    assert!(wire::extract_retry_bundle(&BinaryNode::new("receipt")).is_none());
}
#[test]
fn rejects_empty_protocols_stanza_errors_and_malformed_keys() {
    assert!(Query::default().stanza("sid").is_err());
    let query = Query::default().with_protocol(Protocol::Contact);
    assert!(
        query
            .parse(&BinaryNode::new("iq").attr("type", "error"))
            .unwrap()
            .is_none()
    );
    let error = BinaryNode::new("contact").with_content(NodeContent::Children(vec![
        BinaryNode::new("error").attr("code", "403"),
    ]));
    assert_eq!(
        Protocol::Contact.parse(&error).unwrap_err().status_code(),
        Some(403)
    );
    let error = BinaryNode::new("iq").with_content(NodeContent::Children(vec![
        BinaryNode::new("list").with_content(NodeContent::Children(vec![
            BinaryNode::new("user").with_content(NodeContent::Children(vec![
                BinaryNode::new("error").attr("code", "404"),
            ])),
        ])),
    ]));
    // A refused user is reported, not fatal (upstream 7.2.1).
    let (bundles, refused) = wire::parse_session_bundles(&error).unwrap();
    assert!(bundles.is_empty());
    assert_eq!(refused.unwrap().status_code(), Some(404));
    let malformed = BinaryNode::new("iq").with_content(NodeContent::Children(vec![
        BinaryNode::new("list").with_content(NodeContent::Children(vec![
            BinaryNode::new("user").attr("jid", "200:1@s.whatsapp.net"),
        ])),
    ]));
    // A bundle that can't be used is reported like a refused user (upstream
    // master #3415), so the others in the answer are still used.
    let (bundles, refused) = wire::parse_session_bundles(&malformed).unwrap();
    assert!(bundles.is_empty());
    assert!(refused.is_some());
    let contact = usync::contact_query(&["900@lid".into(), "+100:7@s.whatsapp.net".into()]);
    assert_eq!(contact.users.len(), 1);
    assert_eq!(contact.users[0].phone.as_deref(), Some("+100"));
    let username = Protocol::Username
        .parse(&BinaryNode::new("username").with_content(NodeContent::Text("sample".into())))
        .unwrap();
    assert!(matches!(username,Some(usync::Value::Text(s)) if s=="sample"));
    assert!(Protocol::Username.user_element(&User::default()).is_none());
}
// A caller-defined protocol, shaped like upstream's USyncQueryProtocol objects.
struct Picture;
impl usync::CustomProtocol for Picture {
    fn name(&self) -> &str {
        "picture"
    }
    fn query_element(&self) -> BinaryNode {
        BinaryNode::new("picture").attr("type", "preview")
    }
    fn user_element(&self, user: &User) -> Option<BinaryNode> {
        user.lid
            .as_ref()
            .map(|lid| BinaryNode::new("picture").attr("for", lid))
    }
    fn parse(&self, node: &BinaryNode) -> Result<Option<Value>, usync::Error> {
        Ok(node.attrs.get("id").map(|id| json!({"id": id})))
    }
}
// Replaces the built-in status parser under the same name.
struct RawStatus;
impl usync::CustomProtocol for RawStatus {
    fn name(&self) -> &str {
        "status"
    }
    fn query_element(&self) -> BinaryNode {
        BinaryNode::new("status").attr("raw", "true")
    }
    fn user_element(&self, _: &User) -> Option<BinaryNode> {
        None
    }
    fn parse(&self, node: &BinaryNode) -> Result<Option<Value>, usync::Error> {
        Ok(Some(json!(node.attrs.get("t"))))
    }
}
#[test]
fn custom_protocols_extend_requests_and_parse_their_own_results() {
    let children =
        |node: BinaryNode, list: Vec<BinaryNode>| node.with_content(NodeContent::Children(list));
    assert!(Query::default().stanza("sid").is_err());
    let with_lid = User {
        id: Some("200@s.whatsapp.net".into()),
        lid: Some("900@lid".into()),
        ..Default::default()
    };
    let query = Query::default()
        .with_protocol(Protocol::Status)
        .with_custom_protocol(Picture)
        .with_custom_protocol(RawStatus)
        .with_user(with_lid)
        .with_user(User::with_id("201@s.whatsapp.net"));
    let stanza = query.stanza("sid").unwrap();
    let usync = stanza.child("usync").unwrap();
    let tags: Vec<_> = usync
        .child("query")
        .unwrap()
        .all_children()
        .iter()
        .map(|node| (node.tag.as_str(), node.attrs.len()))
        .collect();
    // Protocols keep the order they were added in.
    assert_eq!(tags, [("status", 0), ("picture", 1), ("status", 1)]);
    let interleaved = Query::default()
        .with_custom_protocol(Picture)
        .with_custom_protocol(RawStatus)
        .with_protocol(Protocol::Status)
        .with_user(User::with_id("200@s.whatsapp.net"));
    let stanza = interleaved.stanza("sid").unwrap();
    let tags: Vec<_> = stanza
        .child("usync")
        .and_then(|usync| usync.child("query"))
        .unwrap()
        .all_children()
        .iter()
        .map(|node| (node.tag.as_str(), node.attrs.len()))
        .collect();
    assert_eq!(tags, [("picture", 1), ("status", 1), ("status", 0)]);
    let users = usync.child("list").unwrap().all_children();
    assert_eq!(
        users[0].all_children(),
        [BinaryNode::new("picture").attr("for", "900@lid")]
    );
    assert!(users[1].all_children().is_empty());
    let response = children(
        BinaryNode::new("iq").attr("type", "result"),
        vec![children(
            BinaryNode::new("usync"),
            vec![children(
                BinaryNode::new("list"),
                vec![
                    children(
                        BinaryNode::new("user").attr("jid", "200@s.whatsapp.net"),
                        vec![
                            BinaryNode::new("picture").attr("id", "PIC"),
                            BinaryNode::new("status").attr("t", "1700000000"),
                            BinaryNode::new("unknown"),
                        ],
                    ),
                    children(
                        BinaryNode::new("user").attr("jid", "201@s.whatsapp.net"),
                        vec![BinaryNode::new("picture")],
                    ),
                ],
            )],
        )],
    );
    let parsed = query.parse(&response).unwrap().unwrap();
    assert_eq!(
        json!(parsed.list),
        json!([
            {"id": "200@s.whatsapp.net", "picture": {"id": "PIC"}, "status": "1700000000"},
            {"id": "201@s.whatsapp.net"}
        ])
    );
    // The last protocol added under a name parses its nodes: here the built-in status.
    let parsed = interleaved.parse(&response).unwrap().unwrap();
    assert_eq!(
        json!(parsed.list[0]),
        json!({"id": "200@s.whatsapp.net", "picture": {"id": "PIC"}, "status": {"status": null, "setAt": 1700000000000u64}})
    );
    // A query made only of custom protocols is valid.
    assert!(
        Query::default()
            .with_custom_protocol(Picture)
            .stanza("sid")
            .is_ok()
    );
}
/// Upstream 7.3.0 (3e43614f): this socket's device is left out by LID only
/// for LID users. `my_lid` is a full JID; before, its user was never matched,
/// so our own LID device stayed in group key distribution. A phone number
/// with the same digits as our LID is someone else.
#[test]
fn own_device_is_left_out_by_the_address_type_it_is_listed_under() {
    let user = |id: &str| -> usync::ResultUser {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "devices": {"deviceList": [
                {"id": 0, "keyIndex": null, "isHosted": false},
                {"id": 4, "keyIndex": 1, "isHosted": false},
            ]},
        }))
        .unwrap()
    };
    let results = [
        user("123@lid"),
        user("123@s.whatsapp.net"),
        user("999@s.whatsapp.net"),
    ];
    let extracted =
        usync::extract_device_jids(&results, "999:4@s.whatsapp.net", "123:4@lid", false)
            .unwrap()
            .into_iter()
            .map(|j| baileys_rs::jid::encode(&j.user, &j.server, j.device, None))
            .collect::<Vec<_>>();
    assert_eq!(
        extracted,
        [
            "123@lid",
            "123@s.whatsapp.net",
            "123:4@s.whatsapp.net",
            "999@s.whatsapp.net",
        ]
    );
}
