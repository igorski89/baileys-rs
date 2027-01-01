// Upstream master #3299 (903c16b4) and #3611 (5fe5f426): what upstream's own
// `decodeDecompressedBinaryNode` accepts and returns, from
// `scripts/generate-binary-decode-fixtures.mjs` at b3c2d0c5. A frame the
// decoder refuses ends the connection, here and upstream, so acceptance and
// the decoded node are compared; error texts are not.
use baileys_rs::binary::{BinaryNode, Error, NodeContent, decode};
use serde_json::{Value, json};

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn value(node: &BinaryNode) -> Value {
    json!({
        "tag": node.tag,
        "attrs": node.attrs.iter().map(|(k, v)| json!([k, v])).collect::<Vec<_>>(),
        "content": match &node.content {
            None => Value::Null,
            Some(NodeContent::Children(c)) => json!({"children": c.iter().map(value).collect::<Vec<_>>()}),
            Some(NodeContent::Bytes(b)) => json!({"bytes": hex(b)}),
            Some(NodeContent::Text(t)) => json!({"text": t}),
        },
    })
}
fn bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

#[test]
fn decoder_accepts_and_refuses_what_upstream_does() {
    let cases: Value = serde_json::from_str(include_str!("fixtures/binary_decode.json")).unwrap();
    let cases = cases.as_array().unwrap();
    assert!(cases.len() > 150);
    let mut failures = vec![];
    for case in cases {
        let name = case["name"].as_str().unwrap();
        // The frame's first byte says it isn't compressed.
        let mut frame = vec![0];
        frame.extend(bytes(case["hex"].as_str().unwrap()));
        let result = decode(&frame);
        let expected = &case["expected"];
        // Not upstream: the decoder refuses nodes deeper than
        // `DecodeLimits::max_depth` (128), where upstream is bounded only by
        // the JS stack. See SHORTCOMINGS.md.
        if let Some(depth) = expected["depth"].as_u64() {
            if depth > 128 {
                assert!(
                    matches!(result, Err(Error::Limit("depth"))),
                    "{name}: {result:?}"
                );
            } else {
                let mut node = &result.unwrap_or_else(|e| panic!("{name}: {e}"));
                let mut got = 0;
                while let Some(NodeContent::Children(c)) = &node.content {
                    let Some(first) = c.first() else { break };
                    node = first;
                    got += 1;
                }
                assert_eq!(got, depth, "{name}");
            }
            continue;
        }
        match (expected.get("node"), result) {
            (Some(node), Ok(got)) if &value(&got) == node => (),
            (Some(node), Ok(got)) => failures.push(format!("{name}: {} != {node}", value(&got))),
            (Some(_), Err(e)) => failures.push(format!("{name}: refused ({e}), upstream accepts")),
            (None, Ok(got)) => failures.push(format!(
                "{name}: accepted as {got:?}, upstream refuses ({})",
                expected["error"]
            )),
            (None, Err(_)) => (),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn nested_jids_are_refused_by_name() {
    let cases: Value = serde_json::from_str(include_str!("fixtures/binary_decode.json")).unwrap();
    let mut nested = 0;
    for case in cases.as_array().unwrap() {
        if case["expected"]["error"]
            .as_str()
            .is_some_and(|e| e.starts_with("unexpected nested jid tag"))
        {
            let mut frame = vec![0];
            frame.extend(bytes(case["hex"].as_str().unwrap()));
            assert!(
                matches!(decode(&frame), Err(Error::Invalid("nested jid"))),
                "{}",
                case["name"]
            );
            nested += 1;
        }
    }
    assert!(nested >= 30, "{nested}");
}
