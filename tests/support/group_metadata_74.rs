//! The 7.3 fixtures of group and community metadata predate the fields
//! upstream v7.4.0 added (#3395), which `tests/groups.rs` checks against
//! v7.4.0's own `extractGroupMetadata`. This drops exactly those fields from
//! our output where the expected 7.3 value has none, and takes 7.3's 0 for
//! an empty `s_t`, `creation` or description `t`, which v7.4.0 (326b5e10)
//! leaves out.
use serde_json::Value;
const GROUP: [&str; 14] = [
    "linkedParentSubject",
    "joinRequestPending",
    "subgroupCount",
    "defaultJoinApproval",
    "missingParticipantIdentification",
    "groupJoinContext",
    "memberLinkMode",
    "noFrequentlyForwarded",
    "allowNonAdminSubGroupCreation",
    "hiddenGroup",
    "isGeneralChat",
    "autoAddDisabled",
    "groupSafetyCheck",
    "growthLock",
];
const PARTICIPANT: [&str; 3] = ["error", "joinTime", "historySentState"];
pub fn without_v7_4_fields(actual: &Value, expected: &Value) -> Value {
    let mut actual = actual.clone();
    strip(&mut actual, expected);
    actual
}
fn strip(actual: &mut Value, expected: &Value) {
    match (actual, expected) {
        (Value::Object(a), Value::Object(e)) => {
            let group = a.contains_key("participants") && a.contains_key("addressingMode");
            let names: &[&str] = if group {
                &GROUP
            } else if a.contains_key("admin") {
                &PARTICIPANT
            } else {
                &[]
            };
            for name in names.iter().chain(group.then_some(&"ephemeralTrigger")) {
                if !e.contains_key(*name) {
                    a.remove(*name);
                }
            }
            if group {
                for name in ["subjectTime", "creation", "descTime"] {
                    if !a.contains_key(name) && e.get(name).and_then(Value::as_f64) == Some(0.0) {
                        a.insert(name.into(), e[name].clone());
                    }
                }
            }
            for (k, v) in a.iter_mut() {
                if let Some(e) = e.get(k) {
                    strip(v, e);
                }
            }
        }
        (Value::Array(a), Value::Array(e)) => {
            for (a, e) in a.iter_mut().zip(e) {
                strip(a, e);
            }
        }
        _ => {}
    }
}
