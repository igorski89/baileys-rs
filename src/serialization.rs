//! Baileys BufferJSON and protobufjs Long compatibility for persisted auth state.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
use serde_json::Value;

/// Base64 as upstream v7.4.0's protococktail reads a bytes field
/// (03a5a0a97c, GHSA-fx4p-8mp6-vxg4; protobufjs' `util.base64.decode`): the
/// letters up to the first padding after two or more of a group, with or
/// without padding; anything else after that padding is ignored. Another
/// character, or a single letter at the end, is refused.
pub(crate) fn base64_prefix(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len() / 4 * 3 + 2);
    let (mut j, mut t) = (0u8, 0u8);
    for c in text.encode_utf16() {
        if c == u16::from(b'=') && j > 1 {
            break;
        }
        let c = match u8::try_from(c).ok()? {
            c @ b'A'..=b'Z' => c - b'A',
            c @ b'a'..=b'z' => c - b'a' + 26,
            c @ b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        match j {
            0 => {
                t = c;
                j = 1;
            }
            1 => {
                out.push(t << 2 | (c & 48) >> 4);
                t = c;
                j = 2;
            }
            2 => {
                out.push((t & 15) << 4 | (c & 60) >> 2);
                t = c;
                j = 3;
            }
            _ => {
                out.push((t & 3) << 6 | c);
                j = 0;
            }
        }
    }
    (j != 1).then_some(out)
}
pub(crate) fn decode_bytes(value: Value) -> Result<Vec<u8>, &'static str> {
    match value {
        Value::String(value) => base64_prefix(&value).ok_or("invalid base64 buffer"),
        Value::Array(values) => values
            .into_iter()
            .map(|v| {
                v.as_u64()
                    .and_then(|n| u8::try_from(n).ok())
                    .ok_or("invalid buffer byte")
            })
            .collect(),
        Value::Object(mut value) if value.get("type").and_then(Value::as_str) == Some("Buffer") => {
            decode_bytes(value.remove("data").ok_or("missing buffer data")?)
        }
        Value::Object(value) if !value.is_empty() => {
            let mut entries: Vec<_> = value
                .into_iter()
                .map(|(k, v)| {
                    Ok((
                        k.parse::<usize>()
                            .map_err(|_| "invalid numeric buffer key")?,
                        v.as_u64()
                            .and_then(|n| u8::try_from(n).ok())
                            .ok_or("invalid buffer byte")?,
                    ))
                })
                .collect::<Result<_, &'static str>>()?;
            entries.sort_by_key(|(k, _)| *k);
            Ok(entries.into_iter().map(|(_, v)| v).collect())
        }
        _ => Err("invalid buffer representation"),
    }
}
pub mod bytes {
    use super::*;
    pub fn serialize<S: Serializer>(value: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serde_json::json!({"type":"Buffer","data":STANDARD.encode(value)}).serialize(serializer)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        decode_bytes(Value::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}
pub mod bytes32 {
    use super::*;
    pub fn serialize<S: Serializer>(value: &[u8; 32], serializer: S) -> Result<S::Ok, S::Error> {
        bytes::serialize(value, serializer)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<[u8; 32], D::Error> {
        bytes::deserialize(deserializer)?
            .try_into()
            .map_err(|_| D::Error::custom("key must contain 32 bytes"))
    }
}
pub mod optional_bytes {
    use super::*;
    pub fn serialize<S: Serializer>(
        value: &Option<Vec<u8>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(value) => bytes::serialize(value, serializer),
            None => serializer.serialize_none(),
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Vec<u8>>, D::Error> {
        let value = Value::deserialize(deserializer)?;
        if value.is_null() {
            Ok(None)
        } else {
            decode_bytes(value).map(Some).map_err(D::Error::custom)
        }
    }
}
pub(crate) fn integer(value: Value) -> Result<u64, &'static str> {
    match value {
        Value::Number(n) => n
            .as_u64()
            .or_else(|| n.as_i64().map(|n| n as u64))
            .ok_or("invalid integer"),
        Value::String(s) => s
            .parse::<u64>()
            .or_else(|_| s.parse::<i64>().map(|n| n as u64))
            .map_err(|_| "invalid integer string"),
        Value::Object(n) => {
            let word = |name| {
                n.get(name)
                    .and_then(|n| n.as_i64())
                    .and_then(|n| {
                        if (-2147483648..=4294967295).contains(&n) {
                            Some(n as u32 as u64)
                        } else {
                            None
                        }
                    })
                    .ok_or("invalid Long word")
            };
            Ok(word("low")? | (word("high")? << 32))
        }
        _ => Err("invalid integer representation"),
    }
}
pub mod optional_i64 {
    use super::*;
    pub fn serialize<S: Serializer>(value: &Option<i64>, serializer: S) -> Result<S::Ok, S::Error> {
        match value {
            Some(n) => serializer.serialize_str(&n.to_string()),
            None => serializer.serialize_none(),
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<i64>, D::Error> {
        let value = Value::deserialize(deserializer)?;
        if value.is_null() {
            Ok(None)
        } else {
            integer(value)
                .map(|n| Some(n as i64))
                .map_err(D::Error::custom)
        }
    }
}
pub mod optional_u64 {
    use super::*;
    pub fn serialize<S: Serializer>(value: &Option<u64>, serializer: S) -> Result<S::Ok, S::Error> {
        match value {
            Some(n) => serializer.serialize_str(&n.to_string()),
            None => serializer.serialize_none(),
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<u64>, D::Error> {
        let value = Value::deserialize(deserializer)?;
        if value.is_null() {
            Ok(None)
        } else {
            integer(value).map(Some).map_err(D::Error::custom)
        }
    }
}
