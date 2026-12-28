//! Reporting-content selection and authenticated reporting tokens.
use crate::{
    binary::{BinaryNode, NodeContent},
    crypto, proto,
};
use serde::Deserialize;
use std::{borrow::Cow, sync::OnceLock};
use zeroize::Zeroizing;
#[derive(Deserialize)]
struct Field {
    f: u32,
    #[serde(default)]
    m: bool,
    s: Option<Vec<Field>>,
}
fn fields() -> &'static [Field] {
    static FIELDS: OnceLock<Vec<Field>> = OnceLock::new();
    FIELDS.get_or_init(|| {
        serde_json::from_str(include_str!("../proto/reporting-fields.json"))
            .expect("vendored reporting fields")
    })
}
pub fn should_include_token(message: &proto::Message) -> bool {
    message.reaction_message.is_none()
        && message.enc_reaction_message.is_none()
        && message.enc_event_response_message.is_none()
        && message.poll_update_message.is_none()
}
/// An unsigned varint of up to 10 bytes, as upstream 7.3.0 reads it (cefe5fb4).
fn read_varint(data: &[u8], offset: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    for index in 0..10 {
        let byte = *data.get(*offset)?;
        *offset += 1;
        if index == 9 && byte > 1 {
            return None;
        }
        value |= u64::from(byte & 127) << (7 * index);
        if byte & 128 == 0 {
            return Some(value);
        }
    }
    None
}
fn write_varint(mut value: u32, output: &mut Vec<u8>) {
    while value > 127 {
        output.push((value as u8 & 127) | 128);
        value >>= 7;
    }
    output.push(value as u8);
}
/// Source-compatible selection and stable field sorting. Malformed/oversized input is absent.
pub fn extract_content(data: &[u8]) -> Option<Vec<u8>> {
    if data.len() > 16 * 1024 * 1024 {
        return None;
    }
    extract(data, fields(), 0)
}
/// Protobuf's standard recursion limit, as upstream.
const MAX_DEPTH: usize = 100;
fn extract<'a>(data: &'a [u8], config: &[Field], depth: usize) -> Option<Vec<u8>> {
    if depth > MAX_DEPTH {
        return None;
    }
    let mut output = Vec::<(u32, Cow<'a, [u8]>)>::new();
    let mut offset = 0;
    while offset < data.len() {
        let start = offset;
        // Tags are uint32 and field numbers start at 1.
        let tag = u32::try_from(read_varint(data, &mut offset)?).ok()?;
        let number = tag >> 3;
        if number < 1 {
            return None;
        }
        let field = config.iter().find(|f| f.f == number);
        match tag & 7 {
            0 => {
                read_varint(data, &mut offset)?;
            }
            1 => {
                offset = offset.checked_add(8)?;
                data.get(..offset)?;
            }
            5 => {
                offset = offset.checked_add(4)?;
                data.get(..offset)?;
            }
            2 => {
                let length = usize::try_from(read_varint(data, &mut offset)?).ok()?;
                let end = offset.checked_add(length)?;
                let value = data.get(offset..end)?;
                // A message field recurses with the whole Message table (cefe5fb4).
                let next = field.and_then(|f| if f.m { Some(fields()) } else { f.s.as_deref() });
                if let Some(next) = next {
                    let filtered = extract(value, next, depth + 1)?;
                    if !filtered.is_empty() {
                        let mut bytes = Vec::new();
                        write_varint(tag, &mut bytes);
                        write_varint(filtered.len().try_into().ok()?, &mut bytes);
                        bytes.extend(filtered);
                        output.push((number, Cow::Owned(bytes)));
                    }
                    offset = end;
                    continue;
                }
                offset = end;
            }
            _ => return None,
        }
        if field.is_some() {
            output.push((number, Cow::Borrowed(data.get(start..offset)?)));
        }
    }
    output.sort_by_key(|(number, _)| *number);
    let length = output.iter().map(|(_, b)| b.len()).sum();
    let mut bytes = Vec::with_capacity(length);
    for (_, field) in output {
        bytes.extend_from_slice(&field);
    }
    Some(bytes)
}
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("missing reporting key address")]
    Address,
    #[error(transparent)]
    Crypto(#[from] crypto::Error),
}
/// Upstream's `getReportingTokenKey` (WAWebReportingTokenUtils
/// .genReportingTokenKeyFromMessageSecret): HKDF of the message secret over
/// the stanza ID, sender, chat and `Report Token`.
pub fn token_key(
    secret: &[u8],
    stanza_id: &str,
    sender: &str,
    chat: &str,
) -> Result<Zeroizing<Vec<u8>>, Error> {
    let text = format!("{stanza_id}{sender}{chat}Report Token");
    // Source converts concatenated UTF-8 bytes to latin1, then HKDF encodes that string as UTF-8.
    let info = text
        .as_bytes()
        .iter()
        .map(|b| char::from(*b))
        .collect::<String>();
    Ok(Zeroizing::new(crypto::hkdf(
        secret,
        32,
        None,
        info.as_bytes(),
    )?))
}
pub fn message_token(
    bytes: &[u8],
    message: &proto::Message,
    key: &proto::MessageKey,
) -> Result<Option<BinaryNode>, Error> {
    let Some(secret) = message
        .message_context_info
        .as_ref()
        .and_then(|c| c.message_secret.as_deref())
    else {
        return Ok(None);
    };
    let Some(id) = key.id.as_deref().filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let remote = key.remote_jid.as_deref();
    let participant = key
        .participant
        .as_deref()
        .filter(|s| !s.is_empty())
        .or(remote);
    let (from, to) = if key.from_me == Some(true) {
        (remote, participant)
    } else {
        (participant, remote)
    };
    let key = token_key(
        secret,
        id,
        from.ok_or(Error::Address)?,
        to.ok_or(Error::Address)?,
    )?;
    let Some(content) = extract_content(bytes).filter(|b| !b.is_empty()) else {
        return Ok(None);
    };
    let token = crypto::hmac_sha256(&content, &key)[..16].to_vec();
    Ok(Some(BinaryNode::new("reporting").with_content(
        NodeContent::Children(vec![
            BinaryNode::new("reporting_token")
                .attr("v", "2")
                .with_content(NodeContent::Bytes(token)),
        ]),
    )))
}
