//! Helpers for authenticated phone protocol messages.
use super::{Envelope, EnvelopeMetadata};
use crate::proto;
/// Apply a phone's recovered content to the source placeholder metadata subset.
/// Presence of a zero timestamp still overrides the cached timestamp (protobuf Long).
pub fn restore_placeholder(
    decoded: proto::WebMessageInfo,
    cached: Option<Envelope>,
) -> (proto::WebMessageInfo, Option<EnvelopeMetadata>) {
    let Some(cached) = cached else {
        return (decoded, None);
    };
    let metadata = EnvelopeMetadata {
        key_metadata: cached.key_metadata,
        category: None,
        retry_count: None,
        author: cached.author,
        sender: cached.sender,
        // Upstream sets the decoded message on the cached plain object.
        protobuf: cached.protobuf,
    };
    let original = cached.message;
    (
        proto::WebMessageInfo {
            key: original.key,
            message: decoded.message,
            message_timestamp: decoded.message_timestamp.or(original.message_timestamp),
            push_name: original.push_name,
            participant: original.participant,
            verified_biz_name: original.verified_biz_name,
            ..Default::default()
        },
        Some(metadata),
    )
}
