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
        plain_context_info: false,
        // Upstream 7.3.1 caches `statusKind` with the placeholder, not
        // `isGroupStatus`.
        status: super::status::StatusInfo {
            status_kind: cached.status.status_kind,
            is_group_status: false,
        },
    };
    let original = cached.message;
    // An empty cached name stays when the phone has none either.
    let original_push_name_fallback = original.push_name.clone();
    (
        proto::WebMessageInfo {
            key: original.key,
            message: decoded.message,
            message_timestamp: decoded.message_timestamp.or(original.message_timestamp),
            // Upstream 7.2.3 (#3156): the phone's push name fills an empty cached one.
            push_name: original
                .push_name
                .filter(|name| !name.is_empty())
                .or(decoded.push_name.filter(|name| !name.is_empty()))
                .or(original_push_name_fallback),
            participant: original.participant,
            verified_biz_name: original.verified_biz_name,
            ..Default::default()
        },
        Some(metadata),
    )
}
