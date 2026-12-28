//! Associated messages as upstream 7.3.1 sends them (7.1.1 row 12: 0a95efe,
//! 258df66, ec897a3, da03989, 7e5cce6, 1c6b6ba, e8fddc8): the `association`
//! option of `sendMessage`, which links a message to one sent before. An HD
//! copy of a photo (`HD`), the images of an album (`MEDIA_ALBUM`) and the
//! option images of an image poll (`MEDIA_POLL`) are the ones WhatsApp
//! shows; the other types are written as given.
use crate::{messages::generation::Error, proto};
use proto::message_association::AssociationType as T;

/// Link a message to its parent: upstream's `association: { type, parent }`.
#[derive(Debug, Clone, PartialEq)]
pub struct Association {
    /// A name of `proto::message_association::AssociationType`
    /// (`MEDIA_ALBUM`, `MEDIA_POLL`, `HD_IMAGE_DUAL_UPLOAD`, ...), or `HD`
    /// for an HD copy of an image or video. Unknown names are refused (400).
    pub kind: String,
    /// The parent's key (upstream also takes the whole message and uses
    /// its key).
    pub parent: proto::MessageKey,
}

/// The association type a name stands for, as upstream's
/// `messageAssociationTypes` (`HD` is not a type of its own).
pub fn association_type(name: &str) -> Option<i32> {
    T::from_str_name(name).map(|t| t as i32)
}

/// What [`check`] needs to know about the content being sent.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Sent {
    /// Upstream's `'image' in content`.
    pub image: bool,
    /// Upstream's `'video' in content`.
    pub video: bool,
    /// A video note or a GIF (`ptv`, `gifPlayback`).
    pub video_note_or_gif: bool,
    pub view_once: bool,
    pub edit: bool,
    /// The destination is a broadcast list or `status@broadcast`.
    pub broadcast: bool,
}

fn rejected(text: String) -> Error {
    Error::Rejected(text)
}

/// Upstream's checks of the option before anything is generated or
/// uploaded; the association type to write.
pub(crate) fn check(
    association: &Association,
    album_parent_key: bool,
    sent: Sent,
) -> Result<i32, Error> {
    if album_parent_key {
        return Err(rejected("Use either association or albumParentKey".into()));
    }
    let name = association.kind.as_str();
    let expected = if name == "HD" {
        (!sent.image && !sent.video).then_some("image or video")
    } else if name.ends_with("_VIDEO_DUAL_UPLOAD") {
        (!sent.video).then_some("video")
    } else if name == "MEDIA_POLL" || name.ends_with("_IMAGE_DUAL_UPLOAD") {
        (!sent.image).then_some("image")
    } else {
        None
    };
    if let Some(expected) = expected {
        return Err(rejected(format!(
            "Association type {name} requires {expected} content"
        )));
    }
    let resolved = match name {
        "HD" if sent.image => "HD_IMAGE_DUAL_UPLOAD",
        "HD" => "HD_VIDEO_DUAL_UPLOAD",
        other => other,
    };
    let Some(kind) = association_type(resolved) else {
        return Err(rejected(format!("Unknown association type {name}")));
    };
    let dual = [
        T::HdImageDualUpload,
        T::HdVideoDualUpload,
        T::HevcVideoDualUpload,
    ]
    .iter()
    .any(|t| *t as i32 == kind);
    if dual && (sent.edit || sent.view_once || sent.broadcast || sent.video_note_or_gif) {
        return Err(rejected(format!(
            "Association type {name} requires a regular {}",
            if sent.image { "image" } else { "video" }
        )));
    }
    Ok(kind)
}

/// Whether a send with this association waits for the parent's ACK first:
/// not an album's image (upstream never did), not a parent that isn't ours.
pub(crate) fn waits_for_parent(kind: i32, parent: &proto::MessageKey) -> bool {
    kind != T::MediaAlbum as i32
        && parent.id.as_deref().is_some_and(|id| !id.is_empty())
        && parent.from_me != Some(false)
}

/// Upstream's `associateMessage`: writes the association into the
/// generated message. A poll option's image goes inside
/// `pollCreationOptionImageMessage` and an HD image (outside channels)
/// inside `associatedChildMessage`, with the `messageContextInfo` on the
/// wrapper, so clients that don't know them skip the child. A channel edit
/// (`newsletter_mutation`) and a poll option's edit carry it on the edited
/// message.
pub fn associate(
    message: &mut proto::Message,
    kind: i32,
    parent: &proto::MessageKey,
    newsletter_mutation: bool,
    destination: &str,
) {
    let edited = message
        .protocol_message
        .as_ref()
        .is_some_and(|p| p.edited_message.is_some());
    // Album associations stay on the outer message, edits included.
    let attach_to_edit = kind != T::MediaAlbum as i32
        && (newsletter_mutation || (kind == T::MediaPoll as i32 && edited));
    let child: &mut proto::Message = if attach_to_edit {
        match message
            .protocol_message
            .as_mut()
            .and_then(|p| p.edited_message.as_deref_mut())
        {
            Some(child) => child,
            None => return,
        }
    } else {
        message
    };
    let mut context = child.message_context_info.take().unwrap_or_default();
    context.message_association = Some(proto::MessageAssociation {
        association_type: Some(kind),
        parent_message_key: Some(parent.clone()),
        ..Default::default()
    });
    let newsletter = crate::jid::Jid::parse(destination).is_some_and(|j| j.is_newsletter());
    let wrap = |payload: proto::Message| {
        Some(Box::new(proto::message::FutureProofMessage {
            message: Some(Box::new(payload)),
        }))
    };
    if kind == T::MediaPoll as i32 {
        let payload = std::mem::take(child);
        *child = proto::Message {
            poll_creation_option_image_message: wrap(payload),
            message_context_info: Some(context),
            ..Default::default()
        };
    } else if kind == T::HdImageDualUpload as i32 && !newsletter {
        // Only reached for the outer message: an HD image cannot be an edit.
        let payload = std::mem::take(child);
        *child = proto::Message {
            associated_child_message: wrap(payload),
            message_context_info: Some(context),
            ..Default::default()
        };
    } else {
        child.message_context_info = Some(context);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> proto::MessageKey {
        proto::MessageKey {
            remote_jid: Some("1@g.us".into()),
            from_me: Some(true),
            id: Some("P".into()),
            participant: None,
        }
    }
    fn assoc(kind: &str) -> Association {
        Association {
            kind: kind.into(),
            parent: key(),
        }
    }
    const IMAGE: Sent = Sent {
        image: true,
        video: false,
        video_note_or_gif: false,
        view_once: false,
        edit: false,
        broadcast: false,
    };

    #[test]
    fn names_resolve_as_upstream() {
        assert_eq!(check(&assoc("HD"), false, IMAGE).unwrap(), 10);
        let video = Sent {
            image: false,
            video: true,
            ..IMAGE
        };
        assert_eq!(check(&assoc("HD"), false, video).unwrap(), 5);
        assert_eq!(
            check(&assoc("STREAMED_HEVC_VIDEO_DUAL_UPLOAD"), false, video).unwrap(),
            25
        );
        assert_eq!(check(&assoc("UNKNOWN"), false, IMAGE).unwrap(), 0);
        assert_eq!(
            check(&assoc("hd"), false, IMAGE).unwrap_err().to_string(),
            "Unknown association type hd"
        );
        // The content check comes before the name check.
        assert_eq!(
            check(&assoc("FOO_VIDEO_DUAL_UPLOAD"), false, IMAGE)
                .unwrap_err()
                .to_string(),
            "Association type FOO_VIDEO_DUAL_UPLOAD requires video content"
        );
        assert_eq!(
            check(&assoc("FOO_VIDEO_DUAL_UPLOAD"), false, video)
                .unwrap_err()
                .to_string(),
            "Unknown association type FOO_VIDEO_DUAL_UPLOAD"
        );
    }

    /// A channel edit (upstream's `newsletterTargetId`) carries the
    /// association on the edited message, an HD image unwrapped there; an
    /// album image's stays outside. Read from 7.3.1's `associateMessage`
    /// (the fixtures' channel stub cannot run an edit, which waits for an ACK).
    #[test]
    fn a_channel_edit_carries_it_inside() {
        let edit = |secret: u8| proto::Message {
            protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                edited_message: Some(Box::new(proto::Message {
                    image_message: Some(Default::default()),
                    message_context_info: Some(proto::MessageContextInfo {
                        message_secret: Some(vec![secret]),
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            })),
            ..Default::default()
        };
        let channel = "1@newsletter";
        let mut message = edit(1);
        associate(
            &mut message,
            T::HdImageDualUpload as i32,
            &key(),
            true,
            channel,
        );
        assert!(message.message_context_info.is_none());
        let inner = message.protocol_message.unwrap().edited_message.unwrap();
        assert!(inner.image_message.is_some());
        let context = inner.message_context_info.unwrap();
        assert_eq!(context.message_secret, Some(vec![1]));
        assert_eq!(
            context.message_association.unwrap().association_type,
            Some(10)
        );
        // Not a channel edit: the outer message.
        let mut message = edit(2);
        associate(&mut message, T::BotPlugin as i32, &key(), false, "1@g.us");
        assert!(
            message
                .message_context_info
                .unwrap()
                .message_association
                .is_some()
        );
        let mut message = edit(3);
        associate(&mut message, T::MediaAlbum as i32, &key(), true, channel);
        assert!(
            message
                .message_context_info
                .unwrap()
                .message_association
                .is_some()
        );
        // A channel edit with nothing edited is left alone.
        let mut message = proto::Message {
            protocol_message: Some(Default::default()),
            ..Default::default()
        };
        associate(&mut message, T::MediaPoll as i32, &key(), true, channel);
        assert!(message.message_context_info.is_none());
        assert!(message.poll_creation_option_image_message.is_none());
    }

    #[test]
    fn a_child_waits_unless_it_is_an_album_image_or_not_ours() {
        let mut parent = key();
        assert!(waits_for_parent(10, &parent));
        assert!(!waits_for_parent(T::MediaAlbum as i32, &parent));
        parent.from_me = None;
        assert!(waits_for_parent(7, &parent));
        parent.from_me = Some(false);
        assert!(!waits_for_parent(7, &parent));
        parent.from_me = Some(true);
        parent.id = Some(String::new());
        assert!(!waits_for_parent(7, &parent));
        parent.id = None;
        assert!(!waits_for_parent(7, &parent));
    }
}
