use super::{Error, MediaType, RetryEvent};
use crate::{messages::generation, proto};
use reqwest::header::HeaderMap;

#[derive(Debug, Clone, Default)]
pub struct DownloadOptions {
    pub range: super::Range,
    pub headers: HeaderMap,
    pub host: Option<String>,
    /// Also ask the phone to reupload on HTTP 403, which the CDN returns for an
    /// expired or invalid URL signature. Not upstream, which reuploads on 404
    /// and 410 only; used by `Socket::download_media_message_to`.
    pub reupload_on_forbidden: bool,
}
/// Supplies the media host at download time, for downloaders built once and
/// used across `media_conn` refreshes (upstream 7.1.0's `getMediaHost`).
pub type HostSource = std::sync::Arc<dyn Fn() -> Option<String> + Send + Sync>;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Downloadable {
    pub kind: MediaType,
    pub key: Vec<u8>,
    pub url: Option<String>,
    pub direct_path: Option<String>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct ContentUpdate {
    pub key: proto::MessageKey,
    pub message: Option<Box<proto::Message>>,
}
macro_rules! descriptor {
    ($kind:expr,$payload:expr) => {
        Downloadable {
            kind: $kind,
            key: $payload.media_key.clone().ok_or(Error::MissingMediaKey)?,
            url: $payload.url.clone(),
            direct_path: $payload.direct_path.clone(),
        }
    };
}
pub fn download_content(message: Option<&proto::Message>) -> Result<Downloadable, Error> {
    let content = generation::extract(message).ok_or(Error::MissingMessage)?;
    let field = generation::content_type(Some(&content)).ok_or(Error::DownloadNotMedia)?;
    Ok(match field {
        "imageMessage" => descriptor!(MediaType::Image, content.image_message.as_ref().unwrap()),
        "videoMessage" => descriptor!(MediaType::Video, content.video_message.as_ref().unwrap()),
        "ptvMessage" => descriptor!(MediaType::VideoNote, content.ptv_message.as_ref().unwrap()),
        "audioMessage" => descriptor!(MediaType::Audio, content.audio_message.as_ref().unwrap()),
        "documentMessage" => descriptor!(
            MediaType::Document,
            content.document_message.as_ref().unwrap()
        ),
        "stickerMessage" => descriptor!(
            MediaType::Sticker,
            content.sticker_message.as_ref().unwrap()
        ),
        // Upstream 7.2.4 (#3180): a received sticker pack's ZIP; it has only a
        // direct path.
        "stickerPackMessage" => {
            let p = content.sticker_pack_message.as_ref().unwrap();
            Downloadable {
                kind: MediaType::StickerPack,
                key: p.media_key.clone().ok_or(Error::MissingMediaKey)?,
                url: None,
                direct_path: p.direct_path.clone(),
            }
        }
        "extendedTextMessage" => {
            let p = content.extended_text_message.as_ref().unwrap();
            Downloadable {
                kind: MediaType::LinkThumbnail,
                key: p.media_key.clone().ok_or(Error::MissingMediaKey)?,
                url: None,
                direct_path: p.thumbnail_direct_path.clone(),
            }
        }
        _ => return Err(Error::DownloadNotMedia),
    })
}
enum MediaMut<'a> {
    Image(&'a mut proto::message::ImageMessage),
    Video(&'a mut proto::message::VideoMessage),
    Audio(&'a mut proto::message::AudioMessage),
    Document(&'a mut proto::message::DocumentMessage),
    Sticker(&'a mut proto::message::StickerMessage),
}
macro_rules! with_media {
    ($media:expr,$p:ident,$body:expr) => {
        match $media {
            MediaMut::Image($p) => $body,
            MediaMut::Video($p) => $body,
            MediaMut::Audio($p) => $body,
            MediaMut::Document($p) => $body,
            MediaMut::Sticker($p) => $body,
        }
    };
}
fn media_mut(message: &mut proto::Message) -> Result<MediaMut<'_>, Error> {
    let content = generation::normalize_mut(message).ok_or(Error::NotMedia)?;
    macro_rules! header {
        ($value:expr,$ty:path) => {{
            use $ty as Header;
            return match $value {
                Some(Header::ImageMessage(p)) => Ok(MediaMut::Image(p)),
                Some(Header::VideoMessage(p)) => Ok(MediaMut::Video(p)),
                Some(Header::DocumentMessage(p)) => Ok(MediaMut::Document(p)),
                _ => Err(Error::NotMedia),
            };
        }};
    }
    if let Some(buttons) = &mut content.buttons_message {
        header!(
            buttons.header.as_mut(),
            proto::message::buttons_message::Header
        );
    }
    if let Some(template) = &mut content.template_message {
        use proto::message::template_message::Format;
        if matches!(&template.format, Some(Format::HydratedFourRowTemplate(_))) {
            if let Some(Format::HydratedFourRowTemplate(p)) = &mut template.format {
                header!(
                    p.title.as_mut(),
                    proto::message::template_message::hydrated_four_row_template::Title
                );
            }
        } else if let Some(p) = &mut template.hydrated_template {
            header!(
                p.title.as_mut(),
                proto::message::template_message::hydrated_four_row_template::Title
            );
        } else if let Some(Format::FourRowTemplate(p)) = &mut template.format {
            header!(
                p.title.as_mut(),
                proto::message::template_message::four_row_template::Title
            );
        }
    }
    // As upstream 7.2.4: media in an interactive header.
    {
        use proto::message::interactive_message::header::Media;
        match content
            .interactive_message
            .as_mut()
            .and_then(|i| i.header.as_mut())
            .and_then(|h| h.media.as_mut())
        {
            Some(Media::ImageMessage(p)) => return Ok(MediaMut::Image(p)),
            Some(Media::VideoMessage(p)) => return Ok(MediaMut::Video(p)),
            Some(Media::DocumentMessage(p)) => return Ok(MediaMut::Document(p)),
            _ => {}
        }
    }
    if let Some(p) = &mut content.document_message {
        return Ok(MediaMut::Document(p));
    }
    if let Some(p) = &mut content.image_message {
        return Ok(MediaMut::Image(p));
    }
    if let Some(p) = &mut content.video_message {
        return Ok(MediaMut::Video(p));
    }
    if let Some(p) = &mut content.audio_message {
        return Ok(MediaMut::Audio(p));
    }
    if let Some(p) = &mut content.sticker_message {
        return Ok(MediaMut::Sticker(p));
    }
    // Not upstream: assertMediaContent has no video note, so its reupload fails.
    if let Some(p) = &mut content.ptv_message {
        return Ok(MediaMut::Video(p));
    }
    Err(Error::NotMedia)
}
/// Upstream 7.2.4: a sticker pack is re-uploaded like any other media, ahead
/// of `assertMediaContent`; only its direct path changes.
fn sticker_pack_mut(
    message: &mut proto::Message,
) -> Option<&mut proto::message::StickerPackMessage> {
    generation::normalize_mut(message)?
        .sticker_pack_message
        .as_deref_mut()
}
/// Source assertMediaContent order differs from generic content selection; a video
/// note (PTV), which upstream excludes, comes last.
pub fn retry_media_key(message: &mut proto::Message) -> Result<Vec<u8>, Error> {
    if let Some(pack) = sticker_pack_mut(message) {
        return pack.media_key.clone().ok_or(Error::MissingMediaKey);
    }
    let media = media_mut(message)?;
    with_media!(media, p, p.media_key.clone().ok_or(Error::MissingMediaKey))
}
/// Apply an ID-matched retry event while preserving the original wrapper/template objects.
pub fn apply_retry(
    message: &mut proto::WebMessageInfo,
    event: &RetryEvent,
    host: &str,
) -> Result<(), Error> {
    let id = message
        .key
        .as_ref()
        .and_then(|k| k.id.as_deref())
        .ok_or(Error::Input("missing message ID"))?;
    if event.key.id.as_deref() != Some(id) {
        return Err(Error::Input("media retry ID mismatch"));
    }
    let content = message.message.as_mut().ok_or(Error::NotMedia)?;
    let pack = sticker_pack_mut(content).is_some();
    let key = retry_media_key(content)?;
    if let Some(error) = &event.error {
        return Err(Error::RetryFailure(error.clone()));
    }
    let data = super::decrypt_retry(
        event.media.as_ref().ok_or(Error::MissingMediaKey)?,
        &key,
        id,
    )?;
    if data.result != Some(proto::media_retry_notification::ResultType::Success as i32) {
        return Err(Error::RetryResult {
            result: data.result,
            status: data
                .result
                .and_then(|r| super::retry_status(f64::from(r)))
                .unwrap_or(404),
        });
    }
    // As upstream 7.2.4: a reply without a direct path fails before anything
    // changes.
    let Some(path) = data.direct_path.filter(|p| !p.is_empty()) else {
        return Err(Error::ReuploadNoDirectPath);
    };
    if pack {
        sticker_pack_mut(content)
            .ok_or(Error::NotMedia)?
            .direct_path = Some(path);
        return Ok(());
    }
    let media = media_mut(content)?;
    // As upstream: the direct path is stored first, then the URL is built through
    // getUrlFromDirectPath, which (7.0.2) refuses a non-path direct path and
    // leaves the old URL in place.
    let url = super::checked_direct_path_url(&path, Some(host));
    let path = Some(path);
    with_media!(media, p, {
        p.direct_path = path;
        if let Ok(url) = &url {
            p.url = Some(url.clone());
        }
    });
    url.map(|_| ())
}
