//! Media encryption, streaming CBC downloads and media-retry wire helpers.
mod duration;
mod fields;
mod http;
mod message;
mod overlay;
mod prepare;
mod process;
mod retry;
mod sticker;
mod stream;
use crate::crypto;
pub use duration::{VideoMetadata, audio_duration, audio_mimetype, video_metadata};
pub use fields::MediaField;
pub use http::*;
pub use message::*;
pub use prepare::*;
pub use process::*;
pub use retry::*;
pub use sticker::*;
pub use stream::*;
use zeroize::Zeroizing;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Crypto(#[from] crypto::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Protobuf(#[from] prost::DecodeError),
    #[error(transparent)]
    Image(#[from] image::ImageError),
    #[error(transparent)]
    Audio(#[from] symphonia::core::errors::Error),
    #[error("invalid media range or byte count overflow")]
    Range,
    #[error("given message is not a media message")]
    NotMedia,
    #[error("No message present")]
    MissingMessage,
    #[error("message is not a downloadable media message")]
    DownloadNotMedia,
    #[error("media key missing")]
    MissingMediaKey,
    #[error("media retry failed ({0:?})")]
    RetryFailure(RetryFailure),
    #[error("media reupload failed by device ({result:?})")]
    RetryResult { result: Option<i32>, status: u16 },
    /// A device's re-upload reply without a direct path (upstream 7.2.4: 502).
    #[error("Media re-upload returned no directPath")]
    ReuploadNoDirectPath,
    #[error("invalid media input: {0}")]
    Input(&'static str),
    #[error("media uploader unavailable")]
    UploadUnavailable,
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error("media HTTP status {0}")]
    HttpStatus(u16),
    /// No network activity for `UploadRequest::timeout`.
    #[error("Upload timeout")]
    UploadTimeout,
    #[error("media upload failed on all hosts")]
    UploadFailed,
    #[error("too many media upload redirects")]
    Redirects,
    #[error("invalid media upload redirect")]
    Redirect,
    #[error("media worker failed")]
    Task,
    #[error("media connection refresh failed: {message}")]
    Refresh {
        message: String,
        status: Option<u16>,
    },
    #[error("invalid media retry node: {0}")]
    Node(&'static str),
    #[error("No valid media URL or directPath present in message")]
    Url,
    /// A media URL or directPath that may not be fetched (upstream 7.0.2's 400s:
    /// "Invalid media directPath", "Invalid media URL", "Media URL is not on a
    /// WhatsApp media host", "Media redirect is not allowed").
    #[error("{0}")]
    InvalidUrl(&'static str),
    /// A full download whose MAC is wrong or missing ("Media MAC mismatch",
    /// "Media file is truncated or malformed", "Media file is empty").
    #[error("{0}")]
    Integrity(&'static str),
    /// Content upstream refuses with a 400, with upstream's text: a sticker
    /// sound or sticker pack WhatsApp would not take (upstream 7.3.1).
    #[error("{0}")]
    Rejected(String),
    /// A sticker pack upload answered without a direct path (upstream
    /// 7.3.1: 500).
    #[error("the sticker pack upload returned no directPath")]
    StickerPackNoDirectPath,
}
impl Error {
    pub fn status_code(&self) -> Option<u16> {
        match self {
            Self::Url
            | Self::InvalidUrl(_)
            | Self::Integrity(_)
            | Self::NotMedia
            | Self::MissingMessage
            | Self::Rejected(_) => Some(400),
            Self::DownloadNotMedia | Self::MissingMediaKey | Self::StickerPackNoDirectPath => {
                Some(500)
            }
            Self::RetryFailure(e) => Some(e.status),
            Self::RetryResult { status, .. } => Some(*status),
            Self::HttpStatus(code) => Some(*code),
            Self::UploadFailed => Some(500),
            Self::ReuploadNoDirectPath => Some(502),
            Self::Refresh { status, .. } => *status,
            _ => None,
        }
    }
}
macro_rules! media_types {
    ($($variant:ident,$name:literal,$label:literal,$path:expr;)*)=>{
        #[derive(Debug,Clone,Copy,PartialEq,Eq)]
        pub enum MediaType {$($variant,)*}
        impl MediaType {
            pub const ALL: &'static [Self]=&[$(Self::$variant,)*];
            pub fn as_str(self)->&'static str {match self {$(Self::$variant=>$name,)*}}
            /// Upstream's `hkdfInfoKey`: `WhatsApp <label> Keys`, except the
            /// types in its `MEDIA_HKDF_INFO_OVERRIDES`.
            pub fn hkdf_info(self)->String {
                if let Some(info)=self.hkdf_info_override() { return info.into(); }
                format!("WhatsApp {} Keys",match self {$(Self::$variant=>$label,)*})
            }
            pub fn upload_path(self)->Option<&'static str> {match self {$(Self::$variant=>$path,)*}}
        }
        impl std::str::FromStr for MediaType {
            type Err=Error;
            fn from_str(value:&str)->Result<Self,Error>{match value {$($name=>Ok(Self::$variant),)*_=>Err(Error::Node("unknown media type"))}}
        }
    }
}
media_types! {
    Audio,"audio","Audio",Some("/mms/audio");
    Document,"document","Document",Some("/mms/document");
    Gif,"gif","Video",None;
    Image,"image","Image",Some("/mms/image");
    ProfilePicture,"ppic","",None;
    Product,"product","Image",None;
    Ptt,"ptt","Audio",None;
    Sticker,"sticker","Image",Some("/mms/image");
    Video,"video","Video",Some("/mms/video");
    DocumentThumbnail,"thumbnail-document","Document Thumbnail",None;
    ImageThumbnail,"thumbnail-image","Image Thumbnail",None;
    VideoThumbnail,"thumbnail-video","Video Thumbnail",None;
    LinkThumbnail,"thumbnail-link","Link Thumbnail",Some("/mms/image");
    History,"md-msg-hist","History",Some("/mms/md-app-state");
    AppState,"md-app-state","App State",Some("");
    CatalogImage,"product-catalog-image","",Some("/product/image");
    PaymentBackground,"payment-bg-image","Payment Background",None;
    VideoNote,"ptv","Video",None;
    BusinessCover,"biz-cover-photo","Image",Some("/pps/biz-cover-photo");
    // Upstream 7.2.4 (#3180): a sticker pack's ZIP, and its thumbnail, which
    // shares the pack's media key with its own HKDF info.
    StickerPack,"sticker-pack","Sticker Pack",Some("/mms/sticker-pack");
    StickerPackThumbnail,"thumbnail-sticker-pack","Sticker Pack Thumbnail",Some("/mms/thumbnail-sticker-pack");
    // Upstream 7.2.0 (#3033, f533db7b): a group message history bundle.
    GroupHistory,"group-history","Group History",Some("/mms/group-history");
}
impl MediaType {
    /// Upstream's `MEDIA_HKDF_INFO_OVERRIDES` (WA Web's
    /// WAWebCryptoMediaTypeInfo): the whole HKDF info, not `WhatsApp … Keys`.
    fn hkdf_info_override(self) -> Option<&'static str> {
        match self {
            Self::GroupHistory => Some("Group History"),
            _ => None,
        }
    }
}
#[derive(Clone)]
pub struct Keys {
    pub iv: [u8; 16],
    cipher: Zeroizing<[u8; 32]>,
    mac: Zeroizing<[u8; 32]>,
}
impl std::fmt::Debug for Keys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Keys").finish_non_exhaustive()
    }
}
impl Keys {
    pub fn derive_base64(value: &str, kind: MediaType) -> Result<Self, Error> {
        if value.is_empty() {
            return Err(Error::Input("Cannot derive from empty media key"));
        }
        let text = value.replacen("data:;base64,", "", 1);
        let key = Zeroizing::new(decode_base64(&text)?);
        Self::derive(&key, kind)
    }
    /// Empty byte keys are accepted, as with upstream Buffer.alloc(0).
    pub fn derive(media_key: &[u8], kind: MediaType) -> Result<Self, Error> {
        let expanded = Zeroizing::new(crypto::hkdf(
            media_key,
            112,
            None,
            kind.hkdf_info().as_bytes(),
        )?);
        Ok(Self {
            iv: expanded[..16].try_into().unwrap(),
            cipher: Zeroizing::new(expanded[16..48].try_into().unwrap()),
            mac: Zeroizing::new(expanded[48..80].try_into().unwrap()),
        })
    }
    pub fn cipher_key(&self) -> &[u8; 32] {
        &self.cipher
    }
    pub fn mac_key(&self) -> &[u8; 32] {
        &self.mac
    }
}
/// encodeURIComponent, preserving only JavaScript's unescaped ASCII set.
pub fn encode_component(value: &str) -> String {
    let mut output = String::new();
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
            output.push(char::from(b));
        } else {
            output.push_str(&format!("%{b:02X}"));
        }
    }
    output
}
pub fn upload_token(base64: &str) -> String {
    encode_component(
        base64
            .replace('+', "-")
            .replace('/', "_")
            .trim_end_matches('='),
    )
}
pub const DEFAULT_MEDIA_HOST: &str = "mmg.whatsapp.net";
const PLACEHOLDER_MEDIA_HOST: &str = "a.whatsapp.net";
pub fn direct_path_url(path: &str, host: Option<&str>) -> String {
    format!("https://{}{}", host.unwrap_or(DEFAULT_MEDIA_HOST), path)
}
const MEDIA_HOST_DOMAIN: &str = "whatsapp.net";
/// Whether a host may serve WhatsApp media: only WhatsApp's own domain, as upstream.
pub fn is_whatsapp_media_host(host: &str) -> bool {
    let host = host.to_ascii_lowercase();
    host != PLACEHOLDER_MEDIA_HOST && host.ends_with(&format!(".{MEDIA_HOST_DOMAIN}"))
}
/// A URL's host with its port, as `URL.host`.
fn host_with_port(url: &url::Url) -> String {
    let host = url.host_str().unwrap_or("");
    match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    }
}
/// Upstream's getUrlFromDirectPath (7.0.2): the direct path comes from the
/// sender, so it must be a path and may not change the host the request goes to.
pub(crate) fn checked_direct_path_url(path: &str, host: Option<&str>) -> Result<String, Error> {
    if !path.starts_with('/') || path.starts_with("//") {
        return Err(Error::InvalidUrl("Invalid media directPath"));
    }
    let url = direct_path_url(path, host);
    let host = host.unwrap_or(DEFAULT_MEDIA_HOST);
    let (Ok(parsed), Ok(expected)) = (
        url::Url::parse(&url),
        url::Url::parse(&format!("https://{host}")),
    ) else {
        return Err(Error::InvalidUrl("Invalid media URL"));
    };
    if parsed.scheme() != "https" || host_with_port(&parsed) != host_with_port(&expected) {
        return Err(Error::InvalidUrl("Invalid media URL"));
    }
    Ok(url)
}
/// Upstream's `getUrlFromDirectPath`: the URL of a direct path on `host`
/// (`mmg.whatsapp.net` when `None`), refused with 400 when the path is not a
/// path or would change the host.
pub fn url_from_direct_path(path: &str, host: Option<&str>) -> Result<String, Error> {
    checked_direct_path_url(path, host)
}
/// Upstream's parseTrustedMediaUrl (7.0.2): a message's URL counts only on an
/// https URL without a port or credentials, on a WhatsApp media host or on
/// the host the caller passed explicitly.
fn trusted_media_url(url: Option<&str>, trusted_host: Option<&str>) -> Option<url::Url> {
    let parsed = url::Url::parse(url.filter(|u| !u.is_empty())?).ok()?;
    let host = host_with_port(&parsed);
    (parsed.scheme() == "https"
        && parsed.port().is_none()
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && (is_whatsapp_media_host(parsed.host_str().unwrap_or(""))
            || Some(host.as_str()) == trusted_host))
        .then_some(parsed)
}
/// The URL to download a message's media from, as upstream's
/// downloadContentFromMessage (7.0.2): host is the explicit one, then a trusted
/// URL's, then the default; the message's own `url` is used only when trusted.
pub fn download_url(
    direct_path: Option<&str>,
    original_url: Option<&str>,
    host: Option<&str>,
) -> Result<String, Error> {
    let trusted = trusted_media_url(original_url, host);
    if let Some(path) = direct_path.filter(|s| !s.is_empty()) {
        let trusted_host = trusted.as_ref().map(host_with_port);
        return checked_direct_path_url(path, host.or(trusted_host.as_deref()));
    }
    if original_url.is_some_and(|u| !u.is_empty()) {
        return trusted.map(|url| url.to_string()).ok_or(Error::InvalidUrl(
            "Media URL is not on a WhatsApp media host",
        ));
    }
    Err(Error::Url)
}

pub(crate) fn decode_base64(value: &str) -> Result<Vec<u8>, Error> {
    use base64::{
        Engine, alphabet,
        engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
    };
    let mut text: String = value
        .split('=')
        .next()
        .unwrap_or_default()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '-' | '_'))
        .collect();
    text = text.replace('-', "+").replace('_', "/");
    if text.len() % 4 == 1 {
        text.pop();
    }
    GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_decode_padding_mode(DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true),
    )
    .decode(text)
    .map_err(|_| Error::Input("invalid base64"))
}
