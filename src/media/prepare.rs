use super::{
    EncryptedFile, Error, HttpClient, MediaField, MediaType, UploadOptions, UploadResponse,
};
use crate::{
    messages::generation::{Color, color_argb},
    proto,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{StreamExt, future::BoxFuture};
use prost::Message as _;
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Write},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio_util::io::{StreamReader, SyncIoBridge};

#[derive(Clone)]
pub struct MediaReader(Arc<Mutex<Option<Box<dyn Read + Send>>>>);
impl MediaReader {
    pub fn new(reader: impl Read + Send + 'static) -> Self {
        Self(Arc::new(Mutex::new(Some(Box::new(reader)))))
    }
}
impl std::fmt::Debug for MediaReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MediaReader").finish_non_exhaustive()
    }
}
#[derive(Debug, Clone)]
pub enum Input {
    Bytes(Arc<[u8]>),
    File(PathBuf),
    Url(String),
    Reader(MediaReader),
}
impl Input {
    pub fn bytes(bytes: impl Into<Arc<[u8]>>) -> Self {
        Self::Bytes(bytes.into())
    }
    pub(super) async fn open(
        &self,
        http: &HttpClient,
        options: &PrepareOptions,
    ) -> Result<Box<dyn Read + Send>, Error> {
        Ok(match self {
            Self::Bytes(b) => Box::new(std::io::Cursor::new(b.clone())),
            Self::File(path) => Box::new(tokio::fs::File::open(path).await?.into_std().await),
            Self::Reader(reader) => reader
                .0
                .lock()
                .map_err(|_| Error::Input("media reader poisoned"))?
                .take()
                .ok_or(Error::Input("media reader already consumed"))?,
            Self::Url(url) if url.starts_with("data:") => {
                Box::new(std::io::Cursor::new(super::decode_base64(
                    url.split(',')
                        .nth(1)
                        .ok_or(Error::Input("invalid data URI"))?,
                )?))
            }
            Self::Url(url) if url.starts_with("http://") || url.starts_with("https://") => {
                let response = http.get(url, options.upload.headers.clone()).await?;
                Box::new(SyncIoBridge::new(StreamReader::new(
                    response
                        .bytes_stream()
                        .map(|r| r.map_err(std::io::Error::other)),
                )))
            }
            Self::Url(path) => Box::new(tokio::fs::File::open(path).await?.into_std().await),
        })
    }
}
#[derive(Debug, Clone)]
pub enum Payload {
    Image(Box<proto::message::ImageMessage>),
    Video(Box<proto::message::VideoMessage>),
    Audio(Box<proto::message::AudioMessage>),
    Document(Box<proto::message::DocumentMessage>),
    Sticker(Box<proto::message::StickerMessage>),
}
macro_rules! each_payload {
    ($self:expr,$value:ident,$body:expr) => {
        match $self {
            Payload::Image($value) => $body,
            Payload::Video($value) => $body,
            Payload::Audio($value) => $body,
            Payload::Document($value) => $body,
            Payload::Sticker($value) => $body,
        }
    };
}
impl Payload {
    pub fn kind(&self) -> MediaType {
        match self {
            Self::Image(_) => MediaType::Image,
            Self::Video(_) => MediaType::Video,
            Self::Audio(_) => MediaType::Audio,
            Self::Document(_) => MediaType::Document,
            Self::Sticker(_) => MediaType::Sticker,
        }
    }
    fn defaults(&mut self) {
        let mime = match self.kind() {
            MediaType::Image => "image/jpeg",
            MediaType::Video => "video/mp4",
            MediaType::Audio => "audio/ogg; codecs=opus",
            MediaType::Document => "application/pdf",
            _ => "image/webp",
        };
        each_payload!(self, p, {
            if p.mimetype.as_ref().is_none_or(|s| s.is_empty()) {
                p.mimetype = Some(mime.into());
            }
        });
        if let Self::Document(d) = self
            && d.file_name.as_ref().is_none_or(|s| s.is_empty())
        {
            d.file_name = Some("file".into());
        }
    }
    fn message(self, video_note: bool) -> proto::Message {
        let mut message = proto::Message::default();
        match self {
            Self::Image(p) => message.image_message = Some(p),
            Self::Video(p) => {
                if video_note {
                    message.ptv_message = Some(p)
                } else {
                    message.video_message = Some(p)
                }
            }
            Self::Audio(p) => message.audio_message = Some(p),
            Self::Document(p) => message.document_message = Some(p),
            Self::Sticker(p) => message.sticker_message = Some(p),
        }
        message
    }
}
#[derive(Debug, Clone)]
pub struct Request {
    pub input: Input,
    pub payload: Payload,
    pub video_note: bool,
}
#[derive(Debug, Clone, Default)]
pub struct PrepareOptions {
    pub uploader: Option<UploadFunction>,
    pub destination: Option<String>,
    pub media_type_override: Option<MediaType>,
    pub upload: UploadOptions,
    pub cache: bool,
    /// Store for prepared URL media; when set it is used instead of the cache hooks,
    /// whether or not `cache` is on.
    pub media_cache: Option<crate::cache::Cache<Vec<u8>>>,
    /// Largest body accepted when the input is fetched over HTTP; larger
    /// downloads fail while encrypting.
    pub max_content_length: Option<u64>,
    /// Explicit null/empty-list fields, overriding template values.
    /// Invalid fields fail before input, upload or cache hooks run.
    pub clear_fields: Vec<MediaField>,
    pub background_color: Option<Color>,
    /// Compute the streaming sidecar of video and audio while encrypting,
    /// as upstream 7.3.0 does (1317da6d), and drop the one the caller set
    /// (with a clear of it): a sidecar only matches the encryption it came
    /// from. A cached upload keeps its own. Off by default here, for callers
    /// of the media functions; the socket's sends always set it, as upstream
    /// always computes the sidecar.
    pub streaming_sidecar: bool,
    /// The media goes out view once (upstream master #3327): no thumbnail
    /// is sent, not even one the caller set, none is computed, and the
    /// upload is cached apart from the same file sent normally.
    pub view_once: bool,
}
pub trait MediaUploader: Send + Sync {
    fn upload_media<'a>(
        &'a self,
        path: PathBuf,
        kind: MediaType,
        hash: String,
        options: UploadOptions,
    ) -> BoxFuture<'a, Result<UploadResponse, Error>>;
}
#[derive(Clone)]
pub struct UploadFunction(Arc<dyn MediaUploader>);
impl UploadFunction {
    pub fn new(uploader: impl MediaUploader + 'static) -> Self {
        Self(Arc::new(uploader))
    }
    pub fn get(&self) -> &dyn MediaUploader {
        self.0.as_ref()
    }
}
impl std::fmt::Debug for UploadFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UploadFunction").finish_non_exhaustive()
    }
}
#[derive(Debug, Default, Clone)]
pub struct Thumbnail {
    pub jpeg: Option<Vec<u8>>,
    pub dimensions: Option<(u32, u32)>,
}
pub trait PrepareHooks: Send + Sync {
    fn thumbnail(&self, path: PathBuf, kind: MediaType) -> BoxFuture<'_, Result<Thumbnail, Error>> {
        Box::pin(async move {
            super::MediaProcessors::default()
                .thumbnail(path, kind)
                .await
        })
    }
    fn duration(&self, path: PathBuf) -> BoxFuture<'_, Result<Option<u32>, Error>> {
        Box::pin(async move { super::MediaProcessors::default().duration(path).await })
    }
    /// The mimetype of an audio file, read from its headers (upstream 7.3.0);
    /// `None` when WhatsApp has none for its format.
    fn audio_mimetype(&self, path: PathBuf) -> BoxFuture<'_, Result<Option<String>, Error>> {
        Box::pin(async move { super::MediaProcessors::default().audio_mimetype(path).await })
    }
    /// The duration and size of a video, for the ones the caller left out.
    fn video_metadata(
        &self,
        path: PathBuf,
    ) -> BoxFuture<'_, Result<Option<super::VideoMetadata>, Error>> {
        Box::pin(async move { super::MediaProcessors::default().video_metadata(path).await })
    }
    /// Whether a sticker is animated, when the caller did not say.
    fn animated_sticker(&self, path: PathBuf) -> BoxFuture<'_, Result<bool, Error>> {
        Box::pin(async move {
            super::MediaProcessors::default()
                .animated_sticker(path)
                .await
        })
    }
    fn waveform(&self, path: Option<PathBuf>) -> BoxFuture<'_, Result<Option<Vec<u8>>, Error>> {
        Box::pin(async move { super::MediaProcessors::default().waveform(path).await })
    }
    /// A sticker of a pack that is not WebP, as a WebP (upstream 7.3.1 with
    /// sharp; [`super::sticker_pack_webp`] by default: 512x512, lossless,
    /// first frame).
    fn sticker_pack_webp(
        &self,
        image: Vec<u8>,
        index: usize,
    ) -> BoxFuture<'_, Result<Vec<u8>, Error>> {
        Box::pin(async move {
            tokio::task::spawn_blocking(move || super::sticker_pack_webp(&image, index))
                .await
                .map_err(|_| Error::Task)?
        })
    }
    /// A sticker pack's cover as its tray icon ([`super::sticker_pack_tray_icon`]
    /// by default: 252x252 PNG).
    fn sticker_pack_tray_icon(&self, cover: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, Error>> {
        Box::pin(async move {
            tokio::task::spawn_blocking(move || super::sticker_pack_tray_icon(&cover))
                .await
                .map_err(|_| Error::Task)?
        })
    }
    /// A sticker pack's preview from its first sticker, or its first four
    /// when it has that many ([`super::sticker_pack_preview`] by default); a
    /// failure only leaves the preview out.
    fn sticker_pack_preview(
        &self,
        stickers: Vec<Vec<u8>>,
    ) -> BoxFuture<'_, Result<Option<Vec<u8>>, Error>> {
        Box::pin(async move {
            tokio::task::spawn_blocking(move || super::sticker_pack_preview(&stickers))
                .await
                .map_err(|_| Error::Task)?
        })
    }
    /// The ID of a sticker pack sent without one: a random UUID.
    fn sticker_pack_id(&self) -> Result<String, Error> {
        super::random_uuid()
    }
    fn cache_get(&self, _key: String) -> BoxFuture<'_, Result<Option<Vec<u8>>, Error>> {
        Box::pin(async { Ok(None) })
    }
    fn cache_set(&self, _key: String, _value: Vec<u8>) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
    fn now_ms(&self) -> Result<i64, Error> {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Range)?
            .as_millis()
            .try_into()
            .map_err(|_| Error::Range)
    }
    fn media_key(&self) -> Result<[u8; 32], Error> {
        let mut key = [0; 32];
        getrandom::fill(&mut key).map_err(|_| crate::crypto::Error::Random)?;
        Ok(key)
    }
}
#[derive(Debug, Default)]
pub struct DefaultPrepareHooks;
impl PrepareHooks for DefaultPrepareHooks {}
#[derive(Clone)]
pub struct PreparationHooks(Arc<dyn PrepareHooks>);
impl PreparationHooks {
    pub fn new(hooks: impl PrepareHooks + 'static) -> Self {
        Self(Arc::new(hooks))
    }
    pub fn get(&self) -> &dyn PrepareHooks {
        self.0.as_ref()
    }
}
impl Default for PreparationHooks {
    fn default() -> Self {
        Self::new(DefaultPrepareHooks)
    }
}
impl std::fmt::Debug for PreparationHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparationHooks").finish_non_exhaustive()
    }
}

// Fails a remote download once it exceeds the configured size.
struct Limited {
    input: Box<dyn Read + Send>,
    remaining: u64,
}
impl Read for Limited {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let read = self.input.read(buffer)?;
        self.remaining = self.remaining.checked_sub(read as u64).ok_or_else(|| {
            std::io::Error::other("content length exceeded when encrypting \"remote\"")
        })?;
        Ok(read)
    }
}
struct RawFile {
    file: tempfile::NamedTempFile,
    hash: [u8; 32],
    length: u64,
}
impl RawFile {
    fn copy(mut input: Box<dyn Read + Send>) -> Result<Self, Error> {
        let mut file = tempfile::NamedTempFile::new()?;
        let mut hash = Sha256::new();
        let mut length = 0u64;
        let mut buffer = zeroize::Zeroizing::new(vec![0; 64 * 1024]);
        loop {
            let n = match input.read(&mut buffer) {
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                r => r?,
            };
            if n == 0 {
                break;
            }
            length = length.checked_add(n as u64).ok_or(Error::Range)?;
            hash.update(&buffer[..n]);
            file.write_all(&buffer[..n])?;
        }
        file.flush()?;
        Ok(Self {
            file,
            hash: hash.finalize().into(),
            length,
        })
    }
}
/// Hash an input and upload it unencrypted, as catalog images and cover photos are.
/// The upload is addressed by the base64 SHA-256 of the content.
pub async fn upload_raw(
    input: &Input,
    kind: MediaType,
    http: &HttpClient,
    uploader: &dyn MediaUploader,
    options: &PrepareOptions,
) -> Result<UploadResponse, Error> {
    let reader = input.open(http, options).await?;
    let file = tokio::task::spawn_blocking(move || RawFile::copy(reader))
        .await
        .map_err(|_| Error::Task)??;
    uploader
        .upload_media(
            file.file.path().to_owned(),
            kind,
            STANDARD.encode(file.hash),
            options.upload.clone(),
        )
        .await
}
enum File {
    Raw(RawFile),
    Encrypted(EncryptedFile),
}
impl File {
    fn path(&self) -> PathBuf {
        match self {
            Self::Raw(f) => f.file.path(),
            Self::Encrypted(f) => f.encrypted.path(),
        }
        .to_owned()
    }
    fn original(&self) -> Option<PathBuf> {
        match self {
            // Channel media is sent unencrypted: the uploaded file is the original.
            Self::Raw(_) => Some(self.path()),
            Self::Encrypted(f) => f.original.as_ref().map(|f| f.path().to_owned()),
        }
    }
    fn plain_hash(&self) -> [u8; 32] {
        match self {
            Self::Raw(f) => f.hash,
            Self::Encrypted(f) => f.metadata.file_sha256,
        }
    }
    fn upload_hash(&self) -> [u8; 32] {
        match self {
            Self::Raw(f) => f.hash,
            Self::Encrypted(f) => f.metadata.file_enc_sha256,
        }
    }
    fn length(&self) -> u64 {
        match self {
            Self::Raw(f) => f.length,
            Self::Encrypted(f) => f.metadata.file_length,
        }
    }
}
/// What the receiving client needs to show the media and the caller left out.
#[derive(Debug, Default)]
struct Wanted {
    /// The audio type, for audio sent without one that isn't a voice note.
    mimetype: bool,
    thumbnail: bool,
    duration: bool,
    video: bool,
    waveform: bool,
    animation: bool,
}
impl Wanted {
    fn new(payload: &Payload, clear: &[MediaField], view_once: bool) -> Self {
        // An explicit null counts as set.
        let open = |field| !clear.contains(&field);
        match payload {
            // A view-once thumbnail is dropped, so generating one is only
            // worth it for an image's dimensions (upstream #3327).
            Payload::Image(p) if view_once => Self {
                thumbnail: p.width.is_none() && open(MediaField::Width)
                    || p.height.is_none() && open(MediaField::Height),
                ..Default::default()
            },
            Payload::Image(p) => Self {
                thumbnail: p.jpeg_thumbnail.is_none() && open(MediaField::JpegThumbnail),
                ..Default::default()
            },
            // Dimensions are only read as a pair, so one caller dimension
            // with a duration needs nothing from the file (upstream #3327).
            Payload::Video(p) => Self {
                thumbnail: !view_once
                    && p.jpeg_thumbnail.is_none()
                    && open(MediaField::JpegThumbnail),
                video: p.seconds.is_none() && open(MediaField::Seconds)
                    || p.width.is_none()
                        && open(MediaField::Width)
                        && p.height.is_none()
                        && open(MediaField::Height),
                ..Default::default()
            },
            Payload::Audio(p) => Self {
                duration: p.seconds.is_none() && open(MediaField::Seconds),
                waveform: p.ptt == Some(true) && p.waveform.is_none() && open(MediaField::Waveform),
                ..Default::default()
            },
            Payload::Sticker(p) => Self {
                animation: p.is_animated.is_none() && open(MediaField::IsAnimated),
                ..Default::default()
            },
            Payload::Document(_) => Self::default(),
        }
    }
    /// Whether any of it is read from the unencrypted file.
    fn original(&self) -> bool {
        self.mimetype
            || self.thumbnail
            || self.duration
            || self.video
            || self.waveform
            || self.animation
    }
}
async fn enrich(
    payload: &mut Payload,
    wanted: Wanted,
    path: Option<PathBuf>,
    options: &PrepareOptions,
    hooks: &dyn PrepareHooks,
) -> Result<(), Error> {
    let original = || path.clone().ok_or(Error::Input("missing original"));
    // On its own, so a failure doesn't cost the rest as well (upstream 7.3.0, 9b44f050).
    if wanted.mimetype
        && let Payload::Audio(p) = payload
    {
        match hooks.audio_mimetype(original()?).await {
            Ok(Some(mimetype)) => p.mimetype = Some(mimetype),
            Ok(None) => {}
            Err(error) => tracing::warn!(?error, "failed to read audio mimetype"),
        }
        tracing::debug!(mimetype = ?p.mimetype, "read audio mimetype");
    }
    if wanted.thumbnail {
        let thumbnail = hooks.thumbnail(original()?, payload.kind()).await?;
        let (jpeg, width, height) = match payload {
            Payload::Image(p) => (&mut p.jpeg_thumbnail, &mut p.width, &mut p.height),
            Payload::Video(p) => (&mut p.jpeg_thumbnail, &mut p.width, &mut p.height),
            _ => return Ok(()),
        };
        if !options.view_once {
            *jpeg = thumbnail.jpeg;
        }
        if let Some((w, h)) = thumbnail.dimensions {
            width.get_or_insert(w);
            height.get_or_insert(h);
        }
    }
    match payload {
        Payload::Audio(p) => {
            if wanted.duration {
                p.seconds = hooks.duration(original()?).await?;
            }
            if wanted.waveform {
                p.waveform = hooks.waveform(path).await?;
            }
        }
        Payload::Video(p) if wanted.video => {
            if let Some(metadata) = hooks.video_metadata(original()?).await? {
                p.seconds = p.seconds.or(metadata.seconds);
                // The caller's dimensions stay together rather than mix with the file's.
                let given = |field| options.clear_fields.contains(&field);
                if p.width.is_none()
                    && p.height.is_none()
                    && !given(MediaField::Width)
                    && !given(MediaField::Height)
                    && let Some((width, height)) = metadata.size
                {
                    p.width = Some(width);
                    p.height = Some(height);
                }
            }
        }
        Payload::Sticker(p) if wanted.animation => {
            p.is_animated = Some(hooks.animated_sticker(original()?).await?);
        }
        _ => {}
    }
    Ok(())
}
/// Prepare an uploaded payload, including newsletter plaintext and URL-cache behavior.
pub async fn prepare(
    request: &Request,
    options: &PrepareOptions,
    http: &HttpClient,
    uploader: &dyn MediaUploader,
    hooks: &dyn PrepareHooks,
) -> Result<proto::Message, Error> {
    let mut payload = request.payload.clone();
    super::fields::clear(&mut payload, &options.clear_fields)?;
    // Upstream deletes the caller's sidecar before the cache is read.
    let mut sidecar_clears = std::borrow::Cow::Borrowed(options.clear_fields.as_slice());
    if options.streaming_sidecar {
        match &mut payload {
            Payload::Video(p) => p.streaming_sidecar = None,
            Payload::Audio(p) => p.streaming_sidecar = None,
            _ => {}
        }
        sidecar_clears
            .to_mut()
            .retain(|f| *f != MediaField::StreamingSidecar);
    }
    // A voice note always goes out as Ogg Opus; other audio sent without a type
    // gets the type of the file (upstream 7.3.0).
    let detect_mimetype = matches!(&payload, Payload::Audio(p)
        if p.mimetype.as_deref().is_none_or(str::is_empty) && p.ptt != Some(true));
    payload.defaults();
    // Set before the cache is read: the color belongs to this send, not to the
    // uploaded file (upstream 7.3.0, 766fc6ff).
    if let Payload::Audio(p) = &mut payload
        && p.ptt == Some(true)
        && let Some(color) = options.background_color.as_ref().filter(|c| match c {
            Color::Hex(s) => !s.is_empty(),
            Color::Number(_) => true,
        })
    {
        p.background_argb = color_argb(color);
    }
    let view_once = options.view_once;
    if view_once {
        // WA Web sends no thumbnail with view-once media; one would preview
        // the content before the recipient opens it (upstream #3327).
        strip_thumbnail(&mut payload);
        // Upstream spreads the caller's content, `viewOnce` included, into
        // the media message (`...uploadData`), so the inner image, video,
        // audio or video note says so too. Set before the cache is read,
        // so a hit gets it through the overlay.
        match &mut payload {
            Payload::Image(p) => p.view_once = Some(true),
            Payload::Video(p) => p.view_once = Some(true),
            Payload::Audio(p) => p.view_once = Some(true),
            _ => {}
        }
    }
    let kind = payload.kind();
    let raw = options
        .destination
        .as_deref()
        .is_some_and(|jid| jid.ends_with("@newsletter"));
    // Upstream 7.1.1: the cache holds encrypted chat media, and cannot carry
    // a channel upload's handle.
    let channel = raw && options.upload.newsletter;
    let cache_key = if (options.cache || options.media_cache.is_some()) && !channel {
        match &request.input {
            // Kept apart, as an entry of the other kind can hold a type the caller set.
            Input::Url(url) if !url.is_empty() => Some(format!(
                "{}{}:{url}",
                if detect_mimetype {
                    "audio-detected"
                } else {
                    kind.as_str()
                },
                if view_once { "-viewonce" } else { "" }
            )),
            _ => None,
        }
    } else {
        None
    };
    // The cache is an optimisation: a broken store or entry must not fail the
    // send, and the key can carry a signed URL, so it is never logged
    // (upstream #3327).
    let cached = match &cache_key {
        Some(key) => match &options.media_cache {
            Some(store) => store.get(key).await,
            None => hooks.cache_get(key.clone()).await.unwrap_or_else(|error| {
                tracing::warn!(%error, "failed to read media cache");
                None
            }),
        },
        None => None,
    };
    let cached = match cached.map(|bytes| proto::Message::decode(bytes.as_slice())) {
        Some(Ok(message)) => Some(message),
        Some(Err(error)) => {
            tracing::warn!(%error, "media cache entry is unreadable, re-uploading");
            None
        }
        None => None,
    };
    let cached = match cached {
        Some(message) if usable(&message, kind, hooks.now_ms()?.div_euclid(1000)) => Some(message),
        Some(_) => {
            tracing::debug!("media cache entry expired, re-uploading");
            None
        }
        None => None,
    };
    if let Some(mut message) = cached {
        tracing::debug!("got media cache hit");
        if view_once {
            strip_message_thumbnail(&mut message);
        }
        // The cached copy may carry the color of the send that uploaded it.
        if let Some(audio) = message.audio_message.as_mut() {
            audio.background_argb = None;
        }
        // The cached message has the type read from the file.
        let mut clears = sidecar_clears;
        if detect_mimetype && let Payload::Audio(p) = &mut payload {
            p.mimetype = None;
            clears.to_mut().retain(|f| *f != MediaField::Mimetype);
        }
        super::overlay::apply(&mut message, &payload, &clears)?;
        return Ok(message);
    }
    let wanted = Wanted {
        mimetype: detect_mimetype,
        ..Wanted::new(&payload, &options.clear_fields, view_once)
    };
    let save_original = wanted.original();
    let input = request.input.open(http, options).await?;
    let remote = matches!(&request.input, Input::Url(url) if url.starts_with("http://") || url.starts_with("https://"));
    let input: Box<dyn Read + Send> = match options.max_content_length {
        Some(limit) if remote && limit != 0 => Box::new(Limited {
            input,
            remaining: limit,
        }),
        _ => input,
    };
    let cipher_kind = options.media_type_override.unwrap_or(kind);
    let file = if raw {
        tracing::info!("Preparing raw media for newsletter");
        tokio::task::spawn_blocking(move || RawFile::copy(input).map(File::Raw))
            .await
            .map_err(|_| Error::Task)??
    } else {
        let key = hooks.media_key()?;
        let sidecar = options.streaming_sidecar;
        tokio::task::spawn_blocking(move || {
            if sidecar {
                EncryptedFile::encrypt_with_sidecar(input, cipher_kind, key, save_original)
            } else {
                EncryptedFile::encrypt_with(input, cipher_kind, key, save_original)
            }
            .map(File::Encrypted)
        })
        .await
        .map_err(|_| Error::Task)??
    };
    // Channel video notes, GIFs and voice notes have upload paths of their own.
    let upload_kind = match &payload {
        Payload::Video(_) if channel && request.video_note => MediaType::VideoNote,
        Payload::Video(p) if channel && p.gif_playback == Some(true) => MediaType::Gif,
        Payload::Audio(p) if channel && p.ptt == Some(true) => MediaType::Ptt,
        _ => kind,
    };
    let upload = uploader.upload_media(
        file.path(),
        upload_kind,
        STANDARD.encode(file.upload_hash()),
        options.upload.clone(),
    );
    // The upload's failure waits for the metadata, which reads the same files.
    let (response, extra) = tokio::join!(
        upload,
        enrich(&mut payload, wanted, file.original(), options, hooks)
    );
    if let Err(error) = extra {
        tracing::warn!(?error, "failed to obtain extra info");
    }
    let response = response?;
    let timestamp = if matches!(&file, File::Encrypted(_)) {
        Some(hooks.now_ms()?.div_euclid(1000))
    } else {
        None
    };
    each_payload!(&mut payload, p, {
        if p.url.is_none() && !options.clear_fields.contains(&MediaField::Url) {
            p.url = response.url.clone();
        }
        if p.direct_path.is_none() && !options.clear_fields.contains(&MediaField::DirectPath) {
            p.direct_path = response.direct_path.clone();
        }
        if p.file_sha256.is_none() && !options.clear_fields.contains(&MediaField::FileSha256) {
            p.file_sha256 = Some(file.plain_hash().to_vec());
        }
        if p.file_length.is_none() && !options.clear_fields.contains(&MediaField::FileLength) {
            p.file_length = Some(file.length());
        }
        if let File::Encrypted(f) = &file {
            if p.media_key.is_none() && !options.clear_fields.contains(&MediaField::MediaKey) {
                p.media_key = Some(f.media_key.to_vec());
            }
            if p.file_enc_sha256.is_none()
                && !options.clear_fields.contains(&MediaField::FileEncSha256)
            {
                p.file_enc_sha256 = Some(f.metadata.file_enc_sha256.to_vec());
            }
            if p.media_key_timestamp.is_none()
                && !options
                    .clear_fields
                    .contains(&MediaField::MediaKeyTimestamp)
            {
                p.media_key_timestamp = timestamp;
            }
        }
    });
    if let File::Encrypted(f) = &file
        && let Some(sidecar) = &f.metadata.streaming_sidecar
    {
        match &mut payload {
            Payload::Video(p) => p.streaming_sidecar = Some(sidecar.clone()),
            Payload::Audio(p) => p.streaming_sidecar = Some(sidecar.clone()),
            _ => {}
        }
    }
    // The thumbnail the server made for a channel image or video (upstream
    // 7.2.1, #3069), which channel previews load.
    if channel
        && !view_once
        && let Some(info) = &response.thumbnail_info
        && let (Some(path), Some(sha256)) = (
            info.thumbnail_direct_path
                .as_ref()
                .filter(|s| !s.is_empty()),
            info.thumbnail_sha256.as_ref(),
        )
    {
        let sha256 = STANDARD.decode(sha256).unwrap_or_default();
        let fields = match &mut payload {
            Payload::Image(p) => Some((&mut p.thumbnail_direct_path, &mut p.thumbnail_sha256)),
            Payload::Video(p) => Some((&mut p.thumbnail_direct_path, &mut p.thumbnail_sha256)),
            Payload::Document(p) => Some((&mut p.thumbnail_direct_path, &mut p.thumbnail_sha256)),
            _ => None,
        };
        if let Some((thumb_path, thumb_sha)) = fields {
            thumb_path.get_or_insert_with(|| path.clone());
            thumb_sha.get_or_insert(sha256);
        }
    }
    if raw && let Payload::Sticker(p) = &mut payload {
        p.sticker_sent_ts = Some(hooks.now_ms()?);
    }
    let message = payload.message(request.video_note);
    if let Some(key) = cache_key {
        tracing::debug!("set cache");
        match &options.media_cache {
            Some(store) => store.set(&key, message.encode_to_vec()).await,
            // The upload already succeeded; failing to cache it must not
            // fail the send (upstream #3327).
            None => {
                if let Err(error) = hooks.cache_set(key, message.encode_to_vec()).await {
                    tracing::warn!(%error, "failed to write media cache");
                }
            }
        }
    }
    Ok(message)
}
/// WA Web only reuses an upload while its media key is at most two days old
/// and it has a direct path; past that the path may already be gone
/// (upstream #3327). `now` is in seconds.
fn usable(message: &proto::Message, kind: MediaType, now: i64) -> bool {
    let media = |direct_path: &Option<String>, timestamp: Option<i64>| {
        let timestamp = timestamp.unwrap_or(0);
        let age = now - timestamp;
        direct_path.as_ref().is_some_and(|p| !p.is_empty())
            && timestamp > 0
            && (0..=2 * 24 * 60 * 60).contains(&age)
    };
    // As upstream: a video note is cached as `ptvMessage`, anything else
    // under the request's own type; an entry of another type is a miss.
    if let Some(p) = &message.ptv_message {
        return media(&p.direct_path, p.media_key_timestamp);
    }
    match kind {
        MediaType::Image => message
            .image_message
            .as_ref()
            .is_some_and(|p| media(&p.direct_path, p.media_key_timestamp)),
        MediaType::Video => message
            .video_message
            .as_ref()
            .is_some_and(|p| media(&p.direct_path, p.media_key_timestamp)),
        MediaType::Audio => message
            .audio_message
            .as_ref()
            .is_some_and(|p| media(&p.direct_path, p.media_key_timestamp)),
        MediaType::Document => message
            .document_message
            .as_ref()
            .is_some_and(|p| media(&p.direct_path, p.media_key_timestamp)),
        MediaType::Sticker => message
            .sticker_message
            .as_ref()
            .is_some_and(|p| media(&p.direct_path, p.media_key_timestamp)),
        _ => false,
    }
}
/// The thumbnail fields a view-once send leaves out (upstream #3327).
/// Images and videos have no thumbnail dimensions in the schema.
macro_rules! clear_thumbnail {
    ($p:expr) => {{
        $p.jpeg_thumbnail = None;
        $p.thumbnail_direct_path = None;
        $p.thumbnail_sha256 = None;
        $p.thumbnail_enc_sha256 = None;
    }};
}
fn clear_document_thumbnail(p: &mut proto::message::DocumentMessage) {
    clear_thumbnail!(p);
    p.thumbnail_width = None;
    p.thumbnail_height = None;
}
fn strip_thumbnail(payload: &mut Payload) {
    match payload {
        Payload::Image(p) => clear_thumbnail!(p),
        Payload::Video(p) => clear_thumbnail!(p),
        Payload::Document(p) => clear_document_thumbnail(p),
        Payload::Audio(_) | Payload::Sticker(_) => {}
    }
}
fn strip_message_thumbnail(message: &mut proto::Message) {
    if let Some(p) = message.image_message.as_mut() {
        clear_thumbnail!(p);
    }
    if let Some(p) = message.video_message.as_mut() {
        clear_thumbnail!(p);
    }
    if let Some(p) = message.ptv_message.as_mut() {
        clear_thumbnail!(p);
    }
    if let Some(p) = message.document_message.as_mut() {
        clear_document_thumbnail(p);
    }
}
