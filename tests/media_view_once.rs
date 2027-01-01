//! View-once media and the media cache (upstream master #3327,
//! `messages.viewonce-cache.test.ts`): view-once media goes without a
//! thumbnail, is cached apart, and a cache entry is reused for two days at
//! most; a broken cache never fails a send.
use baileys_rs::{
    media::*,
    messages::generation::{self, Content, ContentHooks, ContentOptions, Modifiers},
    proto,
};
use futures_util::future::BoxFuture;
use prost::Message as _;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};

const NOW_MS: i64 = 1_700_000_000_000;
const NOW: i64 = NOW_MS / 1000;
const TWO_DAYS: i64 = 2 * 24 * 60 * 60;

#[derive(Clone, Default)]
struct Hooks {
    calls: Arc<Mutex<Vec<&'static str>>>,
    cache: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    /// "get", "set", "unreadable": that part of the cache fails.
    broken: &'static str,
}
impl PrepareHooks for Hooks {
    fn thumbnail(
        &self,
        _path: PathBuf,
        _kind: MediaType,
    ) -> BoxFuture<'_, Result<Thumbnail, Error>> {
        self.calls.lock().unwrap().push("thumbnail");
        Box::pin(async {
            Ok(Thumbnail {
                jpeg: Some(vec![9, 8]),
                dimensions: Some((320, 200)),
            })
        })
    }
    fn video_metadata(
        &self,
        _path: PathBuf,
    ) -> BoxFuture<'_, Result<Option<VideoMetadata>, Error>> {
        self.calls.lock().unwrap().push("video");
        Box::pin(async {
            Ok(Some(VideoMetadata {
                seconds: Some(4),
                size: Some((640, 360)),
            }))
        })
    }
    fn now_ms(&self) -> Result<i64, Error> {
        Ok(NOW_MS)
    }
    fn media_key(&self) -> Result<[u8; 32], Error> {
        Ok([7; 32])
    }
    fn cache_get(&self, key: String) -> BoxFuture<'_, Result<Option<Vec<u8>>, Error>> {
        Box::pin(async move {
            match self.broken {
                "get" => Err(Error::Input("cache down")),
                "unreadable" => Ok(Some(vec![0xff, 0xff, 0xff])),
                _ => Ok(self.cache.lock().unwrap().get(&key).cloned()),
            }
        })
    }
    fn cache_set(&self, key: String, value: Vec<u8>) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            if self.broken == "set" {
                return Err(Error::Input("cache down"));
            }
            self.cache.lock().unwrap().insert(key, value);
            Ok(())
        })
    }
}

#[derive(Clone, Default)]
struct Uploader {
    uploads: Arc<Mutex<usize>>,
    thumbnail: bool,
}
impl MediaUploader for Uploader {
    fn upload_media<'a>(
        &'a self,
        _path: PathBuf,
        _kind: MediaType,
        _hash: String,
        _options: UploadOptions,
    ) -> BoxFuture<'a, Result<UploadResponse, Error>> {
        Box::pin(async move {
            *self.uploads.lock().unwrap() += 1;
            Ok(UploadResponse {
                url: Some("https://media.example/file".into()),
                direct_path: Some("/media/file".into()),
                thumbnail_info: self.thumbnail.then(|| ThumbnailInfo {
                    thumbnail_direct_path: Some("/server/thumb".into()),
                    thumbnail_sha256: Some("AAAA".into()),
                }),
                ..Default::default()
            })
        })
    }
}

fn file() -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), b"media bytes").unwrap();
    file
}
fn options(view_once: bool) -> PrepareOptions {
    PrepareOptions {
        cache: true,
        view_once,
        ..Default::default()
    }
}
async fn run(
    request: &Request,
    options: &PrepareOptions,
    hooks: &Hooks,
    uploader: &Uploader,
) -> proto::Message {
    let http = HttpClient::new().unwrap();
    prepare(request, options, &http, uploader, hooks)
        .await
        .unwrap()
}
fn url_request(file: &tempfile::NamedTempFile, payload: Payload) -> Request {
    Request {
        input: Input::Url(file.path().to_str().unwrap().into()),
        payload,
        video_note: false,
    }
}
fn bytes_request(payload: Payload) -> Request {
    Request {
        input: Input::bytes(b"media bytes".to_vec()),
        payload,
        video_note: false,
    }
}
fn caller_image_thumbnail() -> Payload {
    Payload::Image(Box::new(proto::message::ImageMessage {
        jpeg_thumbnail: Some(vec![1, 2, 3]),
        thumbnail_direct_path: Some("/caller/thumb".into()),
        thumbnail_sha256: Some(vec![4]),
        thumbnail_enc_sha256: Some(vec![5]),
        ..Default::default()
    }))
}

#[tokio::test]
async fn sends_no_thumbnail_with_a_view_once_image_but_keeps_its_dimensions() {
    let hooks = Hooks::default();
    let m = run(
        &bytes_request(Payload::Image(Box::default())),
        &options(true),
        &hooks,
        &Uploader::default(),
    )
    .await;
    let image = m.image_message.unwrap();
    assert_eq!(image.jpeg_thumbnail, None);
    assert_eq!((image.width, image.height), (Some(320), Some(200)));
}

#[tokio::test]
async fn drops_a_caller_supplied_thumbnail_and_its_references_on_view_once_media() {
    let hooks = Hooks::default();
    let m = run(
        &bytes_request(caller_image_thumbnail()),
        &options(true),
        &hooks,
        &Uploader::default(),
    )
    .await;
    let image = m.image_message.unwrap();
    assert_eq!(image.jpeg_thumbnail, None);
    assert_eq!(image.thumbnail_direct_path, None);
    assert_eq!(image.thumbnail_sha256, None);
    assert_eq!(image.thumbnail_enc_sha256, None);
    // The same caller thumbnail on ordinary media is kept.
    let m = run(
        &bytes_request(caller_image_thumbnail()),
        &options(false),
        &hooks,
        &Uploader::default(),
    )
    .await;
    assert_eq!(m.image_message.unwrap().jpeg_thumbnail, Some(vec![1, 2, 3]));
}

#[tokio::test]
async fn sends_no_thumbnail_with_a_view_once_video_and_computes_none() {
    let hooks = Hooks::default();
    let m = run(
        &bytes_request(Payload::Video(Box::default())),
        &options(true),
        &hooks,
        &Uploader::default(),
    )
    .await;
    let video = m.video_message.unwrap();
    assert_eq!(video.jpeg_thumbnail, None);
    // The duration and size still come from the file.
    assert_eq!(
        (video.seconds, video.width, video.height),
        (Some(4), Some(640), Some(360))
    );
    assert_eq!(*hooks.calls.lock().unwrap(), ["video"]);
}

#[tokio::test]
async fn still_sends_a_thumbnail_with_ordinary_media() {
    let hooks = Hooks::default();
    let m = run(
        &bytes_request(Payload::Image(Box::default())),
        &options(false),
        &hooks,
        &Uploader::default(),
    )
    .await;
    assert_eq!(m.image_message.unwrap().jpeg_thumbnail, Some(vec![9, 8]));
    let m = run(
        &bytes_request(Payload::Video(Box::default())),
        &options(false),
        &hooks,
        &Uploader::default(),
    )
    .await;
    assert_eq!(m.video_message.unwrap().jpeg_thumbnail, Some(vec![9, 8]));
}

#[tokio::test]
async fn does_not_attach_the_server_thumbnail_to_view_once_newsletter_media() {
    let uploader = Uploader {
        thumbnail: true,
        ..Default::default()
    };
    for view_once in [true, false] {
        let mut options = options(view_once);
        options.destination = Some("120363000000000000@newsletter".into());
        options.upload.newsletter = true;
        let m = run(
            &bytes_request(Payload::Image(Box::default())),
            &options,
            &Hooks::default(),
            &uploader,
        )
        .await;
        let path = m.image_message.unwrap().thumbnail_direct_path;
        if view_once {
            assert_eq!(path, None);
        } else {
            assert_eq!(path.as_deref(), Some("/server/thumb"));
        }
    }
}

#[tokio::test]
async fn drops_a_caller_supplied_document_thumbnail_on_view_once_media() {
    let payload = Payload::Document(Box::new(proto::message::DocumentMessage {
        jpeg_thumbnail: Some(vec![1]),
        thumbnail_direct_path: Some("/caller".into()),
        thumbnail_width: Some(10),
        thumbnail_height: Some(10),
        ..Default::default()
    }));
    let m = run(
        &bytes_request(payload),
        &options(true),
        &Hooks::default(),
        &Uploader::default(),
    )
    .await;
    let document = m.document_message.unwrap();
    assert_eq!(document.jpeg_thumbnail, None);
    assert_eq!(document.thumbnail_direct_path, None);
    assert_eq!(
        (document.thumbnail_width, document.thumbnail_height),
        (None, None)
    );
}

#[tokio::test]
async fn does_not_process_view_once_media_again_when_its_metadata_is_complete() {
    let hooks = Hooks::default();
    let image = Payload::Image(Box::new(proto::message::ImageMessage {
        width: Some(1),
        height: Some(2),
        ..Default::default()
    }));
    run(
        &bytes_request(image),
        &options(true),
        &hooks,
        &Uploader::default(),
    )
    .await;
    let video = Payload::Video(Box::new(proto::message::VideoMessage {
        seconds: Some(1),
        width: Some(1),
        height: Some(2),
        ..Default::default()
    }));
    run(
        &bytes_request(video),
        &options(true),
        &hooks,
        &Uploader::default(),
    )
    .await;
    assert!(hooks.calls.lock().unwrap().is_empty());
}

/// Upstream #3327: video dimensions are only read as a pair, so one caller
/// dimension with a duration needs nothing from the file, for any video.
#[tokio::test]
async fn one_caller_dimension_with_a_duration_reads_no_video_metadata() {
    let hooks = Hooks::default();
    let video = Payload::Video(Box::new(proto::message::VideoMessage {
        seconds: Some(1),
        width: Some(1),
        jpeg_thumbnail: Some(vec![1]),
        ..Default::default()
    }));
    run(
        &bytes_request(video),
        &options(false),
        &hooks,
        &Uploader::default(),
    )
    .await;
    assert!(hooks.calls.lock().unwrap().is_empty());
}

fn entry(direct_path: Option<&str>, timestamp: Option<i64>) -> Vec<u8> {
    proto::Message {
        image_message: Some(Box::new(proto::message::ImageMessage {
            direct_path: direct_path.map(Into::into),
            media_key_timestamp: timestamp,
            jpeg_thumbnail: Some(vec![6, 6]),
            thumbnail_direct_path: Some("/cached/thumb".into()),
            thumbnail_sha256: Some(vec![6]),
            thumbnail_enc_sha256: Some(vec![6]),
            ..Default::default()
        })),
        ..Default::default()
    }
    .encode_to_vec()
}
fn key(file: &tempfile::NamedTempFile, view_once: bool) -> String {
    format!(
        "image{}:{}",
        if view_once { "-viewonce" } else { "" },
        file.path().to_str().unwrap()
    )
}
async fn cached_send(
    stored: Option<Vec<u8>>,
    view_once: bool,
) -> (proto::message::ImageMessage, usize, Hooks) {
    let file = file();
    let hooks = Hooks::default();
    if let Some(stored) = stored {
        hooks
            .cache
            .lock()
            .unwrap()
            .insert(key(&file, view_once), stored);
    }
    let uploader = Uploader::default();
    let m = run(
        &url_request(&file, Payload::Image(Box::default())),
        &options(view_once),
        &hooks,
        &uploader,
    )
    .await;
    let uploads = *uploader.uploads.lock().unwrap();
    (*m.image_message.unwrap(), uploads, hooks)
}

#[tokio::test]
async fn uploads_again_when_a_fresh_cache_entry_has_no_direct_path() {
    let (image, uploads, _) = cached_send(Some(entry(None, Some(NOW))), false).await;
    assert_eq!(uploads, 1);
    assert_eq!(image.direct_path.as_deref(), Some("/media/file"));
}

#[tokio::test]
async fn reuses_a_fresh_entry_and_one_exactly_two_days_old() {
    for timestamp in [NOW, NOW - TWO_DAYS] {
        let (image, uploads, _) =
            cached_send(Some(entry(Some("/cached"), Some(timestamp))), false).await;
        assert_eq!(uploads, 0, "{timestamp}");
        assert_eq!(image.direct_path.as_deref(), Some("/cached"));
    }
}

#[tokio::test]
async fn re_uploads_and_replaces_an_entry_older_than_two_days() {
    let (image, uploads, hooks) = cached_send(
        Some(entry(Some("/cached"), Some(NOW - TWO_DAYS - 1))),
        false,
    )
    .await;
    assert_eq!(uploads, 1);
    assert_eq!(image.direct_path.as_deref(), Some("/media/file"));
    // Left in place and overwritten by the new upload.
    let cache = hooks.cache.lock().unwrap();
    let stored = proto::Message::decode(cache.values().next().unwrap().as_slice()).unwrap();
    assert_eq!(
        stored.image_message.unwrap().direct_path.as_deref(),
        Some("/media/file")
    );
}

#[tokio::test]
async fn re_uploads_an_entry_without_or_with_a_future_media_key_timestamp() {
    for timestamp in [None, Some(0), Some(NOW + 1)] {
        let (_, uploads, _) = cached_send(Some(entry(Some("/cached"), timestamp)), false).await;
        assert_eq!(uploads, 1, "{timestamp:?}");
    }
}

#[tokio::test]
async fn does_not_leak_a_cached_thumbnail_into_a_view_once_send_of_the_same_url() {
    let file = file();
    let hooks = Hooks::default();
    // An ordinary send of the URL, cached with its thumbnail.
    hooks
        .cache
        .lock()
        .unwrap()
        .insert(key(&file, false), entry(Some("/cached"), Some(NOW)));
    let uploader = Uploader::default();
    let m = run(
        &url_request(&file, Payload::Image(Box::default())),
        &options(true),
        &hooks,
        &uploader,
    )
    .await;
    // The view-once send has its own key, so it uploads and has no thumbnail.
    assert_eq!(*uploader.uploads.lock().unwrap(), 1);
    assert_eq!(m.image_message.unwrap().jpeg_thumbnail, None);
    assert!(hooks.cache.lock().unwrap().contains_key(&key(&file, true)));
}

#[tokio::test]
async fn strips_thumbnail_references_from_a_view_once_cache_hit() {
    let (image, uploads, _) = cached_send(Some(entry(Some("/cached"), Some(NOW))), true).await;
    assert_eq!(uploads, 0);
    assert_eq!(image.direct_path.as_deref(), Some("/cached"));
    assert_eq!(image.jpeg_thumbnail, None);
    assert_eq!(image.thumbnail_direct_path, None);
    assert_eq!(image.thumbnail_sha256, None);
    assert_eq!(image.thumbnail_enc_sha256, None);
    // An ordinary hit keeps them.
    let (image, _, _) = cached_send(Some(entry(Some("/cached"), Some(NOW))), false).await;
    assert_eq!(image.jpeg_thumbnail, Some(vec![6, 6]));
}

#[tokio::test]
async fn still_sends_when_reading_writing_or_decoding_the_cache_fails() {
    for broken in ["get", "set", "unreadable"] {
        let file = file();
        let hooks = Hooks {
            broken,
            ..Default::default()
        };
        let uploader = Uploader::default();
        let http = HttpClient::new().unwrap();
        let m = prepare(
            &url_request(&file, Payload::Image(Box::default())),
            &options(false),
            &http,
            &uploader,
            &hooks,
        )
        .await
        .unwrap_or_else(|e| panic!("{broken}: {e}"));
        assert_eq!(*uploader.uploads.lock().unwrap(), 1, "{broken}");
        assert_eq!(
            m.image_message.unwrap().direct_path.as_deref(),
            Some("/media/file")
        );
    }
}

/// The generation path passes the view-once flag to the media preparation,
/// for media, video notes and a sound sticker's sticker.
struct Generate(Hooks, Uploader);
impl ContentHooks for Generate {
    fn prepare_media<'a>(
        &'a self,
        request: &'a Request,
        options: &'a PrepareOptions,
    ) -> generation::HookFuture<'a, proto::Message> {
        Box::pin(async move {
            let http = HttpClient::new().unwrap();
            Ok(prepare(request, options, &http, &self.1, &self.0).await?)
        })
    }
}

#[tokio::test]
async fn wraps_view_once_content_without_a_thumbnail_inside() {
    let hooks = Generate(Hooks::default(), Uploader::default());
    let modifiers = Modifiers {
        view_once: true,
        ..Default::default()
    };
    let m = generation::content(
        &Content::Media(Box::new(bytes_request(caller_image_thumbnail()))),
        &modifiers,
        &ContentOptions::default(),
        &hooks,
    )
    .await
    .unwrap();
    let inner = m.view_once_message.unwrap().message.unwrap();
    let image = inner.image_message.unwrap();
    assert_eq!(image.jpeg_thumbnail, None);
    assert_eq!(image.thumbnail_direct_path, None);
    // Without the modifier the caller's thumbnail goes out.
    let m = generation::content(
        &Content::Media(Box::new(bytes_request(caller_image_thumbnail()))),
        &Modifiers::default(),
        &ContentOptions::default(),
        &hooks,
    )
    .await
    .unwrap();
    assert_eq!(m.image_message.unwrap().jpeg_thumbnail, Some(vec![1, 2, 3]));
}

#[tokio::test]
async fn sends_no_thumbnail_with_a_view_once_video_note() {
    let hooks = Generate(Hooks::default(), Uploader::default());
    let modifiers = Modifiers {
        view_once: true,
        ..Default::default()
    };
    let m = generation::content(
        &Content::video_note(Input::bytes(b"media bytes".to_vec())),
        &modifiers,
        &ContentOptions::default(),
        &hooks,
    )
    .await
    .unwrap();
    let inner = m.view_once_message.unwrap().message.unwrap();
    assert_eq!(inner.ptv_message.unwrap().jpeg_thumbnail, None);
    assert!(!hooks.0.calls.lock().unwrap().contains(&"thumbnail"));
}

/// The connector's `send_media` sends `{"image": …, "viewOnce": true}`
/// through the JSON reader; any truthy `viewOnce` wraps the message and
/// (unlike upstream, which strips only on `true`) also drops the thumbnail.
#[tokio::test]
async fn a_json_view_once_image_has_no_thumbnail() {
    let hooks = Generate(Hooks::default(), Uploader::default());
    for flag in [serde_json::json!(true), serde_json::json!(1)] {
        let (content, modifiers) = generation::content_from_json(&serde_json::json!({
            "image": {"type": "Buffer", "data": "bWVkaWEgYnl0ZXM="},
            "jpegThumbnail": {"type": "Buffer", "data": "AQID"},
            "viewOnce": flag,
        }))
        .unwrap();
        let m = generation::content(&content, &modifiers, &ContentOptions::default(), &hooks)
            .await
            .unwrap();
        let inner = m.view_once_message.unwrap().message.unwrap();
        assert_eq!(inner.image_message.unwrap().jpeg_thumbnail, None, "{flag}");
    }
}

/// Upstream reads a cached `ptvMessage`, or the request's own media type; an
/// entry holding another type is not reused.
#[tokio::test]
async fn an_entry_of_another_media_type_is_uploaded_again() {
    let other = proto::Message {
        video_message: Some(Box::new(proto::message::VideoMessage {
            direct_path: Some("/cached".into()),
            media_key_timestamp: Some(NOW),
            ..Default::default()
        })),
        ..Default::default()
    }
    .encode_to_vec();
    let (image, uploads, _) = cached_send(Some(other), false).await;
    assert_eq!(uploads, 1);
    assert_eq!(image.direct_path.as_deref(), Some("/media/file"));
}

/// Upstream spreads the caller's content, `viewOnce` included, into the media
/// message (`prepareWAMessageMedia`'s `...uploadData`, since 7.0.2; a video
/// note goes the same way since it lost its own path), so the inner image,
/// video, audio or video note says `viewOnce: true` too
/// (`messages.viewonce-cache.test.ts`).
#[tokio::test]
async fn the_inner_media_message_says_view_once_too() {
    let hooks = Generate(Hooks::default(), Uploader::default());
    let modifiers = Modifiers {
        view_once: true,
        ..Default::default()
    };
    let inner = |m: proto::Message| *m.view_once_message.unwrap().message.unwrap();
    for payload in [
        Payload::Image(Box::default()),
        Payload::Video(Box::default()),
        Payload::Audio(Box::default()),
    ] {
        let m = generation::content(
            &Content::Media(Box::new(bytes_request(payload))),
            &modifiers,
            &ContentOptions::default(),
            &hooks,
        )
        .await
        .unwrap();
        let m = inner(m);
        let flag = m
            .image_message
            .map(|p| p.view_once)
            .or(m.video_message.map(|p| p.view_once))
            .or(m.audio_message.map(|p| p.view_once))
            .unwrap();
        assert_eq!(flag, Some(true));
    }
    let m = generation::content(
        &Content::video_note(Input::bytes(b"media bytes".to_vec())),
        &modifiers,
        &ContentOptions::default(),
        &hooks,
    )
    .await
    .unwrap();
    assert_eq!(inner(m).ptv_message.unwrap().view_once, Some(true));
    // The JSON reader the connector uses.
    let (content, modifiers) = generation::content_from_json(&serde_json::json!({
        "image": {"type": "Buffer", "data": "bWVkaWEgYnl0ZXM="},
        "viewOnce": true,
    }))
    .unwrap();
    let m = generation::content(&content, &modifiers, &ContentOptions::default(), &hooks)
        .await
        .unwrap();
    assert_eq!(inner(m).image_message.unwrap().view_once, Some(true));
}

/// What must stay without the flag: ordinary media, a normal send of a URL
/// sent view-once before (the entries are kept apart), and a product image,
/// which upstream prepares from `{ image }` alone.
#[tokio::test]
async fn ordinary_media_and_product_images_say_nothing_about_view_once() {
    let hooks = Generate(Hooks::default(), Uploader::default());
    let file = file();
    let once = Modifiers {
        view_once: true,
        ..Default::default()
    };
    let request = || Content::Media(Box::new(url_request(&file, Payload::Image(Box::default()))));
    let options = ContentOptions {
        media: options(false),
        ..Default::default()
    };
    generation::content(&request(), &once, &options, &hooks)
        .await
        .unwrap();
    let m = generation::content(&request(), &Modifiers::default(), &options, &hooks)
        .await
        .unwrap();
    assert_eq!(m.image_message.unwrap().view_once, None);
    let m = generation::content(
        &Content::Product {
            image: Input::bytes(b"media bytes".to_vec()),
            template: Box::default(),
        },
        &once,
        &ContentOptions::default(),
        &hooks,
    )
    .await
    .unwrap();
    let product = inner_product(m);
    assert_eq!(product.view_once, None);
    assert_eq!(product.jpeg_thumbnail, Some(vec![9, 8]));
}
fn inner_product(m: proto::Message) -> proto::message::ImageMessage {
    *m.view_once_message
        .unwrap()
        .message
        .unwrap()
        .product_message
        .unwrap()
        .product
        .unwrap()
        .product_image
        .unwrap()
}

/// Upstream master #3396e (331c439, messages.test.ts "keeps what the caller
/// set on a video note"): a video note goes the ordinary video path, so it
/// carries the caller's fields, and it equals an ordinary video but for what
/// belongs to its own upload.
#[tokio::test]
async fn keeps_what_the_caller_set_on_a_video_note() {
    let hooks = Generate(Hooks::default(), Uploader::default());
    let content = serde_json::json!({
        "video": {"type": "Buffer", "data": "bWVkaWEgYnl0ZXM="},
        "seconds": 7,
        "width": 480,
        "height": 480,
        "caption": "hi",
        "jpegThumbnail": {"type": "Buffer", "data": "dGh1bWI="},
        "mimetype": "video/quicktime",
        "contextInfo": {"isForwarded": true},
    });
    let mut note = content.clone();
    note["ptv"] = serde_json::json!(true);
    let generate = |value: serde_json::Value| {
        let hooks = &hooks;
        async move {
            let (content, modifiers) = generation::content_from_json(&value).unwrap();
            generation::content(&content, &modifiers, &ContentOptions::default(), hooks)
                .await
                .unwrap()
        }
    };
    let m = generate(note).await;
    assert!(m.video_message.is_none());
    let mut ptv = m.ptv_message.unwrap();
    assert_eq!(ptv.jpeg_thumbnail.as_deref(), Some(&b"thumb"[..]));
    assert_eq!(ptv.seconds, Some(7));
    assert_eq!(ptv.caption.as_deref(), Some("hi"));
    assert_eq!(
        ptv.context_info.as_ref().and_then(|c| c.is_forwarded),
        Some(true)
    );
    let mut ordinary = generate(content).await.video_message.unwrap();
    for v in [&mut *ptv, &mut *ordinary] {
        v.media_key = None;
        v.file_enc_sha256 = None;
        v.streaming_sidecar = None;
        v.media_key_timestamp = None;
    }
    assert_eq!(ptv, ordinary);
}

/// #3396e makes a caller's thumbnail reach a video note; view once still
/// sends none (R19), and the inner note still says `viewOnce`. To a channel,
/// the note keeps the caller's fields too.
#[tokio::test]
async fn a_view_once_video_note_drops_the_callers_thumbnail_and_a_channel_one_keeps_its_fields() {
    let hooks = Generate(Hooks::default(), Uploader::default());
    let (content, modifiers) = generation::content_from_json(&serde_json::json!({
        "video": {"type": "Buffer", "data": "bWVkaWEgYnl0ZXM="},
        "ptv": true,
        "viewOnce": true,
        "seconds": 7,
        "jpegThumbnail": {"type": "Buffer", "data": "dGh1bWI="},
    }))
    .unwrap();
    let m = generation::content(&content, &modifiers, &ContentOptions::default(), &hooks)
        .await
        .unwrap();
    let inner = m.view_once_message.unwrap().message.unwrap();
    let ptv = inner.ptv_message.unwrap();
    assert_eq!(ptv.jpeg_thumbnail, None);
    assert_eq!(ptv.thumbnail_direct_path, None);
    assert_eq!(ptv.view_once, Some(true));
    assert_eq!(ptv.seconds, Some(7));

    let (content, modifiers) = generation::content_from_json(&serde_json::json!({
        "video": {"type": "Buffer", "data": "bWVkaWEgYnl0ZXM="},
        "ptv": true,
        "caption": "to the channel",
        "seconds": 7,
    }))
    .unwrap();
    let mut options = ContentOptions::default();
    options.media.destination = Some("120363000000000000@newsletter".into());
    options.media.upload.newsletter = true;
    let m = generation::content(&content, &modifiers, &options, &hooks)
        .await
        .unwrap();
    let ptv = m.ptv_message.unwrap();
    assert_eq!(ptv.caption.as_deref(), Some("to the channel"));
    assert_eq!(ptv.seconds, Some(7));
}
