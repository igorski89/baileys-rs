//! Stickers with sound and sticker packs (roadmap track 11: upstream 7.3.1's
//! `Utils/sticker-sound.ts` and `Utils/sticker-pack.ts`), apart from the
//! socket: upstream's own tests (messages.audio-sticker.test.ts,
//! sticker-pack.test.ts) where the replay of tests/socket_stickers.rs can't
//! show them: the built-in image work (upstream with sharp), the preview and
//! its key, the limits on what is read, the ZIP as WhatsApp Web reads it,
//! and the content objects.
use baileys_rs::{
    crypto,
    media::{self, Input, MediaType, PrepareHooks, StickerPack, StickerPackSticker},
    messages::{
        generation::{self, Content, content_from_json},
        incoming,
    },
    proto,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::future::BoxFuture;
use image::{GenericImageView, Rgba, RgbaImage};
use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU8, Ordering},
};

const NOW_MS: i64 = 1_700_000_000_000;

// ---- sound stickers

/// The sound sticker of upstream's messages.audio-sticker.test.ts.
fn sound_sticker() -> proto::Message {
    let mut sticker = proto::message::StickerMessage {
        url: Some("https://mmg.whatsapp.net/sticker".into()),
        mimetype: Some("image/webp".into()),
        direct_path: Some("/v/sticker".into()),
        media_key: Some(vec![0; 32]),
        ..Default::default()
    };
    sticker.audio = Some(proto::message::sticker_message::Audio::AudioMessage(
        Box::new(proto::message::AudioMessage {
            url: Some("https://mmg.whatsapp.net/audio".into()),
            mimetype: Some("audio/ogg; codecs=opus".into()),
            direct_path: Some("/v/audio".into()),
            media_key: Some(vec![0; 32]),
            seconds: Some(5),
            ..Default::default()
        }),
    ));
    proto::Message {
        audio_sticker_message: Some(Box::new(proto::message::FutureProofMessage {
            message: Some(Box::new(proto::Message {
                sticker_message: Some(Box::new(sticker)),
                ..Default::default()
            })),
        })),
        ..Default::default()
    }
}
fn sound_of(sticker: &proto::message::StickerMessage) -> Option<&proto::message::AudioMessage> {
    match &sticker.audio {
        Some(proto::message::sticker_message::Audio::AudioMessage(audio)) => Some(audio),
        None => None,
    }
}

#[test]
fn a_sound_sticker_unwraps_to_its_sticker_as_upstream() {
    // upstream 7.2.1 (#3064), unchanged in 7.3.1
    let message = sound_sticker();
    let extracted = generation::extract(Some(&message)).unwrap();
    assert_eq!(
        generation::content_type(Some(&extracted)),
        Some("stickerMessage")
    );
    let sticker = extracted.sticker_message.as_ref().unwrap();
    assert_eq!(sound_of(sticker).unwrap().seconds, Some(5));
    let download = media::download_content(Some(&message)).unwrap();
    assert_eq!(download.kind, MediaType::Sticker);
    assert_eq!(download.direct_path.as_deref(), Some("/v/sticker"));
    let info = proto::WebMessageInfo {
        key: Some(proto::MessageKey {
            remote_jid: Some("123@g.us".into()),
            id: Some("ABC".into()),
            ..Default::default()
        }),
        message: Some(message),
        ..Default::default()
    };
    assert!(incoming::is_real(&info));
}

#[test]
fn only_chats_and_groups_carry_a_sticker_sound() {
    for jid in [
        None,
        Some(""),
        Some("123@g.us"),
        Some("800@lid"),
        Some("5511999000001@s.whatsapp.net"),
        Some("13135550002:1@c.us"),
        Some("1313555000@c.us"),
        Some("13135550002@s.whatsapp.net"),
        Some("12345@broadcast"),
        Some("status@broadcast.x"),
    ] {
        assert!(media::can_carry_sticker_sound(jid), "{jid:?}");
    }
    for jid in [
        "1@newsletter",
        "status@broadcast",
        "1@bot",
        "867051314767696@bot",
        "13135550002@c.us",
        "13165550012@c.us",
    ] {
        assert!(!media::can_carry_sticker_sound(Some(jid)), "{jid}");
    }
}

#[test]
fn only_a_top_level_sticker_with_a_sound_is_wrapped() {
    let inner = sound_sticker()
        .audio_sticker_message
        .unwrap()
        .message
        .unwrap();
    let mut message = *inner.clone();
    message.message_context_info = Some(Default::default());
    media::wrap_sound_sticker(&mut message);
    assert!(message.sticker_message.is_none());
    assert!(message.message_context_info.is_some());
    let wrapped = message.audio_sticker_message.unwrap().message.unwrap();
    assert_eq!(wrapped, inner);
    // Without a sound, or under another wrapper, nothing changes.
    let mut plain = *inner.clone();
    plain.sticker_message.as_mut().unwrap().audio = None;
    let before = plain.clone();
    media::wrap_sound_sticker(&mut plain);
    assert_eq!(plain, before);
    let mut view_once = proto::Message {
        view_once_message: Some(Box::new(proto::message::FutureProofMessage {
            message: Some(inner),
        })),
        ..Default::default()
    };
    let before = view_once.clone();
    media::wrap_sound_sticker(&mut view_once);
    assert_eq!(view_once, before);
}

/// An Ogg Opus file of upstream's TestUtils/audio.ts.
fn opus(seconds: f64) -> Vec<u8> {
    fn crc(data: &[u8]) -> u32 {
        let mut crc = 0u32;
        for byte in data {
            crc ^= u32::from(*byte) << 24;
            for _ in 0..8 {
                crc = if crc & 0x8000_0000 != 0 {
                    (crc << 1) ^ 0x04c1_1db7
                } else {
                    crc << 1
                };
            }
        }
        crc
    }
    fn page(payload: &[u8], granule: u64, sequence: u32, kind: u8) -> Vec<u8> {
        let mut page = b"OggS\0".to_vec();
        page.push(kind);
        page.extend(granule.to_le_bytes());
        page.extend(0x1234u32.to_le_bytes());
        page.extend(sequence.to_le_bytes());
        page.extend([0; 4]);
        page.push(1);
        page.push(payload.len() as u8);
        page.extend(payload);
        let sum = crc(&page);
        page[22..26].copy_from_slice(&sum.to_le_bytes());
        page
    }
    let mut head = b"OpusHead\x01\x01\0\0".to_vec();
    head.extend(48000u32.to_le_bytes());
    head.extend([0; 3]);
    let last = (48000.0 * seconds).round() as u64;
    [
        page(&head, 0, 0, 2),
        page(&[1; 200], last / 2, 1, 0),
        page(&[2; 200], last, 2, 4),
    ]
    .concat()
}
async fn read_sound(bytes: Vec<u8>) -> Result<media::StickerSound, media::Error> {
    let http = media::HttpClient::new().unwrap();
    media::read_sticker_sound(&Input::bytes(bytes), &http, &Default::default()).await
}

#[tokio::test]
async fn a_sticker_sound_is_read_and_checked_as_upstream() {
    let sound = read_sound(opus(2.5)).await.unwrap();
    assert_eq!(
        (sound.mimetype, sound.seconds),
        ("audio/ogg; codecs=opus", 3)
    );
    assert_eq!(sound.audio, opus(2.5));
    assert_eq!(read_sound(opus(30.0)).await.unwrap().seconds, 30);
    assert_eq!(read_sound(opus(0.2)).await.unwrap().seconds, 1);
    // From a file and a data URL as well.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sound.ogg");
    std::fs::write(&path, opus(1.0)).unwrap();
    let http = media::HttpClient::new().unwrap();
    for input in [
        Input::File(path.clone()),
        Input::Url(path.to_string_lossy().into_owned()),
        Input::Url(format!(
            "data:audio/ogg;base64,{}",
            STANDARD.encode(opus(1.0))
        )),
    ] {
        let sound = media::read_sticker_sound(&input, &http, &Default::default())
            .await
            .unwrap();
        assert_eq!(sound.audio, opus(1.0));
    }
    // OpusHead must start within the first 512 bytes.
    let mut late = opus(1.0);
    let head = late.windows(8).position(|w| w == b"OpusHead").unwrap();
    late.splice(head..head, std::iter::repeat_n(0, 512 - head - 7));
    let error = read_sound(late).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "Sticker sound must be Ogg Opus or MP4/M4A audio"
    );
    assert_eq!(error.status_code(), Some(400));
    let mut just = opus(1.0);
    just.splice(head..head, std::iter::repeat_n(0, 512 - head - 8));
    assert_eq!(
        read_sound(just).await.unwrap_err().to_string(),
        "Sticker sound must be readable and at most 30 seconds long"
    );
    for (bytes, error) in [
        (
            b"OggS".to_vec(),
            "Sticker sound must be Ogg Opus or MP4/M4A audio",
        ),
        (
            b"OpusHead".to_vec(),
            "Sticker sound must be Ogg Opus or MP4/M4A audio",
        ),
        (
            b"\0\0\0\x08ftyp".to_vec(),
            "Sticker sound must be readable and at most 30 seconds long",
        ),
        (
            opus(31.0),
            "Sticker sound must be readable and at most 30 seconds long",
        ),
        (
            [opus(1.0), vec![0; 1_000_000]].concat(),
            "Sticker sound must not be larger than 1 MB",
        ),
    ] {
        let got = read_sound(bytes).await.unwrap_err();
        assert_eq!(got.to_string(), error);
        assert_eq!(got.status_code(), Some(400));
    }
}

#[test]
fn a_sound_sticker_comes_from_upstream_content() {
    let webp = json!({"type": "Buffer", "data": "UklGRg=="});
    let (content, _) = content_from_json(
        &json!({"sticker": webp, "sound": {"url": "./s.ogg"}, "isAnimated": true}),
    )
    .unwrap();
    let Content::SoundSticker(sticker) = content else {
        panic!("{content:?}")
    };
    assert!(matches!(&sticker.sound, Input::Url(url) if url == "./s.ogg"));
    assert!(matches!(&sticker.input, Input::Bytes(b) if &b[..] == b"RIFF"));
    assert_eq!(sticker.sticker.is_animated, Some(true));
    // A falsy sound sends a plain sticker, as upstream.
    for sound in [json!(null), json!(false), json!(0), json!("")] {
        let (content, _) = content_from_json(&json!({"sticker": webp, "sound": sound})).unwrap();
        assert!(matches!(content, Content::Media(_)), "{sound}");
    }
}

// ---- sticker packs

fn solid(r: u8, g: u8, b: u8) -> RgbaImage {
    RgbaImage::from_pixel(512, 512, Rgba([r, g, b, 255]))
}
fn encoded(image: &RgbaImage, format: image::ImageFormat) -> Vec<u8> {
    let mut out = std::io::Cursor::new(vec![]);
    image.write_to(&mut out, format).unwrap();
    out.into_inner()
}
fn webp(r: u8, g: u8, b: u8) -> Vec<u8> {
    encoded(&solid(r, g, b), image::ImageFormat::WebP)
}
fn png(r: u8, g: u8, b: u8) -> Vec<u8> {
    encoded(&solid(r, g, b), image::ImageFormat::Png)
}

/// One upload: kind, hash and body.
type Upload = (MediaType, String, Vec<u8>);
#[derive(Clone, Default)]
struct Uploader {
    seen: Arc<Mutex<Vec<Upload>>>,
    /// The direct path each kind's upload answers with; `/v/t62.<kind>/<n>.enc` when not set.
    paths: Vec<(MediaType, &'static str)>,
}
impl Uploader {
    fn of(&self, kind: MediaType) -> Upload {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .find(|u| u.0 == kind)
            .unwrap_or_else(|| panic!("no {kind:?} upload"))
            .clone()
    }
    fn count(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
}
impl media::MediaUploader for Uploader {
    fn upload_media<'a>(
        &'a self,
        path: std::path::PathBuf,
        kind: MediaType,
        hash: String,
        _: media::UploadOptions,
    ) -> BoxFuture<'a, Result<media::UploadResponse, media::Error>> {
        let body = std::fs::read(path).unwrap();
        let mut seen = self.seen.lock().unwrap();
        let path = match self.paths.iter().find(|(k, _)| *k == kind) {
            Some((_, path)) => path.to_string(),
            None => format!("/v/t62.{}/{}.enc", kind.as_str(), seen.len()),
        };
        seen.push((kind, hash, body));
        Box::pin(async move {
            Ok(media::UploadResponse {
                url: Some(format!("https://mmg.whatsapp.net{path}")),
                direct_path: Some(path),
                ..Default::default()
            })
        })
    }
}

/// The built-in image work, with a clock, a fixed pack ID and media keys
/// 1, 2, 3, ... counted.
#[derive(Default)]
struct Hooks {
    keys: AtomicU8,
    preview: Option<Result<Option<Vec<u8>>, ()>>,
    webp: Option<Vec<u8>>,
    tray: Option<Vec<u8>>,
}
impl PrepareHooks for Hooks {
    fn now_ms(&self) -> Result<i64, media::Error> {
        Ok(NOW_MS)
    }
    fn media_key(&self) -> Result<[u8; 32], media::Error> {
        Ok([self.keys.fetch_add(1, Ordering::SeqCst) + 1; 32])
    }
    fn sticker_pack_id(&self) -> Result<String, media::Error> {
        Ok("random-id".into())
    }
    fn sticker_pack_preview(
        &self,
        stickers: Vec<Vec<u8>>,
    ) -> BoxFuture<'_, Result<Option<Vec<u8>>, media::Error>> {
        match &self.preview {
            Some(Ok(preview)) => {
                let preview = preview.clone();
                Box::pin(async move { Ok(preview) })
            }
            Some(Err(())) => Box::pin(async { Err(media::Error::Input("no preview")) }),
            None => Box::pin(async move { media::sticker_pack_preview(&stickers) }),
        }
    }
    fn sticker_pack_webp(
        &self,
        image: Vec<u8>,
        index: usize,
    ) -> BoxFuture<'_, Result<Vec<u8>, media::Error>> {
        let given = self.webp.clone();
        Box::pin(async move { given.map_or_else(|| media::sticker_pack_webp(&image, index), Ok) })
    }
    fn sticker_pack_tray_icon(
        &self,
        cover: Vec<u8>,
    ) -> BoxFuture<'_, Result<Vec<u8>, media::Error>> {
        let given = self.tray.clone();
        Box::pin(async move { given.map_or_else(|| media::sticker_pack_tray_icon(&cover), Ok) })
    }
}

fn sticker(data: Vec<u8>) -> StickerPackSticker {
    StickerPackSticker {
        data: Input::bytes(data),
        emojis: None,
        accessibility_label: None,
    }
}
fn pack(cover: Vec<u8>, stickers: Vec<Vec<u8>>) -> StickerPack {
    StickerPack {
        name: "Colors".into(),
        publisher: "Baileys".into(),
        cover: Some(Input::bytes(cover)),
        stickers: stickers.into_iter().map(sticker).collect(),
        ..Default::default()
    }
}
async fn prepare_with(
    pack: &StickerPack,
    hooks: &Hooks,
    uploader: &Uploader,
    to: &str,
) -> Result<proto::message::StickerPackMessage, media::Error> {
    let http = media::HttpClient::new().unwrap();
    let options = media::PrepareOptions {
        destination: Some(to.into()),
        ..Default::default()
    };
    media::prepare_sticker_pack(pack, &options, &http, uploader, hooks).await
}
async fn prepare(pack: &StickerPack) -> (proto::message::StickerPackMessage, Uploader) {
    let uploader = Uploader::default();
    let message = prepare_with(
        pack,
        &Hooks::default(),
        &uploader,
        "5550001111@s.whatsapp.net",
    )
    .await
    .unwrap();
    (message, uploader)
}

/// Read a ZIP the way WA Web's WAWebMediaBoundedUnzip does for sticker
/// packs (upstream's test helper): from the central directory, refusing
/// ZIP64, the encryption flag, compression other than store or deflate,
/// duplicate names, mismatched local headers and entries over 1 MiB.
fn read_zip(zip: &[u8]) -> Vec<(String, Vec<u8>)> {
    let u16_at = |at: usize| u16::from_le_bytes(zip[at..at + 2].try_into().unwrap()) as usize;
    let u32_at = |at: usize| u32::from_le_bytes(zip[at..at + 4].try_into().unwrap()) as usize;
    let end = zip.len() - 22;
    assert_eq!(u32_at(end), 0x06054b50);
    let count = u16_at(end + 10);
    assert_eq!(u16_at(end + 8), count);
    let (size, start) = (u32_at(end + 12), u32_at(end + 16));
    assert_eq!(start + size, end);
    let mut entries: Vec<(String, Vec<u8>)> = vec![];
    let mut offset = start;
    for _ in 0..count {
        assert_eq!(u32_at(offset), 0x02014b50);
        let (flags, method) = (u16_at(offset + 8), u16_at(offset + 10));
        let (compressed, original) = (u32_at(offset + 20), u32_at(offset + 24));
        let name_length = u16_at(offset + 28);
        let local = u32_at(offset + 42);
        assert_eq!(flags % 2, 0);
        assert!(flags < 4096);
        assert!([0, 8].contains(&method));
        assert!(original as u64 <= media::MAX_STICKER_PACK_ENTRY_BYTES);
        let name = String::from_utf8(zip[offset + 46..offset + 46 + name_length].to_vec()).unwrap();
        assert!(entries.iter().all(|(n, _)| *n != name));
        assert_eq!(u32_at(local), 0x04034b50);
        assert_eq!(&zip[local + 30..local + 30 + name_length], name.as_bytes());
        assert_eq!(u32_at(local + 18), compressed);
        assert_eq!(u32_at(local + 22), original);
        let data = local + 30 + name_length + u16_at(local + 28);
        entries.push((name, zip[data..data + compressed].to_vec()));
        offset += 46 + name_length + u16_at(offset + 30) + u16_at(offset + 32);
    }
    assert_eq!(offset, end);
    entries
}
fn decrypt(body: &[u8], key: &[u8], kind: MediaType) -> Vec<u8> {
    media::decrypt_verified(body, &media::Keys::derive(key, kind).unwrap()).unwrap()
}
fn entry<'a>(entries: &'a [(String, Vec<u8>)], name: &str) -> &'a [u8] {
    &entries.iter().find(|(n, _)| n == name).unwrap().1
}

#[tokio::test]
async fn a_pack_is_a_zip_encrypted_with_the_sticker_pack_keys() {
    let (red, green, cover) = (webp(255, 0, 0), webp(0, 255, 0), png(255, 0, 255));
    let mut given = pack(cover, vec![red.clone(), green.clone()]);
    given.description = Some("Solid colors".into());
    given.pack_id = Some("colors-pack".into());
    given.stickers[0].emojis = Some(vec!["🔴".into()]);
    given.stickers[0].accessibility_label = Some("red square".into());
    let (pack, uploads) = prepare(&given).await;
    let (_, hash, body) = uploads.of(MediaType::StickerPack);
    assert_eq!(
        pack.direct_path.as_deref(),
        Some("/v/t62.sticker-pack/0.enc")
    );
    assert_eq!(
        STANDARD.encode(pack.file_enc_sha256.as_ref().unwrap()),
        hash
    );
    assert_eq!(
        crypto::sha256(&body).to_vec(),
        pack.file_enc_sha256.clone().unwrap()
    );
    assert_eq!(pack.media_key, Some(vec![1; 32]));
    let zip = decrypt(
        &body,
        pack.media_key.as_ref().unwrap(),
        MediaType::StickerPack,
    );
    assert_eq!(
        crypto::sha256(&zip).to_vec(),
        pack.file_sha256.clone().unwrap()
    );
    assert_eq!(pack.file_length, Some(zip.len() as u64));
    assert_eq!(pack.sticker_pack_size, Some(zip.len() as u64));
    let entries = read_zip(&zip);
    let names: Vec<_> = entries.iter().map(|(n, _)| n.as_str()).collect();
    let files: Vec<_> = pack
        .stickers
        .iter()
        .map(|s| s.file_name.clone().unwrap())
        .collect();
    assert_eq!(
        names,
        [files[0].as_str(), files[1].as_str(), "colors-pack.png"]
    );
    assert_eq!(entry(&entries, &files[0]), red);
    assert_eq!(entry(&entries, &files[1]), green);
    let tray = image::load_from_memory(entry(&entries, "colors-pack.png")).unwrap();
    assert_eq!(
        image::guess_format(entry(&entries, "colors-pack.png")).unwrap(),
        image::ImageFormat::Png
    );
    assert_eq!(tray.dimensions(), (252, 252));
    assert_eq!(tray.get_pixel(126, 126), Rgba([255, 0, 255, 255]));
    for file in &files {
        let name = file.strip_suffix(".webp").unwrap();
        assert!(
            name.bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"+=-".contains(&c)),
            "{file}"
        );
    }
    assert_eq!(
        files[0],
        format!(
            "{}.webp",
            STANDARD.encode(crypto::sha256(&red)).replace('/', "-")
        )
    );
    assert_eq!(pack.sticker_pack_id.as_deref(), Some("colors-pack"));
    assert_eq!(pack.name.as_deref(), Some("Colors"));
    assert_eq!(pack.publisher.as_deref(), Some("Baileys"));
    assert_eq!(pack.pack_description.as_deref(), Some("Solid colors"));
    assert_eq!(pack.tray_icon_file_name.as_deref(), Some("colors-pack.png"));
    assert_eq!(pack.media_key_timestamp, Some(NOW_MS / 1000));
    let first = &pack.stickers[0];
    assert_eq!(first.emojis, ["🔴"]);
    assert_eq!(first.accessibility_label.as_deref(), Some("red square"));
    assert_eq!(
        (first.is_animated, first.mimetype.as_deref()),
        (Some(false), Some("image/webp"))
    );
    let second = &pack.stickers[1];
    assert!(second.emojis.is_empty() && second.accessibility_label.is_none());
    // It downloads back from its direct path with the sticker pack keys.
    let message = proto::Message {
        sticker_pack_message: Some(Box::new(pack.clone())),
        ..Default::default()
    };
    let download = media::download_content(Some(&message)).unwrap();
    assert_eq!(download.kind, MediaType::StickerPack);
    assert_eq!(download.direct_path, pack.direct_path);
    assert_eq!(decrypt(&body, &download.key, download.kind), zip);
}

#[tokio::test]
async fn the_preview_is_encrypted_with_the_pack_key_and_the_thumbnail_keys() {
    let colors = [(255, 0, 0), (0, 255, 0), (0, 0, 255), (255, 255, 0)];
    let stickers = colors.iter().map(|&(r, g, b)| webp(r, g, b)).collect();
    let (pack, uploads) = prepare(&pack(png(255, 0, 255), stickers)).await;
    assert_eq!(uploads.count(), 2);
    let (_, hash, body) = uploads.of(MediaType::StickerPackThumbnail);
    assert_eq!(
        pack.thumbnail_direct_path.as_deref(),
        Some("/v/t62.thumbnail-sticker-pack/1.enc")
    );
    assert_eq!(
        STANDARD.encode(pack.thumbnail_enc_sha256.as_ref().unwrap()),
        hash
    );
    assert_eq!(
        crypto::sha256(&body).to_vec(),
        pack.thumbnail_enc_sha256.clone().unwrap()
    );
    // One key, the pack's, for both files.
    assert_eq!(pack.media_key, Some(vec![1; 32]));
    let thumbnail = decrypt(&body, &[1; 32], MediaType::StickerPackThumbnail);
    assert!(
        media::decrypt_verified(
            &body,
            &media::Keys::derive(&[1; 32], MediaType::StickerPack).unwrap()
        )
        .is_err()
    );
    assert_eq!(
        crypto::sha256(&thumbnail).to_vec(),
        pack.thumbnail_sha256.clone().unwrap()
    );
    // WA Web's own 2x2 grid: 25 px padding, 250 px cells, 50 px gap.
    let image = image::load_from_memory(&thumbnail).unwrap();
    assert_eq!(image.dimensions(), (600, 600));
    let pixel = |x, y| image.get_pixel(x, y).0;
    assert_eq!(pixel(150, 150), [255, 0, 0, 255]);
    assert_eq!(pixel(450, 150), [0, 255, 0, 255]);
    assert_eq!(pixel(150, 450), [0, 0, 255, 255]);
    assert_eq!(pixel(450, 450), [255, 255, 0, 255]);
    // Transparent padding and gaps; the cells reach their edges.
    for (x, y) in [
        (10, 10),
        (150, 10),
        (10, 150),
        (300, 150),
        (150, 300),
        (300, 300),
        (590, 590),
        (450, 590),
    ] {
        assert_eq!(pixel(x, y)[3], 0, "{x},{y}");
    }
    for (x, y) in [
        (26, 26),
        (273, 273),
        (326, 26),
        (573, 273),
        (26, 326),
        (573, 573),
    ] {
        assert_eq!(pixel(x, y)[3], 255, "{x},{y}");
    }
}

#[test]
fn the_preview_is_the_first_sticker_below_four() {
    assert_eq!(media::sticker_pack_preview(&[]).unwrap(), None);
    for count in 1..4 {
        let stickers: Vec<_> = (0..count).map(|n| webp(255, n * 80, 0)).collect();
        let preview = media::sticker_pack_preview(&stickers).unwrap().unwrap();
        assert_eq!(
            image::guess_format(&preview).unwrap(),
            image::ImageFormat::Png
        );
        let image = image::load_from_memory(&preview).unwrap();
        assert_eq!(image.dimensions(), (600, 600));
        assert_eq!(image.get_pixel(5, 5).0, [255, 0, 0, 255]);
        assert_eq!(image.get_pixel(595, 595).0, [255, 0, 0, 255]);
    }
    // A wide sticker is contained, centred, on transparency.
    let wide = encoded(
        &RgbaImage::from_pixel(400, 100, Rgba([0, 0, 255, 255])),
        image::ImageFormat::Png,
    );
    let image =
        image::load_from_memory(&media::sticker_pack_preview(&[wide]).unwrap().unwrap()).unwrap();
    assert_eq!(image.get_pixel(300, 300).0, [0, 0, 255, 255]);
    assert_eq!(image.get_pixel(300, 10).0[3], 0);
    assert_eq!(image.get_pixel(300, 590).0[3], 0);
    assert!(media::sticker_pack_preview(&[b"not an image".to_vec()]).is_err());
}

#[tokio::test]
async fn other_images_become_512_px_webp_stickers() {
    let tall = encoded(
        &RgbaImage::from_pixel(100, 400, Rgba([1, 2, 3, 255])),
        image::ImageFormat::Png,
    );
    let (pack, uploads) = prepare(&pack(png(255, 0, 255), vec![tall, webp(0, 255, 0)])).await;
    let (_, _, body) = uploads.of(MediaType::StickerPack);
    let entries = read_zip(&decrypt(&body, &[1; 32], MediaType::StickerPack));
    let converted = entry(&entries, pack.stickers[0].file_name.as_ref().unwrap());
    assert_eq!(
        image::guess_format(converted).unwrap(),
        image::ImageFormat::WebP
    );
    let image = image::load_from_memory(converted).unwrap();
    assert_eq!(image.dimensions(), (512, 512));
    assert_eq!(image.get_pixel(256, 256).0, [1, 2, 3, 255]);
    assert_eq!(image.get_pixel(10, 256).0[3], 0);
    assert_eq!(pack.stickers[0].is_animated, Some(false));
    let error = media::sticker_pack_webp(b"not an image", 3).unwrap_err();
    assert_eq!(error.to_string(), "sticker 3 could not be read as an image");
    assert_eq!(error.status_code(), Some(400));
    let error = media::sticker_pack_tray_icon(b"not an image").unwrap_err();
    assert_eq!(
        error.to_string(),
        "the sticker pack cover could not be read as an image"
    );
    assert_eq!(error.status_code(), Some(400));
    // Any image the `image` crate reads makes a tray icon.
    let tray = media::sticker_pack_tray_icon(&webp(9, 9, 9)).unwrap();
    assert_eq!(
        image::load_from_memory(&tray).unwrap().dimensions(),
        (252, 252)
    );
}

#[tokio::test]
async fn a_preview_without_a_direct_path_is_left_out() {
    let uploader = Uploader {
        paths: vec![(MediaType::StickerPackThumbnail, "")],
        ..Default::default()
    };
    let pack = prepare_with(
        &pack(png(1, 1, 1), vec![webp(1, 0, 0)]),
        &Hooks::default(),
        &uploader,
        "1@g.us",
    )
    .await
    .unwrap();
    assert_eq!(uploader.count(), 2);
    assert!(pack.thumbnail_direct_path.is_none());
    assert!(pack.thumbnail_sha256.is_none() && pack.thumbnail_enc_sha256.is_none());
    assert!(pack.direct_path.is_some());
    // A preview that fails to render only leaves the preview out.
    let uploader = Uploader::default();
    let hooks = Hooks {
        preview: Some(Err(())),
        ..Default::default()
    };
    let pack = prepare_with(
        &self::pack(png(1, 1, 1), vec![webp(1, 0, 0)]),
        &hooks,
        &uploader,
        "1@g.us",
    )
    .await
    .unwrap();
    assert_eq!(uploader.count(), 1);
    assert!(pack.thumbnail_direct_path.is_none() && pack.thumbnail_sha256.is_none());
    // The pack's own upload without one fails with 500, preview or not.
    let uploader = Uploader {
        paths: vec![(MediaType::StickerPack, "")],
        ..Default::default()
    };
    let error = prepare_with(
        &self::pack(png(1, 1, 1), vec![webp(1, 0, 0)]),
        &Hooks::default(),
        &uploader,
        "1@g.us",
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.to_string(),
        "the sticker pack upload returned no directPath"
    );
    assert_eq!(error.status_code(), Some(500));
}

#[tokio::test]
async fn reads_and_results_are_bounded_as_upstream() {
    let webp_head = |size: usize, fill: u8| {
        let mut b = vec![fill; size];
        b[..4].copy_from_slice(b"RIFF");
        b[8..16].copy_from_slice(b"WEBPVP8 ");
        b
    };
    let cases: Vec<(StickerPack, Hooks, &str)> = vec![
        (
            pack(vec![0; 16 * 1024 * 1024 + 1], vec![webp(1, 0, 0)]),
            Hooks::default(),
            "the sticker pack cover is over 16777216 bytes; at most 16 MB is read",
        ),
        // A WebP cover is read up to 16 MB too.
        (
            pack(
                webp_head(1024 * 1024 + 1, 1),
                vec![vec![0; 16 * 1024 * 1024 + 1]],
            ),
            Hooks::default(),
            "sticker 0 is over 16777216 bytes; at most 16 MB is read",
        ),
        (
            pack(
                png(1, 1, 1),
                vec![webp(1, 0, 0), webp_head(1024 * 1024 + 1, 2)],
            ),
            Hooks::default(),
            "sticker 1 is over 1048576 bytes; at most 1 MB is read",
        ),
        (
            pack(png(1, 1, 1), vec![webp(1, 0, 0), png(1, 2, 3)]),
            Hooks {
                webp: Some(vec![0; 1024 * 1024 + 1]),
                ..Default::default()
            },
            "sticker 1 is 1048577 bytes; WhatsApp takes at most 1 MB per sticker",
        ),
        (
            pack(png(1, 1, 1), vec![webp(1, 0, 0)]),
            Hooks {
                tray: Some(vec![0; 1024 * 1024 + 1]),
                ..Default::default()
            },
            "the sticker pack cover is larger than 1 MB",
        ),
        (
            pack(b"no image".to_vec(), vec![webp(1, 0, 0)]),
            Hooks::default(),
            "the sticker pack cover could not be read as an image",
        ),
        (
            pack(png(1, 1, 1), vec![b"no image".to_vec()]),
            Hooks::default(),
            "sticker 0 could not be read as an image",
        ),
        // The same image twice, once converted.
        (
            pack(png(1, 1, 1), vec![webp(1, 0, 0), png(1, 2, 3)]),
            Hooks {
                webp: Some(webp(1, 0, 0)),
                ..Default::default()
            },
            "sticker 1 is the same image as sticker 0",
        ),
    ];
    for (given, hooks, error) in cases {
        let uploader = Uploader::default();
        let got = prepare_with(&given, &hooks, &uploader, "1@g.us")
            .await
            .unwrap_err();
        assert_eq!(got.to_string(), error);
        assert_eq!(got.status_code(), Some(400), "{error}");
        assert_eq!(uploader.count(), 0, "{error}");
    }
    // Exactly at the limits is fine.
    let uploader = Uploader::default();
    let hooks = Hooks {
        webp: Some(webp_head(1024 * 1024, 3)),
        tray: Some(vec![0; 1024 * 1024]),
        preview: Some(Ok(None)),
        ..Default::default()
    };
    let pack = prepare_with(
        &pack(
            vec![0; 16 * 1024 * 1024],
            vec![webp_head(1024 * 1024, 4), png(1, 2, 3)],
        ),
        &hooks,
        &uploader,
        "1@g.us",
    )
    .await
    .unwrap();
    assert_eq!(pack.stickers.len(), 2);
}

#[tokio::test]
async fn a_pack_is_checked_in_upstreams_order_before_anything_is_read() {
    let good = || pack(png(1, 1, 1), vec![webp(1, 0, 0)]);
    let unreadable = || StickerPackSticker {
        data: Input::File("/nonexistent/sticker.webp".into()),
        emojis: None,
        accessibility_label: None,
    };
    let mut cases: Vec<(StickerPack, &str, &str)> = vec![];
    let mut p = good();
    p.name = " \n\u{feff}".into();
    p.publisher.clear();
    cases.push((
        p,
        "1@newsletter",
        "sticker packs cannot be sent to channels",
    ));
    let mut p = good();
    p.name = "\u{3000}\t".into();
    p.publisher.clear();
    cases.push((p, "1@g.us", "a sticker pack needs a name"));
    let mut p = good();
    p.publisher = "\u{2028}".into();
    p.cover = None;
    cases.push((p, "1@g.us", "a sticker pack needs a publisher"));
    let mut p = good();
    p.cover = None;
    p.stickers.clear();
    cases.push((p, "1@g.us", "a sticker pack needs a cover"));
    let mut p = good();
    p.stickers.clear();
    p.pack_id = Some("/".into());
    cases.push((p, "1@g.us", "a sticker pack needs at least one sticker"));
    let mut p = good();
    p.stickers = (0..61).map(|_| unreadable()).collect();
    cases.push((
        p,
        "1@g.us",
        "a sticker pack holds at most 60 stickers, got 61",
    ));
    let mut p = good();
    p.stickers = (0..60).map(|_| unreadable()).collect();
    p.stickers[0].emojis = Some(vec!["😀".into(); 100]);
    p.stickers[59].emojis = Some(vec!["😺".into(); 81]);
    p.pack_id = Some("/".into());
    cases.push((
        p,
        "1@g.us",
        "a sticker pack holds at most 180 emojis in total, got 181",
    ));
    for id in ["", "a b", "ä", "x/y", &"a".repeat(129)] {
        let mut p = good();
        p.stickers = vec![unreadable()];
        p.pack_id = Some(id.into());
        cases.push((
            p,
            "1@g.us",
            "packId may only use letters, digits, \".\", \"_\" and \"-\", up to 128 characters",
        ));
    }
    for (given, to, error) in cases {
        let got = prepare_with(&given, &Hooks::default(), &Uploader::default(), to)
            .await
            .unwrap_err();
        assert_eq!(got.to_string(), error);
        assert_eq!(got.status_code(), Some(400));
    }
    // A valid ID of every allowed character goes through.
    let mut p = good();
    p.pack_id = Some("Az09._-".into());
    let (message, _) = prepare(&p).await;
    assert_eq!(message.tray_icon_file_name.as_deref(), Some("Az09._-.png"));
    // Without one, the hook's random ID.
    let (message, _) = prepare(&good()).await;
    assert_eq!(message.sticker_pack_id.as_deref(), Some("random-id"));
    assert_eq!(
        message.tray_icon_file_name.as_deref(),
        Some("random-id.png")
    );
    assert!(message.pack_description.is_none());
}

#[test]
fn random_pack_ids_are_version_4_uuids() {
    let a = media::random_uuid().unwrap();
    let b = media::random_uuid().unwrap();
    assert_ne!(a, b);
    let re =
        regex::Regex::new("^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
            .unwrap();
    for _ in 0..64 {
        let id = media::random_uuid().unwrap();
        assert!(re.is_match(&id), "{id}");
    }
}

#[test]
fn the_zip_is_stored_and_unique_as_upstream_builds_it() {
    let zip = media::build_stored_zip(&[("x", b"123456789")]).unwrap();
    // The standard CRC-32 of "123456789".
    assert_eq!(
        u32::from_le_bytes(zip[14..18].try_into().unwrap()),
        0xcbf43926
    );
    assert_eq!(read_zip(&zip), [("x".to_string(), b"123456789".to_vec())]);
    let error = media::build_stored_zip(&[("a", b"1"), ("a", b"2")]).unwrap_err();
    assert_eq!(error.to_string(), "duplicate ZIP entry \"a\"");
    // Byte for byte what upstream writes for two entries.
    let zip = media::build_stored_zip(&[("a.webp", b"one"), ("b.png", b"")]).unwrap();
    // From upstream 7.3.1's buildStoredZip.
    let expected = "504b030414000000000000002100f1866c7a030000000300000006000000612e776562706f6e65\
504b03041400000000000000210000000000000000000000000005000000622e706e67504b0102140014000000\
000000002100f1866c7a0300000003000000060000000000000000000000000000000000612e77656270504b01\
02140014000000000000002100000000000000000000000000050000000000000000000000000027000000622e\
706e67504b05060000000002000200670000004a0000000000";
    assert_eq!(
        zip.iter().map(|b| format!("{b:02x}")).collect::<String>(),
        expected
    );
    assert_eq!(read_zip(&zip).len(), 2);
}

#[test]
fn a_pack_comes_from_upstream_content() {
    let buffer = |s: &[u8]| json!({"type": "Buffer", "data": STANDARD.encode(s)});
    let (content, modifiers) = content_from_json(&json!({
        "stickerPack": {
            "name": "Cats", "publisher": "Me", "description": "d", "packId": "p",
            "cover": {"url": "./cover.png"},
            "stickers": [{"data": buffer(b"one"), "emojis": ["😺"], "accessibilityLabel": "cat"}, {"data": {"url": "./2.webp"}}]
        },
        "mentions": ["1@s.whatsapp.net"]
    }))
    .unwrap();
    assert_eq!(modifiers.mentions, ["1@s.whatsapp.net"]);
    let Content::StickerPack(pack) = content else {
        panic!("{content:?}")
    };
    assert_eq!(
        (pack.name.as_str(), pack.publisher.as_str()),
        ("Cats", "Me")
    );
    assert_eq!(
        (pack.description.as_deref(), pack.pack_id.as_deref()),
        (Some("d"), Some("p"))
    );
    assert!(matches!(&pack.cover, Some(Input::Url(url)) if url == "./cover.png"));
    assert_eq!(pack.stickers.len(), 2);
    assert!(matches!(&pack.stickers[0].data, Input::Bytes(b) if &b[..] == b"one"));
    assert_eq!(
        pack.stickers[0].emojis.as_deref(),
        Some(&["😺".to_string()][..])
    );
    assert_eq!(pack.stickers[0].accessibility_label.as_deref(), Some("cat"));
    assert!(matches!(&pack.stickers[1].data, Input::Url(url) if url == "./2.webp"));
    assert!(pack.stickers[1].emojis.is_none() && pack.stickers[1].accessibility_label.is_none());
    // What upstream checks itself is left for its checks.
    let (content, _) = content_from_json(
        &json!({"stickerPack": {"name": 5, "cover": "", "stickers": "x", "packId": null}}),
    )
    .unwrap();
    let Content::StickerPack(pack) = content else {
        panic!("{content:?}")
    };
    assert!(pack.name.is_empty() && pack.publisher.is_empty());
    assert!(pack.cover.is_none() && pack.stickers.is_empty() && pack.pack_id.is_none());
    // Checked after the content keys before it, and before media.
    let (content, _) =
        content_from_json(&json!({"stickerPack": {}, "sticker": buffer(b"s")})).unwrap();
    assert!(matches!(content, Content::StickerPack(_)));
    let (content, _) =
        content_from_json(&json!({"stickerPack": {}, "limitSharing": true})).unwrap();
    assert!(matches!(content, Content::LimitSharing(true)));
    let (content, _) =
        content_from_json(&json!({"stickerPack": null, "sticker": buffer(b"s")})).unwrap();
    assert!(matches!(content, Content::Media(_)));
}

#[tokio::test]
async fn a_riff_file_that_is_not_webp_is_converted() {
    let mut wave = b"RIFF\x24\0\0\0WAVEfmt ".to_vec();
    wave.resize(44, 0);
    let converted = webp(1, 2, 3);
    let hooks = Hooks {
        webp: Some(converted.clone()),
        preview: Some(Ok(None)),
        ..Default::default()
    };
    let uploader = Uploader::default();
    let pack = prepare_with(
        &pack(png(1, 1, 1), vec![wave.clone()]),
        &hooks,
        &uploader,
        "1@g.us",
    )
    .await
    .unwrap();
    let (_, _, body) = uploader.of(MediaType::StickerPack);
    let entries = read_zip(&decrypt(&body, &[1; 32], MediaType::StickerPack));
    assert_eq!(
        entry(&entries, pack.stickers[0].file_name.as_ref().unwrap()),
        converted
    );
}
