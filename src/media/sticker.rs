//! Stickers with sound (upstream 7.3.1's `Utils/sticker-sound.ts`, #3105)
//! and sticker packs (`Utils/sticker-pack.ts`, #3180 with 82fc7b46e8).
use super::{
    EncryptedFile, Error, HttpClient, Input, MediaType, MediaUploader, PrepareHooks,
    PrepareOptions, is_animated_webp,
};
use crate::proto;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::io::Read;

/// WAWebSoundStickerUtils.MAX_STICKER_AUDIO_BYTES
pub const MAX_STICKER_SOUND_BYTES: u64 = 1_000_000;
/// The default of WA Web's `sound_sticker_max_sound_duration_ms`.
pub const MAX_STICKER_SOUND_SECONDS: f64 = 30.0;
/// WA Web: WAWebStickerPackLimits.MAX_STICKERS_PER_PACK
pub const MAX_STICKERS_PER_PACK: usize = 60;
/// WA Web drops a pack with more emojis than this (3 per sticker).
pub const MAX_STICKER_PACK_EMOJIS: usize = MAX_STICKERS_PER_PACK * 3;
/// The largest file WA Web unpacks from a pack's ZIP.
pub const MAX_STICKER_PACK_ENTRY_BYTES: u64 = 1024 * 1024;
/// The largest non-WebP image read to convert into a sticker or the tray icon.
pub const MAX_STICKER_PACK_SOURCE_BYTES: u64 = 16 * 1024 * 1024;
/// The size of the tray icon (what WhatsApp for Android was reported to
/// accept, upstream's comment on WhiskeySockets/Baileys#1561).
pub const STICKER_PACK_TRAY_ICON_SIZE: u32 = 252;
/// Stickers converted from other formats get WhatsApp's usual sticker size.
pub const STICKER_SIZE: u32 = 512;
/// WA Web draws its pack preview as a 2x2 grid of the first stickers.
pub const STICKER_PACK_PREVIEW_SIZE: u32 = 600;
const PREVIEW_CELL: u32 = 250;
const PREVIEW_PADDING: u32 = 25;
const PREVIEW_GAP: u32 = 50;
const PREVIEW_GRID_COUNT: usize = 4;

fn rejected(message: impl Into<String>) -> Error {
    Error::Rejected(message.into())
}

/// WA Web never attaches a sound in channels, statuses or bot chats
/// (WAWebSoundStickerUtils.canCarryStickerAudio), with upstream's JID tests:
/// `@newsletter`, exactly `status@broadcast`, a legacy bot number on `c.us`
/// and any `@bot`. No destination can carry one.
pub fn can_carry_sticker_sound(jid: Option<&str>) -> bool {
    let Some(jid) = jid.filter(|j| !j.is_empty()) else {
        return true;
    };
    let user = jid.split('@').next().unwrap_or_default();
    let digits = |rest: &str, n: usize| rest.len() == n && rest.bytes().all(|c| c.is_ascii_digit());
    let bot = (user
        .strip_prefix("1313555")
        .is_some_and(|rest| digits(rest, 4))
        || user
            .strip_prefix("131655500")
            .is_some_and(|rest| digits(rest, 2)))
        && jid.ends_with("@c.us");
    !(jid.ends_with("@newsletter") || jid == "status@broadcast" || bot || jid.ends_with("@bot"))
}

/// A sticker's sound, read and checked.
#[derive(Debug, Clone, PartialEq)]
pub struct StickerSound {
    pub audio: Vec<u8>,
    pub mimetype: &'static str,
    /// The duration, rounded up.
    pub seconds: u32,
}

/// WA Web plays Opus in Ogg and MP4/M4A only.
fn sound_mimetype(sound: &[u8]) -> Option<&'static str> {
    let head = &sound[..sound.len().min(512)];
    if sound.starts_with(b"OggS") && head.windows(8).any(|w| w == b"OpusHead") {
        return Some("audio/ogg; codecs=opus");
    }
    (sound.get(4..8) == Some(b"ftyp")).then_some("audio/mp4")
}

/// Read an input whole on a blocking thread, at most `limit` bytes; `Ok(None)` past it.
async fn read_bounded(
    input: &Input,
    http: &HttpClient,
    options: &PrepareOptions,
    limit: impl FnOnce(&[u8]) -> u64 + Send + 'static,
) -> Result<Result<Vec<u8>, u64>, Error> {
    let reader = input.open(http, options).await?;
    tokio::task::spawn_blocking(move || {
        let mut reader = reader;
        let mut data = Vec::new();
        (&mut reader).take(12).read_to_end(&mut data)?;
        let limit = limit(&data);
        let read = data.len() as u64;
        if read <= limit {
            reader.take(limit + 1 - read).read_to_end(&mut data)?;
        }
        Ok(if data.len() as u64 > limit {
            Err(limit)
        } else {
            Ok(data)
        })
    })
    .await
    .map_err(|_| Error::Task)?
}

/// Read a sticker's sound and check the limits past which WhatsApp Web
/// would drop it, as upstream 7.3.1's `readStickerSound`: at most 1 MB, Ogg
/// Opus or MP4/M4A, and a readable duration of at most 30 seconds.
pub async fn read_sticker_sound(
    input: &Input,
    http: &HttpClient,
    options: &PrepareOptions,
) -> Result<StickerSound, Error> {
    let audio = read_bounded(input, http, options, |_| MAX_STICKER_SOUND_BYTES)
        .await?
        .map_err(|_| rejected("Sticker sound must not be larger than 1 MB"))?;
    let mimetype = sound_mimetype(&audio)
        .ok_or_else(|| rejected("Sticker sound must be Ogg Opus or MP4/M4A audio"))?;
    let duration = super::audio_duration(&mut std::io::Cursor::new(&audio))
        .ok()
        .flatten()
        .filter(|d| *d <= MAX_STICKER_SOUND_SECONDS)
        .ok_or_else(|| rejected("Sticker sound must be readable and at most 30 seconds long"))?;
    Ok(StickerSound {
        audio,
        mimetype,
        seconds: duration.ceil() as u32,
    })
}

/// Wrap a top-level sticker that carries a sound in `audioStickerMessage`,
/// as WAWebE2EProtoGenerator does (upstream 7.3.1's `wrapSoundSticker`).
pub fn wrap_sound_sticker(message: &mut proto::Message) {
    if message
        .sticker_message
        .as_ref()
        .is_some_and(|s| s.audio.is_some())
    {
        let sticker = message.sticker_message.take();
        message.audio_sticker_message = Some(Box::new(proto::message::FutureProofMessage {
            message: Some(Box::new(proto::Message {
                sticker_message: sticker,
                ..Default::default()
            })),
        }));
    }
}

/// One sticker of a [`StickerPack`] (upstream's `StickerPackSticker`).
#[derive(Debug, Clone)]
pub struct StickerPackSticker {
    /// A WebP image, at most 1 MB, sent as it is. Other images are converted
    /// to a 512x512 WebP ([`PrepareHooks::sticker_pack_webp`]).
    pub data: Input,
    /// The emojis it stands for; a pack carries at most 180 in total.
    pub emojis: Option<Vec<String>>,
    /// Text for screen readers.
    pub accessibility_label: Option<String>,
}
/// A sticker pack, sent as a `stickerPackMessage` that recipients can open
/// and save (upstream 7.3.1's `StickerPackOptions`). Checked as upstream
/// checks it, in its order, before anything is read or uploaded.
#[derive(Debug, Clone, Default)]
pub struct StickerPack {
    pub name: String,
    pub publisher: String,
    /// The pack's tray icon, made 252x252 PNG
    /// ([`PrepareHooks::sticker_pack_tray_icon`]); required.
    pub cover: Option<Input>,
    /// 1 to 60 stickers.
    pub stickers: Vec<StickerPackSticker>,
    pub description: Option<String>,
    /// 1 to 128 letters, digits, `.`, `_` and `-`; a random UUID when not
    /// set ([`PrepareHooks::sticker_pack_id`]).
    pub pack_id: Option<String>,
}

/// JavaScript's `String.prototype.trim` white space and line terminators.
fn js_space(c: char) -> bool {
    matches!(c, '\u{0009}'..='\u{000d}' | ' ' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}')
}

fn validate(pack: &StickerPack, jid: Option<&str>) -> Result<(), Error> {
    if jid.is_some_and(|j| j.ends_with("@newsletter")) {
        return Err(rejected("sticker packs cannot be sent to channels"));
    }
    if pack.name.trim_matches(js_space).is_empty() {
        return Err(rejected("a sticker pack needs a name"));
    }
    if pack.publisher.trim_matches(js_space).is_empty() {
        return Err(rejected("a sticker pack needs a publisher"));
    }
    if pack.cover.is_none() {
        return Err(rejected("a sticker pack needs a cover"));
    }
    if pack.stickers.is_empty() {
        return Err(rejected("a sticker pack needs at least one sticker"));
    }
    if pack.stickers.len() > MAX_STICKERS_PER_PACK {
        return Err(rejected(format!(
            "a sticker pack holds at most {MAX_STICKERS_PER_PACK} stickers, got {}",
            pack.stickers.len()
        )));
    }
    let emojis: usize = pack
        .stickers
        .iter()
        .map(|s| s.emojis.as_ref().map_or(0, Vec::len))
        .sum();
    if emojis > MAX_STICKER_PACK_EMOJIS {
        return Err(rejected(format!(
            "a sticker pack holds at most {MAX_STICKER_PACK_EMOJIS} emojis in total, got {emojis}"
        )));
    }
    if let Some(id) = &pack.pack_id
        && (!(1..=128).contains(&id.len())
            || !id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-')))
    {
        return Err(rejected(
            "packId may only use letters, digits, \".\", \"_\" and \"-\", up to 128 characters",
        ));
    }
    Ok(())
}

fn is_webp(data: &[u8]) -> bool {
    data.len() >= 12 && data.starts_with(b"RIFF") && &data[8..12] == b"WEBP"
}

/// Read an input, stopping once it passes `max`, or `max_webp` for a WebP
/// (a WebP sticker is sent unchanged, so it stops at the 1 MB limit).
async fn read_media(
    label: &str,
    input: &Input,
    http: &HttpClient,
    options: &PrepareOptions,
    max: u64,
    max_webp: u64,
) -> Result<Vec<u8>, Error> {
    read_bounded(input, http, options, move |head| {
        if is_webp(head) {
            max.min(max_webp)
        } else {
            max
        }
    })
    .await?
    .map_err(|limit| {
        rejected(format!(
            "{label} is over {limit} bytes; at most {} MB is read",
            limit / (1024 * 1024)
        ))
    })
}

/// 1980-01-01, the earliest MS-DOS date a ZIP entry can carry.
const DOS_DATE: u16 = (1 << 5) | 1;

/// A ZIP with every entry stored (not deflated), inside what WA Web's
/// WAWebMediaBoundedUnzip accepts: no ZIP64, no data descriptors, no
/// encryption flag and unique entry names (upstream's `buildStoredZip`).
pub fn build_stored_zip(entries: &[(&str, &[u8])]) -> Result<Vec<u8>, Error> {
    let mut locals = Vec::new();
    let mut central = Vec::new();
    let mut names = std::collections::HashSet::new();
    for (name, data) in entries {
        if !names.insert(*name) {
            return Err(rejected(format!("duplicate ZIP entry \"{name}\"")));
        }
        let mut crc = flate2::Crc::new();
        crc.update(data);
        let crc = crc.sum();
        let size = u32::try_from(data.len()).map_err(|_| Error::Range)?;
        let name_length = u16::try_from(name.len()).map_err(|_| Error::Range)?;
        let offset = u32::try_from(locals.len()).map_err(|_| Error::Range)?;
        let mut local = Vec::with_capacity(30);
        local.extend(0x04034b50u32.to_le_bytes());
        local.extend(20u16.to_le_bytes());
        local.extend([0; 6]); // flags, method, time
        local.extend(DOS_DATE.to_le_bytes());
        local.extend(crc.to_le_bytes());
        local.extend(size.to_le_bytes());
        local.extend(size.to_le_bytes());
        local.extend(name_length.to_le_bytes());
        local.extend([0; 2]);
        let mut entry = Vec::with_capacity(46);
        entry.extend(0x02014b50u32.to_le_bytes());
        entry.extend(20u16.to_le_bytes());
        entry.extend(20u16.to_le_bytes());
        entry.extend([0; 6]); // flags, method, time
        entry.extend(DOS_DATE.to_le_bytes());
        entry.extend(crc.to_le_bytes());
        entry.extend(size.to_le_bytes());
        entry.extend(size.to_le_bytes());
        entry.extend(name_length.to_le_bytes());
        entry.extend([0; 12]); // extra, comment, disk, attributes
        entry.extend(offset.to_le_bytes());
        locals.extend(local);
        locals.extend(name.as_bytes());
        locals.extend(*data);
        central.extend(entry);
        central.extend(name.as_bytes());
    }
    let count = u16::try_from(entries.len()).map_err(|_| Error::Range)?;
    let mut end = Vec::with_capacity(22);
    end.extend(0x06054b50u32.to_le_bytes());
    end.extend([0; 4]);
    end.extend(count.to_le_bytes());
    end.extend(count.to_le_bytes());
    end.extend(
        u32::try_from(central.len())
            .map_err(|_| Error::Range)?
            .to_le_bytes(),
    );
    end.extend(
        u32::try_from(locals.len())
            .map_err(|_| Error::Range)?
            .to_le_bytes(),
    );
    end.extend([0; 2]);
    locals.extend(central);
    locals.extend(end);
    Ok(locals)
}

/// `image` resized to fit `size`x`size`, centred on a transparent square
/// (sharp's `fit: 'contain'` with a transparent background).
fn contain(image: &image::DynamicImage, size: u32) -> image::RgbaImage {
    let fitted = image
        .resize(size, size, image::imageops::FilterType::Lanczos3)
        .to_rgba8();
    let mut canvas = image::RgbaImage::new(size, size);
    let x = (size - fitted.width()) / 2;
    let y = (size - fitted.height()) / 2;
    image::imageops::overlay(&mut canvas, &fitted, x.into(), y.into());
    canvas
}

fn encode(image: &image::RgbaImage, format: image::ImageFormat) -> Result<Vec<u8>, Error> {
    let mut out = std::io::Cursor::new(Vec::new());
    image.write_to(&mut out, format)?;
    Ok(out.into_inner())
}

/// A sticker that is not WebP as a 512x512 WebP, contained on a transparent
/// square (upstream with sharp). Lossless, and the first frame only: the
/// `image` crate writes neither lossy nor animated WebP.
pub fn sticker_pack_webp(data: &[u8], index: usize) -> Result<Vec<u8>, Error> {
    let image = image::load_from_memory(data)
        .map_err(|_| rejected(format!("sticker {index} could not be read as an image")))?;
    encode(&contain(&image, STICKER_SIZE), image::ImageFormat::WebP)
}

/// A pack's cover as its 252x252 PNG tray icon (upstream with sharp).
pub fn sticker_pack_tray_icon(cover: &[u8]) -> Result<Vec<u8>, Error> {
    let image = image::load_from_memory(cover)
        .map_err(|_| rejected("the sticker pack cover could not be read as an image"))?;
    encode(
        &contain(&image, STICKER_PACK_TRAY_ICON_SIZE),
        image::ImageFormat::Png,
    )
}

/// The pack's preview as WA Web draws it when a pack comes without one: the
/// first sticker on 600x600, or with four or more stickers a 2x2 grid of the
/// first four (250 px cells, 25 px padding, 50 px gap), as a PNG.
pub fn sticker_pack_preview(stickers: &[Vec<u8>]) -> Result<Option<Vec<u8>>, Error> {
    let Some(first) = stickers.first() else {
        return Ok(None);
    };
    if stickers.len() < PREVIEW_GRID_COUNT {
        let image = image::load_from_memory(first)?;
        return encode(
            &contain(&image, STICKER_PACK_PREVIEW_SIZE),
            image::ImageFormat::Png,
        )
        .map(Some);
    }
    let mut canvas = image::RgbaImage::new(STICKER_PACK_PREVIEW_SIZE, STICKER_PACK_PREVIEW_SIZE);
    for (index, sticker) in stickers.iter().take(PREVIEW_GRID_COUNT).enumerate() {
        let cell = contain(&image::load_from_memory(sticker)?, PREVIEW_CELL);
        let index = index as u32;
        let left = PREVIEW_PADDING + (index % 2) * (PREVIEW_CELL + PREVIEW_GAP);
        let top = PREVIEW_PADDING + (index / 2) * (PREVIEW_CELL + PREVIEW_GAP);
        image::imageops::overlay(&mut canvas, &cell, left.into(), top.into());
    }
    encode(&canvas, image::ImageFormat::Png).map(Some)
}

/// A random version 4 UUID, as `crypto.randomUUID` makes one.
pub fn random_uuid() -> Result<String, Error> {
    let mut b = [0u8; 16];
    getrandom::fill(&mut b).map_err(|_| crate::crypto::Error::Random)?;
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h: String = b.iter().map(|b| format!("{b:02x}")).collect();
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    ))
}

fn encrypt(data: Vec<u8>, kind: MediaType, key: [u8; 32]) -> Result<EncryptedFile, Error> {
    EncryptedFile::encrypt_with(std::io::Cursor::new(data), kind, key, false)
}

/// Zip, encrypt and upload a sticker pack, and return the
/// `stickerPackMessage` that points at it (upstream 7.3.1's
/// `prepareStickerPackMessage`): the stickers and the tray icon stored in a
/// ZIP encrypted with the sticker pack keys and uploaded to
/// `/mms/sticker-pack`, and a preview encrypted with the same media key and
/// the thumbnail keys, uploaded to `/mms/thumbnail-sticker-pack` beside it.
/// Everything is checked before anything is uploaded.
pub async fn prepare_sticker_pack(
    pack: &StickerPack,
    options: &PrepareOptions,
    http: &HttpClient,
    uploader: &dyn MediaUploader,
    hooks: &dyn PrepareHooks,
) -> Result<proto::message::StickerPackMessage, Error> {
    use proto::message::sticker_pack_message::Sticker;
    validate(pack, options.destination.as_deref())?;
    let cover = pack.cover.as_ref().ok_or(Error::Input("missing cover"))?;
    let cover = read_media(
        "the sticker pack cover",
        cover,
        http,
        options,
        MAX_STICKER_PACK_SOURCE_BYTES,
        MAX_STICKER_PACK_SOURCE_BYTES,
    )
    .await?;
    // One sticker at a time, so only its source is held while it is converted.
    let mut webps = Vec::with_capacity(pack.stickers.len());
    for (index, sticker) in pack.stickers.iter().enumerate() {
        let data = read_media(
            &format!("sticker {index}"),
            &sticker.data,
            http,
            options,
            MAX_STICKER_PACK_SOURCE_BYTES,
            MAX_STICKER_PACK_ENTRY_BYTES,
        )
        .await?;
        // Kept byte for byte, so animation and EXIF sticker metadata survive.
        webps.push(if is_webp(&data) {
            data
        } else {
            hooks.sticker_pack_webp(data, index).await?
        });
    }
    let mut file_names = std::collections::HashMap::new();
    let mut stickers = Vec::with_capacity(webps.len());
    for (index, (webp, given)) in webps.iter().zip(&pack.stickers).enumerate() {
        if webp.len() as u64 > MAX_STICKER_PACK_ENTRY_BYTES {
            return Err(rejected(format!(
                "sticker {index} is {} bytes; WhatsApp takes at most 1 MB per sticker",
                webp.len()
            )));
        }
        let file_name = format!(
            "{}.webp",
            STANDARD
                .encode(crate::crypto::sha256(webp))
                .replace('/', "-")
        );
        if let Some(first) = file_names.insert(file_name.clone(), index) {
            return Err(rejected(format!(
                "sticker {index} is the same image as sticker {first}"
            )));
        }
        stickers.push(Sticker {
            file_name: Some(file_name),
            is_animated: Some(is_animated_webp(webp)),
            emojis: given.emojis.clone().unwrap_or_default(),
            accessibility_label: given.accessibility_label.clone().filter(|l| !l.is_empty()),
            mimetype: Some("image/webp".into()),
            ..Default::default()
        });
    }
    let pack_id = match &pack.pack_id {
        Some(id) => id.clone(),
        None => hooks.sticker_pack_id()?,
    };
    let tray_icon_file_name = format!("{pack_id}.png");
    let tray_icon = hooks.sticker_pack_tray_icon(cover).await?;
    if tray_icon.len() as u64 > MAX_STICKER_PACK_ENTRY_BYTES {
        return Err(rejected("the sticker pack cover is larger than 1 MB"));
    }
    let mut entries: Vec<(&str, &[u8])> = stickers
        .iter()
        .zip(&webps)
        .map(|(s, w)| (s.file_name.as_deref().unwrap_or_default(), w.as_slice()))
        .collect();
    entries.push((&tray_icon_file_name, &tray_icon));
    let zip = build_stored_zip(&entries)?;
    let zip_length = zip.len() as u64;
    let grid = webps.len().min(PREVIEW_GRID_COUNT);
    let preview_source = if grid < PREVIEW_GRID_COUNT {
        webps[..1].to_vec()
    } else {
        webps[..grid].to_vec()
    };
    let preview = match hooks.sticker_pack_preview(preview_source).await {
        Ok(preview) => preview,
        Err(error) => {
            tracing::warn!(?error, "failed to render sticker pack preview");
            None
        }
    };
    let key = hooks.media_key()?;
    let pack_file = tokio::task::spawn_blocking(move || encrypt(zip, MediaType::StickerPack, key))
        .await
        .map_err(|_| Error::Task)??;
    // WA Web downloads the thumbnail with the pack's own media key.
    let preview_file = match preview {
        Some(preview) => Some(
            tokio::task::spawn_blocking(move || {
                encrypt(preview, MediaType::StickerPackThumbnail, key)
            })
            .await
            .map_err(|_| Error::Task)??,
        ),
        None => None,
    };
    let upload = |file: &EncryptedFile, kind| {
        uploader.upload_media(
            file.encrypted.path().to_owned(),
            kind,
            STANDARD.encode(file.metadata.file_enc_sha256),
            options.upload.clone(),
        )
    };
    let pack_upload = upload(&pack_file, MediaType::StickerPack);
    let (pack_result, preview_result) = match &preview_file {
        Some(file) => {
            let (pack, preview) = futures_util::try_join!(
                pack_upload,
                upload(file, MediaType::StickerPackThumbnail)
            )?;
            (pack, Some(preview))
        }
        None => (pack_upload.await?, None),
    };
    tracing::debug!(
        sticker_pack_id = pack_id,
        stickers = stickers.len(),
        "uploaded sticker pack"
    );
    let direct_path = pack_result
        .direct_path
        .filter(|p| !p.is_empty())
        .ok_or(Error::StickerPackNoDirectPath)?;
    let thumbnail_direct_path =
        preview_result.and_then(|r| r.direct_path.filter(|p| !p.is_empty()));
    if preview_file.is_some() && thumbnail_direct_path.is_none() {
        tracing::warn!(
            sticker_pack_id = pack_id,
            "sticker pack preview upload returned no directPath, sending without it"
        );
    }
    let thumbnail = preview_file
        .as_ref()
        .zip(thumbnail_direct_path)
        .map(|(file, path)| {
            (
                path,
                file.metadata.file_sha256,
                file.metadata.file_enc_sha256,
            )
        });
    // The fields WA Web fills in WAWebGenerateStickerPackMessageProto.
    Ok(proto::message::StickerPackMessage {
        sticker_pack_id: Some(pack_id),
        name: Some(pack.name.clone()),
        publisher: Some(pack.publisher.clone()),
        stickers,
        file_length: Some(pack_file.metadata.file_length),
        file_sha256: Some(pack_file.metadata.file_sha256.to_vec()),
        file_enc_sha256: Some(pack_file.metadata.file_enc_sha256.to_vec()),
        media_key: Some(key.to_vec()),
        direct_path: Some(direct_path),
        media_key_timestamp: Some(hooks.now_ms()?.div_euclid(1000)),
        pack_description: pack.description.clone().filter(|d| !d.is_empty()),
        tray_icon_file_name: Some(tray_icon_file_name),
        thumbnail_direct_path: thumbnail.as_ref().map(|t| t.0.clone()),
        thumbnail_sha256: thumbnail.as_ref().map(|t| t.1.to_vec()),
        thumbnail_enc_sha256: thumbnail.as_ref().map(|t| t.2.to_vec()),
        // Shown as the pack's file size.
        sticker_pack_size: Some(zip_length),
        ..Default::default()
    })
}
