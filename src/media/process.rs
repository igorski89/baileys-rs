//! Built-in metadata processors. Image/audio decoding runs on blocking workers.
use super::{Error, HttpClient, Input, MediaType, PrepareHooks, PrepareOptions, Thumbnail};
use futures_util::future::BoxFuture;
use image::{GenericImageView, ImageReader, codecs::jpeg::JpegEncoder, imageops::FilterType};
use std::{
    ffi::OsString,
    io::{Cursor, Read},
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    time::{Duration, Instant},
};

/// The formats ffmpeg may read for a video thumbnail. Others, like playlists,
/// can make it open more files than the one it is given (upstream 7.3.1,
/// a666c51e, GHSA-7jgx-6q7c-cxq7).
const FFMPEG_VIDEO_FORMATS: &str = "mov,mp4,m4a,3gp,3g2,mj2,matroska,webm,avi,asf,flv,mpeg,mpegts,mpegvideo,m4v,h264,hevc,ogg,gif,dv,mxf,rm,wtv";
/// The same for the audio waveform fallback, which is ours (upstream decodes
/// audio in JavaScript): audio containers only, no playlists.
const FFMPEG_AUDIO_FORMATS: &str =
    "mov,mp4,m4a,3gp,3g2,mj2,matroska,webm,ogg,mp3,wav,w64,flac,aac,amr,asf,caf,aiff,au,ac3,eac3";
/// The first frame takes well under a second, so ffmpeg is stuck if it needs this long.
const FFMPEG_TIMEOUT: Duration = Duration::from_secs(60);

/// ffmpeg's arguments that keep it to the one local file, in one format list.
fn ffmpeg_input(formats: &str) -> [&str; 5] {
    [
        "-nostdin",
        "-protocol_whitelist",
        "file",
        "-format_whitelist",
        formats,
    ]
}
/// A local path as an ffmpeg input that no protocol prefix can take over.
fn ffmpeg_file(path: &Path) -> OsString {
    let mut input = OsString::from("file:");
    input.push(path);
    input
}
/// Runs a processor and kills it once `timeout` passes.
fn run_with_timeout(command: &mut Command, timeout: Duration) -> Result<Output, Error> {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    // Read both pipes while waiting, so a full pipe can't stall the processor.
    let pipe = |mut reader: Box<dyn Read + Send>| {
        std::thread::spawn(move || {
            let mut bytes = vec![];
            reader.read_to_end(&mut bytes).map(|_| bytes)
        })
    };
    let stdout = pipe(Box::new(
        child.stdout.take().ok_or(Error::Input("processor pipe"))?,
    ));
    let stderr = pipe(Box::new(
        child.stderr.take().ok_or(Error::Input("processor pipe"))?,
    ));
    let deadline = Instant::now() + timeout;
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(Error::Input("media processor timed out"));
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let join = |handle: std::thread::JoinHandle<std::io::Result<Vec<u8>>>| {
        handle
            .join()
            .map_err(|_| Error::Input("processor pipe"))?
            .map_err(Error::from)
    };
    Ok(Output {
        status,
        stdout: join(stdout)?,
        stderr: join(stderr)?,
    })
}
use symphonia::core::{
    audio::SampleBuffer, codecs::DecoderOptions, errors::Error as AudioError,
    formats::FormatOptions, io::MediaSourceStream, meta::MetadataOptions, probe::Hint,
};

#[derive(Debug, Clone)]
pub struct ImageThumbnail {
    pub jpeg: Vec<u8>,
    pub original_width: u32,
    pub original_height: u32,
}

/// Decode an image and resize to the requested width, preserving aspect ratio.
/// Uses quality-50 JPEG; codec/resampler bytes may differ from Sharp/Jimp.
// JPEG has no alpha: like sharp, transparent pixels are flattened onto black.
fn flatten(image: image::DynamicImage) -> image::DynamicImage {
    if !image.color().has_alpha() {
        return image;
    }
    let mut rgba = image.to_rgba8();
    for pixel in rgba.pixels_mut() {
        let alpha = u32::from(pixel[3]);
        for channel in &mut pixel.0[..3] {
            *channel = ((u32::from(*channel) * alpha + 127) / 255) as u8;
        }
        pixel[3] = 255;
    }
    image::DynamicImage::ImageRgb8(image::DynamicImage::ImageRgba8(rgba).to_rgb8())
}
pub fn extract_image_thumb(mut input: impl Read, width: u32) -> Result<ImageThumbnail, Error> {
    if width == 0 {
        return Err(Error::Input("zero image width"));
    }
    let mut bytes = Vec::new();
    input.read_to_end(&mut bytes)?;
    let image = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()?
        .decode()?;
    let (original_width, original_height) = image.dimensions();
    let image = flatten(image);
    let height =
        ((original_height as f64 * width as f64 / original_width as f64).round() as u32).max(1);
    let resized = image
        .resize_exact(width, height, FilterType::Lanczos3)
        .to_rgb8();
    let mut jpeg = Vec::new();
    JpegEncoder::new_with_quality(&mut jpeg, 50).encode_image(&resized)?;
    Ok(ImageThumbnail {
        jpeg,
        original_width,
        original_height,
    })
}

/// Generate a quality-50 JPEG profile image with Sharp-style centered cover crop.
pub async fn generate_profile_picture(
    input: &Input,
    dimensions: Option<(u32, u32)>,
    http: &HttpClient,
    options: &PrepareOptions,
) -> Result<Vec<u8>, Error> {
    let (width, height) = dimensions.unwrap_or((640, 640));
    if width == 0 || height == 0 {
        return Err(Error::Input("zero profile dimensions"));
    }
    let mut reader = input.open(http, options).await?;
    tokio::task::spawn_blocking(move || {
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes)?;
        let image = ImageReader::new(Cursor::new(bytes))
            .with_guessed_format()?
            .decode()?;
        let resized = flatten(image)
            .resize_to_fill(width, height, FilterType::Lanczos3)
            .to_rgb8();
        let mut jpeg = Vec::new();
        JpegEncoder::new_with_quality(&mut jpeg, 50).encode_image(&resized)?;
        Ok(jpeg)
    })
    .await
    .map_err(|_| Error::Task)?
}

/// Source-compatible 64-bin first-channel waveform, including short/silent input.
pub fn waveform_from_samples(samples: &[f32]) -> [u8; 64] {
    let block = samples.len() / 64;
    if block == 0 {
        return [0; 64];
    }
    let mut averages = [0.0f64; 64];
    for (i, value) in averages.iter_mut().enumerate() {
        *value = samples[i * block..(i + 1) * block]
            .iter()
            .map(|x| f64::from(*x).abs())
            .sum::<f64>()
            / block as f64;
    }
    if averages.iter().any(|x| x.is_nan()) {
        return [0; 64];
    }
    let max = averages.iter().copied().fold(0.0f64, f64::max);
    let multiplier = max.powf(-1.0);
    averages.map(|x| (100.0 * (x * multiplier)).floor() as u8)
}

fn probe(bytes: Vec<u8>) -> Result<Box<dyn symphonia::core::formats::FormatReader>, Error> {
    let options = FormatOptions {
        enable_gapless: bytes.starts_with(b"OggS"),
        ..Default::default()
    };
    let stream = MediaSourceStream::new(Box::new(Cursor::new(bytes)), Default::default());
    Ok(symphonia::default::get_probe()
        .format(&Hint::new(), stream, &options, &MetadataOptions::default())?
        .format)
}
/// Whether a file is an animated WebP, as WhatsApp Web checks it: RIFF/WEBP
/// whose first chunk is VP8X with the animation bit set (upstream 7.2.1, #3085).
pub fn is_animated_webp(header: &[u8]) -> bool {
    header.starts_with(b"RIFF")
        && header.get(8..16) == Some(b"WEBPVP8X")
        && header.get(20).is_some_and(|flags| flags & 0x02 != 0)
}
/// Decode the first audio channel and calculate the upstream waveform.
pub fn audio_waveform(mut input: impl Read) -> Result<[u8; 64], Error> {
    let mut bytes = Vec::new();
    input.read_to_end(&mut bytes)?;
    let wav = bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WAVE");
    let mut format = probe(bytes)?;
    let track = format
        .default_track()
        .ok_or(Error::Input("audio track missing"))?;
    let id = track.id;
    // node-wav uses different positive and negative full-scale divisors.
    let positive_scale = if wav {
        use symphonia::core::codecs::*;
        match track.codec_params.codec {
            CODEC_TYPE_PCM_U8 => Some(128.0),
            CODEC_TYPE_PCM_S16LE => Some(32768.0),
            CODEC_TYPE_PCM_S24LE => Some(8388608.0),
            CODEC_TYPE_PCM_S32LE => Some(2147483648.0),
            _ => None,
        }
    } else if track.codec_params.codec == symphonia::core::codecs::CODEC_TYPE_FLAC {
        track
            .codec_params
            .bits_per_sample
            .map(|bits| 2.0f64.powi(bits as i32 - 1))
    } else {
        None
    };
    let mut decoder =
        symphonia::default::get_codecs().make(&track.codec_params, &DecoderOptions::default())?;
    let wav_min24 =
        wav && track.codec_params.codec == symphonia::core::codecs::CODEC_TYPE_PCM_S24LE;
    let flac = track.codec_params.codec == symphonia::core::codecs::CODEC_TYPE_FLAC;
    let mut samples = Vec::new();
    let mut last_frame_start = 0;
    loop {
        let packet = match format.next_packet() {
            Ok(p) => p,
            Err(AudioError::IoError(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e.into()),
        };
        if packet.track_id() != id {
            continue;
        }
        let decoded = decoder.decode(&packet)?;
        let channels = decoded.spec().channels.count();
        if channels == 0 {
            return Err(Error::Input("audio channels missing"));
        }
        let mut buffer = SampleBuffer::<f32>::new(decoded.capacity() as u64, *decoded.spec());
        buffer.copy_interleaved_ref(decoded);
        last_frame_start = samples.len();
        samples.extend(
            buffer
                .samples()
                .iter()
                .step_by(channels)
                .map(|x| match positive_scale {
                    Some(scale) if *x > 0.0 => (f64::from(*x) * scale / (scale - 1.0)) as f32,
                    // node-wav treats 0x800000 as positive due to its strict
                    // sign threshold, so the minimum 24-bit sample exceeds 1.
                    _ if wav_min24 && *x == -1.0 => (8388608.0 / 8388607.0) as f32,
                    _ => *x,
                }),
        );
    }
    if flac {
        // audio-decode 2.1.3 uses the incremental FLAC decoder without an EOF
        // flush. Its waveform excludes the final frame; preserve that boundary.
        samples.truncate(last_frame_start);
        if samples.is_empty() {
            return Err(Error::Input("FLAC waveform has no flushed frames"));
        }
    }
    Ok(waveform_from_samples(&samples))
}

/// Built-in hooks with a configurable FFmpeg executable path.
/// FFmpeg handles video thumbnails and audio codecs unsupported by Symphonia.
#[derive(Debug, Clone)]
pub struct MediaProcessors {
    pub ffmpeg: PathBuf,
}
impl Default for MediaProcessors {
    fn default() -> Self {
        Self {
            ffmpeg: "ffmpeg".into(),
        }
    }
}
impl MediaProcessors {
    fn waveform_file(&self, path: &Path) -> Result<[u8; 64], Error> {
        match audio_waveform(std::fs::File::open(path)?) {
            Ok(wave) => Ok(wave),
            Err(Error::Audio(AudioError::Unsupported(_))) => {
                // pan selects channel zero; -ac 1 would mix stereo channels.
                let out = run_with_timeout(
                    Command::new(&self.ffmpeg)
                        .args(["-v", "error"])
                        .args(ffmpeg_input(FFMPEG_AUDIO_FORMATS))
                        .arg("-i")
                        .arg(ffmpeg_file(path))
                        .args([
                            "-map",
                            "0:a:0",
                            "-af",
                            "pan=mono|c0=c0",
                            "-f",
                            "f32le",
                            "-acodec",
                            "pcm_f32le",
                            "pipe:1",
                        ]),
                    FFMPEG_TIMEOUT,
                )?;
                if !out.status.success() {
                    return Err(Error::Input("audio waveform processor failed"));
                }
                let (frames, trailing) = out.stdout.as_chunks::<4>();
                if !trailing.is_empty() {
                    return Err(Error::Input("invalid audio processor PCM output"));
                }
                let samples: Vec<f32> = frames.iter().map(|b| f32::from_le_bytes(*b)).collect();
                Ok(waveform_from_samples(&samples))
            }
            Err(e) => Err(e),
        }
    }
}
impl PrepareHooks for MediaProcessors {
    fn thumbnail(&self, path: PathBuf, kind: MediaType) -> BoxFuture<'_, Result<Thumbnail, Error>> {
        let ffmpeg = self.ffmpeg.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                if kind == MediaType::Image {
                    let thumb = extract_image_thumb(std::fs::File::open(path)?, 32)?;
                    return Ok(Thumbnail {
                        jpeg: Some(thumb.jpeg),
                        dimensions: Some((thumb.original_width, thumb.original_height)),
                    });
                }
                if kind != MediaType::Video {
                    return Err(Error::Input("thumbnail type unsupported"));
                }
                let result = (|| -> Result<Vec<u8>, Error> {
                    let mut file = tempfile::Builder::new().suffix(".jpg").tempfile()?;
                    let out = run_with_timeout(
                        Command::new(ffmpeg)
                            .args(["-v", "error"])
                            .args(ffmpeg_input(FFMPEG_VIDEO_FORMATS))
                            .args(["-ss", "00:00:00", "-i"])
                            .arg(ffmpeg_file(&path))
                            .args(["-y", "-vf", "scale=32:-1", "-vframes", "1", "-f", "image2"])
                            .arg(file.path()),
                        FFMPEG_TIMEOUT,
                    )?;
                    if !out.status.success() {
                        return Err(Error::Input("video thumbnail processor failed"));
                    }
                    let mut bytes = Vec::new();
                    file.read_to_end(&mut bytes)?;
                    Ok(bytes)
                })();
                match result {
                    Ok(jpeg) => Ok(Thumbnail {
                        jpeg: Some(jpeg),
                        dimensions: None,
                    }),
                    Err(error) => {
                        tracing::debug!(?error, "video thumbnail unavailable");
                        Ok(Thumbnail::default())
                    }
                }
            })
            .await
            .map_err(|_| Error::Task)?
        })
    }
    fn duration(&self, path: PathBuf) -> BoxFuture<'_, Result<Option<u32>, Error>> {
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let seconds = super::audio_duration(&mut std::fs::File::open(path)?)?;
                Ok(seconds.map(|n| n.trunc() as u32))
            })
            .await
            .map_err(|_| Error::Task)?
        })
    }
    fn audio_mimetype(&self, path: PathBuf) -> BoxFuture<'_, Result<Option<String>, Error>> {
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mimetype = super::audio_mimetype(&mut std::fs::File::open(path)?)?;
                Ok(mimetype.map(str::to_owned))
            })
            .await
            .map_err(|_| Error::Task)?
        })
    }
    fn video_metadata(
        &self,
        path: PathBuf,
    ) -> BoxFuture<'_, Result<Option<super::VideoMetadata>, Error>> {
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                Ok(super::video_metadata(&mut std::fs::File::open(path)?)?)
            })
            .await
            .map_err(|_| Error::Task)?
        })
    }
    fn animated_sticker(&self, path: PathBuf) -> BoxFuture<'_, Result<bool, Error>> {
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut header = Vec::new();
                std::fs::File::open(path)?
                    .take(21)
                    .read_to_end(&mut header)?;
                Ok(is_animated_webp(&header))
            })
            .await
            .map_err(|_| Error::Task)?
        })
    }
    fn waveform(&self, path: Option<PathBuf>) -> BoxFuture<'_, Result<Option<Vec<u8>>, Error>> {
        let processor = self.clone();
        Box::pin(async move {
            let Some(path) = path else {
                return Ok(None);
            };
            tokio::task::spawn_blocking(move || match processor.waveform_file(&path) {
                Ok(wave) => Ok(Some(wave.to_vec())),
                Err(error) => {
                    tracing::debug!(?error, "audio waveform unavailable");
                    Ok(None)
                }
            })
            .await
            .map_err(|_| Error::Task)?
        })
    }
}

#[cfg(test)]
mod processor_timeout_tests {
    use super::*;

    #[test]
    fn a_stuck_processor_is_killed_after_the_timeout() {
        let started = Instant::now();
        let result = run_with_timeout(
            Command::new("sh").args(["-c", "sleep 30"]),
            Duration::from_millis(200),
        );
        assert!(matches!(
            result,
            Err(Error::Input("media processor timed out"))
        ));
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn output_beyond_a_pipe_buffer_is_read_while_waiting() {
        let out = run_with_timeout(
            Command::new("sh").args(["-c", "head -c 1000000 /dev/zero; echo done >&2"]),
            Duration::from_secs(20),
        )
        .unwrap();
        assert!(out.status.success());
        assert_eq!(out.stdout.len(), 1_000_000);
        assert_eq!(out.stderr, b"done\n");
    }
}
