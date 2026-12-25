//! The header readers for audio duration and type, video details and animated
//! stickers, against upstream's (7.3.0's audio and video readers) on the same bytes.
use baileys_rs::media::{audio_duration, audio_mimetype, is_animated_webp, video_metadata};
use serde_json::{Value, json};
use std::io::Cursor;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/media_metadata.json")).unwrap()
}
fn hex(value: &Value) -> Vec<u8> {
    let text = value.as_str().unwrap().as_bytes();
    text.chunks(2)
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn cuts<'a>(case: &'a Value, input: &'a [u8]) -> impl Iterator<Item = (&'a [u8], &'a Value)> {
    case["cuts"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(i, expected)| (&input[..i * 13], expected))
}
fn duration(input: &[u8]) -> Value {
    json!(audio_duration(&mut Cursor::new(input)).unwrap())
}
fn same(actual: &Value, expected: &Value) -> bool {
    match (actual.as_f64(), expected.as_f64()) {
        (Some(a), Some(b)) => (a - b).abs() <= b * 1e-12,
        _ => actual == expected,
    }
}
#[test]
fn audio_durations_match_upstream_also_on_broken_files() {
    let fixture = fixture();
    let cases = fixture["durations"].as_array().unwrap();
    assert_eq!(cases.len(), 268);
    for case in cases {
        let (name, input) = (&case["name"], hex(&case["input"]));
        assert_eq!(
            json!(audio_mimetype(&mut Cursor::new(&input)).unwrap()),
            case["mimetype"],
            "{name}"
        );
        let actual = duration(&input);
        assert!(
            same(&actual, &case["expected"]),
            "{name}: {actual} != {}",
            case["expected"]
        );
        for (cut, expected) in cuts(case, &input) {
            let actual = duration(cut);
            assert!(
                same(&actual, expected),
                "{name} cut to {}: {actual} != {expected}",
                cut.len()
            );
        }
    }
}
#[test]
fn video_details_match_upstream_also_on_broken_files() {
    let read = |input: &[u8]| {
        json!(video_metadata(&mut Cursor::new(input)).unwrap().map(|v| {
            json!({"seconds": v.seconds, "width": v.size.map(|s| s.0), "height": v.size.map(|s| s.1)})
        }))
    };
    let fixture = fixture();
    let cases = fixture["videos"].as_array().unwrap();
    assert_eq!(cases.len(), 20);
    for case in cases {
        let input = hex(&case["input"]);
        assert_eq!(read(&input), case["expected"], "{}", case["name"]);
        for (cut, expected) in cuts(case, &input) {
            assert_eq!(
                read(cut),
                *expected,
                "{} cut to {}",
                case["name"],
                cut.len()
            );
        }
    }
}
#[test]
fn animated_stickers_are_told_apart_as_upstream() {
    for case in fixture()["stickers"].as_array().unwrap() {
        assert_eq!(
            json!(is_animated_webp(&hex(&case["input"]))),
            case["expected"],
            "{case}"
        );
    }
}
/// Upstream's own limits: a million frames are walked and the rest estimated,
/// and a file of tiny boxes is given up on.
#[test]
fn long_and_hostile_files_are_bounded() {
    let frame = [0xff, 0xf1, 0x50, 0x80, 0x00, 0xff, 0xfc];
    let frames = 1_500_000;
    let file = frame.repeat(frames);
    let seconds = audio_duration(&mut Cursor::new(file)).unwrap().unwrap();
    assert!((seconds - frames as f64 * 1024.0 / 44100.0).abs() < 1e-3);
    // An MP3 without a frame count header is scaled only once past the limit
    // (upstream 7.3.0): 72-byte frames of 576 samples at 8 kHz (MPEG 2.5 layer III, 8 kbps, mono).
    let mut frame = [0u8; 72];
    frame[..4].copy_from_slice(&[0xff, 0xe2, 0x18, 0xc0]);
    let frames = 1_100_000;
    let seconds = audio_duration(&mut Cursor::new(frame.repeat(frames)))
        .unwrap()
        .unwrap();
    assert!(
        (seconds - frames as f64 * 576.0 / 8000.0).abs() < 1e-3,
        "{seconds}"
    );

    // A movie header of 5 seconds behind many empty boxes.
    let with_tiny_boxes = |count| {
        let mut header = [0; 108];
        header[..8].copy_from_slice(b"\0\0\0\x6cmvhd");
        header[20..24].copy_from_slice(&1000u32.to_be_bytes());
        header[24..28].copy_from_slice(&5000u32.to_be_bytes());
        let mut movie = b"\0\0\0\x08free".repeat(count);
        movie.extend(header);
        let mut file = b"\0\0\0\x08ftyp".to_vec();
        file.extend(u32::try_from(8 + movie.len()).unwrap().to_be_bytes());
        file.extend(b"moov");
        file.extend(movie);
        Cursor::new(file)
    };
    assert_eq!(audio_duration(&mut with_tiny_boxes(10)).unwrap(), Some(5.0));
    assert!(video_metadata(&mut with_tiny_boxes(10)).unwrap().is_some());
    assert_eq!(audio_duration(&mut with_tiny_boxes(100_000)).unwrap(), None);
    assert_eq!(video_metadata(&mut with_tiny_boxes(100_000)).unwrap(), None);
}
