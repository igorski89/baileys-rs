//! Duration and type of audio files, and duration and size of MP4/MOV videos,
//! from their headers, without decoding. Translated from upstream 7.3.0's
//! `audio-duration.ts` (first 7.2.1, #3095) and `getVideoMetadata` (#3083).
//!
//! Everything here parses untrusted input: every read is bounded, nothing is
//! allocated from a size field in the file, every loop has a fixed upper bound,
//! and malformed input gives `None` rather than an error.
use std::io::{self, Read, Seek, SeekFrom};

/// The largest single read the parsers make, and the size of a window when
/// walking frames.
const CHUNK_SIZE: u64 = 64 * 1024;
/// At most this many frames (ADTS, AMR, MP3) or MP4 fragment samples are walked.
/// Past it, frames are estimated from the bytes walked so far; fragment samples
/// make the duration unknown.
const MAX_FRAMES: u64 = 1 << 20;

/// Small reads are served from a block of this size, so neighbouring headers
/// share one file read.
const READ_AHEAD_SIZE: u64 = 4096;

/// Random access to the bytes of a file.
struct Source<'a, F> {
    file: &'a mut F,
    size: u64,
    block: Vec<u8>,
    block_start: u64,
}
impl<'a, F: Read + Seek> Source<'a, F> {
    fn new(file: &'a mut F) -> io::Result<Self> {
        let size = file.seek(SeekFrom::End(0))?;
        Ok(Self {
            file,
            size,
            block: vec![],
            block_start: 0,
        })
    }
    fn read_file(&mut self, offset: u64, length: u64) -> io::Result<Vec<u8>> {
        let length = length
            .min(CHUNK_SIZE * 2)
            .min(self.size.saturating_sub(offset));
        let mut data = Vec::with_capacity(length as usize);
        if length > 0 {
            self.file.seek(SeekFrom::Start(offset))?;
            self.file.by_ref().take(length).read_to_end(&mut data)?;
        }
        Ok(data)
    }
    /// Up to `length` bytes at `offset`; fewer only at the end of the file.
    fn read(&mut self, offset: u64, length: u64) -> io::Result<Vec<u8>> {
        if length > READ_AHEAD_SIZE {
            return self.read_file(offset, length);
        }
        let wanted = length.min(self.size.saturating_sub(offset));
        if offset < self.block_start || offset + wanted > self.block_start + self.block.len() as u64
        {
            self.block = self.read_file(offset, READ_AHEAD_SIZE)?;
            self.block_start = offset;
        }
        let start = (offset - self.block_start) as usize;
        let end = (start + wanted as usize).min(self.block.len());
        Ok(self.block.get(start..end).unwrap_or_default().to_vec())
    }
}
/// Serves small reads out of a sliding window, so walking thousands of frame
/// headers costs a few file reads.
#[derive(Default)]
struct Window {
    data: Vec<u8>,
    start: u64,
}
impl Window {
    /// The `length` bytes at `offset`, or `None` past the end of the file.
    fn get<F: Read + Seek>(
        &mut self,
        source: &mut Source<'_, F>,
        offset: u64,
        length: usize,
    ) -> io::Result<Option<&[u8]>> {
        let end = offset + length as u64;
        if offset < self.start || end > self.start + self.data.len() as u64 {
            self.data = source.read(offset, CHUNK_SIZE)?;
            self.start = offset;
        }
        let start = (offset - self.start) as usize;
        Ok(self.data.get(start..start + length))
    }
}
fn starts_with(data: &[u8], text: &[u8], offset: usize) -> bool {
    data.get(offset..)
        .is_some_and(|data| data.starts_with(text))
}
fn bytes<const N: usize>(data: &[u8], at: usize) -> Option<[u8; N]> {
    data.get(at..at.checked_add(N)?)?.try_into().ok()
}
fn be32(data: &[u8], at: usize) -> Option<u32> {
    bytes(data, at).map(u32::from_be_bytes)
}
fn be64(data: &[u8], at: usize) -> Option<u64> {
    bytes(data, at).map(u64::from_be_bytes)
}
fn le32(data: &[u8], at: usize) -> Option<u32> {
    bytes(data, at).map(u32::from_le_bytes)
}

// ---------------------------------------------------------------- MP4

/// A box of an MP4/MOV file; start and end exclude its header.
#[derive(Debug, Clone, Copy)]
struct Mp4Box {
    kind: [u8; 4],
    start: u64,
    end: u64,
}
/// A parse stops listing boxes after this many in total, so a file of tiny
/// boxes can't keep it busy.
const MAX_MP4_BOXES: u32 = 65536;
/// A longer edit list is ignored; the track's own duration is used instead.
const MAX_EDIT_LIST_ENTRIES: u32 = 64;

/// The version and flags of a full box, with its data from the start.
struct FullBox {
    version: u8,
    flags: u32,
    data: Vec<u8>,
}
impl FullBox {
    /// The u32 at `offset` of a version 0 box or `offset_v1` of a version 1 box.
    fn field(&self, offset: usize, offset_v1: usize) -> Option<u32> {
        match self.version {
            0 => be32(&self.data, offset),
            1 => be32(&self.data, offset_v1),
            _ => None,
        }
    }
    /// The same, where the version 1 field is a u64.
    fn wide_field(&self, offset: usize, offset_v1: usize) -> Option<f64> {
        match self.version {
            0 => be32(&self.data, offset).map(f64::from),
            1 => be64(&self.data, offset_v1).map(|v| v as f64),
            _ => None,
        }
    }
}
/// The summed sample durations of one track's fragments, and when the first of
/// them plays if the file says.
struct Fragments {
    total: f64,
    start: Option<f64>,
}
struct TimedHeader {
    timescale: u32,
    duration: u64,
}
impl TimedHeader {
    fn seconds(&self) -> f64 {
        self.duration as f64 / f64::from(self.timescale)
    }
}
fn find(boxes: &[Mp4Box], kind: &[u8; 4]) -> Option<Mp4Box> {
    boxes.iter().find(|b| &b.kind == kind).copied()
}
struct Mp4<'a, 'f, F> {
    source: &'a mut Source<'f, F>,
    /// How many more box headers this parse may read.
    budget: u32,
}
impl<'a, 'f, F: Read + Seek> Mp4<'a, 'f, F> {
    fn new(source: &'a mut Source<'f, F>) -> Self {
        Self {
            source,
            budget: MAX_MP4_BOXES,
        }
    }
    /// The boxes between `start` and `end`.
    fn boxes(&mut self, start: u64, end: u64) -> io::Result<Vec<Mp4Box>> {
        let mut boxes = vec![];
        let mut offset = start;
        while offset + 8 <= end && self.budget > 0 {
            self.budget -= 1;
            let header = self.source.read(offset, 16)?;
            let (Some(size), Some(kind)) = (be32(&header, 0), bytes(&header, 4)) else {
                break;
            };
            let (size, header_size) = match size {
                1 => match be64(&header, 8) {
                    Some(size) => (size, 16),
                    None => break,
                },
                // The box runs to the end of its parent.
                0 => (end - offset, 8),
                size => (u64::from(size), 8),
            };
            if size < header_size || size > end - offset {
                break;
            }
            boxes.push(Mp4Box {
                kind,
                start: offset + header_size,
                end: offset + size,
            });
            offset += size;
        }
        Ok(boxes)
    }
    fn children(&mut self, parent: Option<Mp4Box>) -> io::Result<Vec<Mp4Box>> {
        match parent {
            Some(parent) => self.boxes(parent.start, parent.end),
            None => Ok(vec![]),
        }
    }
    fn data(&mut self, of: Mp4Box, length: u64) -> io::Result<Vec<u8>> {
        self.source.read(of.start, length.min(of.end - of.start))
    }
    fn full_box(&mut self, of: Option<Mp4Box>, length: u64) -> io::Result<Option<FullBox>> {
        let Some(of) = of else { return Ok(None) };
        let data = self.data(of, length)?;
        Ok(be32(&data, 0).map(|head| FullBox {
            version: (head >> 24) as u8,
            flags: head & 0xff_ffff,
            data,
        }))
    }
    /// The timescale and duration of an mvhd or mdhd box, which share the
    /// layout of these two fields.
    fn timed_header(&mut self, of: Option<Mp4Box>) -> io::Result<Option<TimedHeader>> {
        let Some(of) = of else { return Ok(None) };
        let data = self.data(of, 32)?;
        // Fragmented MP4s leave the duration at 0, and all 1s means "unknown".
        let header = match data.first() {
            Some(0) => {
                be32(&data, 12).zip(be32(&data, 16).filter(|d| *d != u32::MAX).map(u64::from))
            }
            Some(1) => be32(&data, 20).zip(be64(&data, 24).filter(|d| *d != u64::MAX)),
            _ => None,
        };
        Ok(header
            .filter(|(timescale, duration)| *timescale != 0 && *duration != 0)
            .map(|(timescale, duration)| TimedHeader {
                timescale,
                duration,
            }))
    }
    fn handler(&mut self, media: &[Mp4Box]) -> io::Result<Option<[u8; 4]>> {
        match find(media, b"hdlr") {
            Some(hdlr) => Ok(bytes(&self.data(hdlr, 12)?, 8)),
            None => Ok(None),
        }
    }
    /// The presented length of a track, in the movie's timescale.
    fn edit_list_duration(&mut self, elst: Mp4Box) -> io::Result<Option<f64>> {
        let header = self.data(elst, 8)?;
        let Some(count) = be32(&header, 4) else {
            return Ok(None);
        };
        let (wide, entry_size) = match header[0] {
            0 => (false, 12),
            1 => (true, 20),
            _ => return Ok(None),
        };
        if count == 0 || count > MAX_EDIT_LIST_ENTRIES {
            return Ok(None);
        }
        let length = 8 + count as usize * entry_size;
        let data = self.data(elst, length as u64)?;
        if data.len() < length {
            return Ok(None);
        }
        // Every edit plays for its segment duration, including empty edits (a
        // gap before the track starts).
        let total: f64 = (0..count as usize)
            .filter_map(|i| {
                let at = 8 + i * entry_size;
                if wide {
                    be64(&data, at).map(|d| d as f64)
                } else {
                    be32(&data, at).map(f64::from)
                }
            })
            .sum();
        Ok(Some(total).filter(|total| *total != 0.0))
    }
    /// The summed sample durations of one trun box. Per-sample durations are
    /// walked through a window, up to `MAX_FRAMES` of them over the whole file.
    fn run_duration(
        &mut self,
        window: &mut Window,
        run: Mp4Box,
        default_duration: Option<u32>,
        walked: &mut u64,
    ) -> io::Result<Option<f64>> {
        let Some(trun) = self.full_box(Some(run), 8)? else {
            return Ok(None);
        };
        let Some(count) = be32(&trun.data, 4) else {
            return Ok(None);
        };
        if trun.flags & 0x100 == 0 {
            return Ok(default_duration.map(|d| f64::from(count) * f64::from(d)));
        }
        // Each sample record holds whichever of duration, size, flags and
        // composition offset the flags select.
        let record_size = 4 * u64::from((trun.flags & 0xf00).count_ones());
        let first = run.start
            + 8
            + if trun.flags & 0x01 != 0 { 4 } else { 0 }
            + if trun.flags & 0x04 != 0 { 4 } else { 0 };
        *walked += u64::from(count);
        if first + u64::from(count) * record_size > run.end || *walked > MAX_FRAMES {
            return Ok(None);
        }
        let mut total = 0.0;
        for i in 0..u64::from(count) {
            let record = window.get(self.source, first + i * record_size, 4)?;
            let Some(duration) = record.and_then(|data| be32(data, 0)) else {
                return Ok(None);
            };
            total += f64::from(duration);
        }
        Ok(Some(total))
    }
    /// The sample durations of one track over all of a fragmented file's movie
    /// fragments, and when the first of them plays.
    fn fragments_duration(
        &mut self,
        top_level: &[Mp4Box],
        track: u32,
        default_duration: Option<u32>,
    ) -> io::Result<Option<Fragments>> {
        let mut window = Window::default();
        let (mut walked, mut total) = (0, 0.0);
        let (mut start, mut first) = (None, true);
        for moof in top_level.iter().filter(|b| &b.kind == b"moof") {
            for traf in self.boxes(moof.start, moof.end)? {
                if &traf.kind != b"traf" {
                    continue;
                }
                let children = self.boxes(traf.start, traf.end)?;
                let Some(tfhd) = self.full_box(find(&children, b"tfhd"), 28)? else {
                    continue;
                };
                if be32(&tfhd.data, 4) != Some(track) {
                    continue;
                }
                // Optional fields: base data offset (0x01), sample description
                // index (0x02), default sample duration (0x08).
                let at = 8
                    + if tfhd.flags & 0x01 != 0 { 8 } else { 0 }
                    + if tfhd.flags & 0x02 != 0 { 4 } else { 0 };
                let default = Some(tfhd.flags & 0x08)
                    .filter(|flag| *flag != 0)
                    .and_then(|_| be32(&tfhd.data, at))
                    .or(default_duration);
                for run in children.iter().filter(|b| &b.kind == b"trun") {
                    match self.run_duration(&mut window, *run, default, &mut walked)? {
                        Some(duration) => total += duration,
                        None => return Ok(None),
                    }
                }
                // A leading fragment without samples doesn't say when the first
                // sample plays.
                if first && total != 0.0 {
                    start = self
                        .full_box(find(&children, b"tfdt"), 12)?
                        .and_then(|tfdt| tfdt.wide_field(4, 4));
                    first = false;
                }
            }
        }
        Ok((total != 0.0).then_some(Fragments { total, start }))
    }
    /// The fragments of track `id`, with its default sample duration from mvex.
    fn track_fragments(
        &mut self,
        top_level: &[Mp4Box],
        extends: &[Mp4Box],
        id: u32,
    ) -> io::Result<Option<Fragments>> {
        let mut default_duration = None;
        for trex in extends.iter().filter(|b| &b.kind == b"trex") {
            let trex = self.data(*trex, 20)?;
            if trex.len() >= 20 && be32(&trex, 4) == Some(id) {
                default_duration = be32(&trex, 12);
            }
        }
        self.fragments_duration(top_level, id, default_duration)
    }
    /// The duration of the first track with `handler` (sound or video) of an
    /// MP4/M4A file: the track's edit list (which trims the encoder's priming
    /// samples), else its media header, else the movie header. A fragmented file
    /// (as recorded by browsers) has none of these, so its mvex/mehd is used,
    /// else the track's fragments are added up. A file that starts with
    /// ordinary samples and goes on in fragments adds the fragments to its
    /// media header.
    fn track_duration(&mut self, handler: &[u8; 4]) -> io::Result<Option<f64>> {
        let top_level = self.boxes(0, self.source.size)?;
        let movie = self.children(find(&top_level, b"moov"))?;
        let mvhd_box = find(&movie, b"mvhd");
        let mvhd = self.timed_header(mvhd_box)?;
        let extends = self.children(find(&movie, b"mvex"))?;
        let mut found = None;
        for trak in movie.iter().filter(|b| &b.kind == b"trak") {
            let track = self.boxes(trak.start, trak.end)?;
            let media = self.children(find(&track, b"mdia"))?;
            if self.handler(&media)?.as_ref() != Some(handler) {
                continue;
            }
            let mdhd_box = find(&media, b"mdhd");
            let mdhd = self.timed_header(mdhd_box)?;
            // The track ID and timescale sit after the creation and
            // modification times, which are 64-bit in version 1.
            let id = self
                .full_box(find(&track, b"tkhd"), 24)?
                .and_then(|b| b.field(12, 20));
            let timescale = self.full_box(mdhd_box, 24)?.and_then(|b| b.field(12, 20));
            found = id
                .zip(timescale)
                .filter(|(id, timescale)| *id != 0 && *timescale != 0);
            let edits = self.children(find(&track, b"edts"))?;
            let edited = match (&mvhd, find(&edits, b"elst")) {
                (Some(_), Some(elst)) => self.edit_list_duration(elst)?,
                _ => None,
            };
            let edits_past_header = match (edited, &mvhd, &mdhd) {
                (Some(edited), Some(mvhd), Some(mdhd)) => {
                    edited / f64::from(mvhd.timescale) > mdhd.seconds()
                }
                _ => false,
            };
            if let (Some(mdhd), Some((id, _))) = (&mdhd, found)
                && !extends.is_empty()
                // Without a start time (tfdt is optional), fragments follow on
                // from the ordinary samples.
                && let Some(fragments) = self.track_fragments(&top_level, &extends, id)?
                && fragments.start.unwrap_or(mdhd.duration as f64) >= mdhd.duration as f64
                && !edits_past_header
            {
                return Ok(Some(
                    (mdhd.duration as f64 + fragments.total) / f64::from(mdhd.timescale),
                ));
            }
            if let (Some(mvhd), Some(edited)) = (&mvhd, edited) {
                return Ok(Some(edited / f64::from(mvhd.timescale)));
            }
            if let Some(mdhd) = mdhd {
                return Ok(Some(mdhd.seconds()));
            }
            break;
        }
        if let Some(mvhd) = mvhd {
            return Ok(Some(mvhd.seconds()));
        }
        // mehd holds the length of the whole fragmented movie, in the movie's timescale.
        let length = self
            .full_box(find(&extends, b"mehd"), 12)?
            .and_then(|mehd| mehd.wide_field(4, 4))
            .filter(|length| *length != 0.0);
        let timescale = self
            .full_box(mvhd_box, 24)?
            .and_then(|b| b.field(12, 20))
            .filter(|timescale| *timescale != 0);
        if let Some((length, timescale)) = length.zip(timescale) {
            return Ok(Some(length / f64::from(timescale)));
        }
        let Some((id, timescale)) = found else {
            return Ok(None);
        };
        let fragments = self.track_fragments(&top_level, &extends, id)?;
        Ok(fragments.map(|f| f.total / f64::from(timescale)))
    }
}

/// What a video file says about itself.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VideoMetadata {
    /// Rounded up, as WhatsApp Web does.
    pub seconds: Option<u32>,
    /// The size it is displayed at: a phone's portrait video, stored as
    /// landscape plus a rotation, is taller than wide.
    pub size: Option<(u32, u32)>,
}
/// The duration and display size of an MP4/MOV video, from its `moov` box.
/// `None` if the file is not an MP4/MOV or carries neither.
pub fn video_metadata(file: &mut (impl Read + Seek)) -> io::Result<Option<VideoMetadata>> {
    let mut source = Source::new(file)?;
    let size = source.size;
    let mut mp4 = Mp4::new(&mut source);
    let top_level = mp4.boxes(0, size)?;
    let Some(moov) = find(&top_level, b"moov") else {
        return Ok(None);
    };
    let movie = mp4.boxes(moov.start, moov.end)?;
    let movie_seconds = mp4
        .timed_header(find(&movie, b"mvhd"))?
        .map(|h| h.seconds());
    let budget = mp4.budget;
    // A fragmented video has no duration in its movie header, or one that only
    // covers its first part. Its own parse (and box budget), and the display
    // size below is still worth reading if it fails.
    let track_seconds = if find(&movie, b"mvex").is_some() {
        Mp4::new(&mut source).track_duration(b"vide").ok().flatten()
    } else {
        None
    };
    let mut mp4 = Mp4 {
        source: &mut source,
        budget,
    };
    // WA Web rounds the duration up; the proto field is a uint32.
    let mut metadata = VideoMetadata {
        seconds: [track_seconds, movie_seconds]
            .into_iter()
            .map(|seconds| seconds.unwrap_or(0.0).ceil())
            .find(|seconds| *seconds > 0.0 && *seconds <= f64::from(u32::MAX))
            .map(|seconds| seconds as u32),
        size: None,
    };
    for trak in movie.iter().filter(|b| &b.kind == b"trak") {
        let track = mp4.boxes(trak.start, trak.end)?;
        let media = mp4.children(find(&track, b"mdia"))?;
        let Some(tkhd) = find(&track, b"tkhd") else {
            continue;
        };
        if mp4.handler(&media)?.as_ref() != Some(b"vide") {
            continue;
        }
        let data = mp4.data(tkhd, 96)?;
        let matrix = match data.first() {
            Some(0) => 40,
            Some(1) => 52,
            _ => continue,
        };
        // Width and height follow the 3x3 matrix, as 16.16 fixed point.
        let length = |at| be32(&data, at).map(|v| ((u64::from(v) + 0x8000) >> 16) as u32);
        let (Some(width), Some(height)) = (length(matrix + 36), length(matrix + 40)) else {
            continue;
        };
        if width == 0 || height == 0 {
            continue;
        }
        // A 90 or 270 degree rotation zeroes the matrix's a and d entries.
        let rotated = be32(&data, matrix) == Some(0) && be32(&data, matrix + 16) == Some(0);
        metadata.size = Some(if rotated {
            (height, width)
        } else {
            (width, height)
        });
        break;
    }
    Ok(Some(metadata).filter(|m| m.seconds.is_some() || m.size.is_some()))
}

// ---------------------------------------------------------------- Ogg (Opus, Vorbis, FLAC, Speex)

const OGG_HEADER_SIZE: usize = 27;
/// Header, 255 lacing values and 255 segments of 255 bytes.
const OGG_MAX_PAGE_SIZE: u64 = 27 + 255 + 255 * 255;
const MAX_OGG_TAIL_CANDIDATES: usize = 64;

const OGG_CRC_TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut value = (i as u32) << 24;
        let mut bit = 0;
        while bit < 8 {
            value = if value & 0x8000_0000 != 0 {
                (value << 1) ^ 0x04c1_1db7
            } else {
                value << 1
            };
            bit += 1;
        }
        table[i] = value;
        i += 1;
    }
    table
};
fn ogg_crc(page: &[u8]) -> u32 {
    page.iter().enumerate().fold(0, |crc, (i, byte)| {
        // The checksum field itself counts as zeroes.
        let byte = if (22..26).contains(&i) { 0 } else { *byte };
        (crc << 8) ^ OGG_CRC_TABLE[usize::from((crc >> 24) as u8 ^ byte)]
    })
}
struct OggPage<'a> {
    /// Its length, header included.
    len: usize,
    serial: u32,
    /// `None` when no packet ends on this page.
    granule: Option<u64>,
    payload: &'a [u8],
}
/// The page at the start of `data`, if all of it is there and its checksum holds.
fn ogg_page(data: &[u8]) -> Option<OggPage<'_>> {
    if !data.starts_with(b"OggS") || *data.get(4)? != 0 {
        return None;
    }
    let segments = usize::from(*data.get(OGG_HEADER_SIZE - 1)?);
    let payload_start = OGG_HEADER_SIZE + segments;
    let end = payload_start
        + data
            .get(OGG_HEADER_SIZE..payload_start)?
            .iter()
            .map(|b| usize::from(*b))
            .sum::<usize>();
    let page = data.get(..end)?;
    if ogg_crc(page) != le32(page, 22)? {
        return None;
    }
    // Anything past 2^53 can't be a real sample count; -1 is above it too.
    let granule = bytes(page, 6).map(u64::from_le_bytes)?;
    Some(OggPage {
        len: end,
        serial: le32(page, 14)?,
        granule: Some(granule).filter(|granule| granule >> 32 <= 0x1f_ffff),
        payload: &page[payload_start..],
    })
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OggCodec {
    Opus,
    Vorbis,
    Speex,
    Flac,
}
/// The codec, sample rate and samples to skip, from a stream's first page's
/// identification header.
fn ogg_stream_info(packet: &[u8]) -> Option<(OggCodec, u32, u64)> {
    if packet.starts_with(b"OpusHead") && packet.len() >= 19 {
        // Opus granules always count 48 kHz samples, and include the pre-skip
        // the decoder drops.
        let pre_skip = bytes(packet, 10).map(u16::from_le_bytes)?.into();
        return Some((OggCodec::Opus, 48000, pre_skip));
    }
    if packet.starts_with(b"\x01vorbis") && packet.len() >= 16 {
        return Some((OggCodec::Vorbis, le32(packet, 12)?, 0));
    }
    if packet.starts_with(b"Speex   ") && packet.len() >= 40 {
        return Some((OggCodec::Speex, le32(packet, 36)?, 0));
    }
    // Ogg FLAC: 0x7F "FLAC", version, header count, "fLaC", then STREAMINFO.
    if packet.starts_with(b"\x7fFLAC") && starts_with(packet, b"fLaC", 9) && packet.len() >= 30 {
        return Some((OggCodec::Flac, flac_sample_rate(packet, 27)?, 0));
    }
    None
}
/// The serial of an Ogg stream, with its codec, sample rate and samples to skip.
type OggStream = (u32, (OggCodec, u32, u64));
/// Streams at the start of the file beyond this many are not looked at.
const MAX_OGG_STREAMS: usize = 16;
/// The serial and identification of the first audio stream. A Skeleton or
/// video stream can come before it: the first pages of all streams come before
/// anything else, each flagged as the beginning of its stream.
fn ogg_audio_stream<F: Read + Seek>(source: &mut Source<'_, F>) -> io::Result<Option<OggStream>> {
    let head = source.read(0, OGG_MAX_PAGE_SIZE)?;
    let mut offset = 0;
    for _ in 0..MAX_OGG_STREAMS {
        let Some(page) = head.get(offset..).and_then(ogg_page) else {
            return Ok(None);
        };
        if head[offset + 5] & 0x02 == 0 {
            return Ok(None);
        }
        if let Some(info) = ogg_stream_info(page.payload) {
            return Ok(Some((page.serial, info)));
        }
        offset += page.len;
    }
    Ok(None)
}
/// The granule position of the last page of the stream over its sample rate.
fn ogg_duration<F: Read + Seek>(source: &mut Source<'_, F>) -> io::Result<Option<f64>> {
    let Some((serial, (_, sample_rate, pre_skip))) =
        ogg_audio_stream(source)?.filter(|(_, (_, sample_rate, _))| *sample_rate != 0)
    else {
        return Ok(None);
    };
    // The last complete page starts within the last two maximum page sizes,
    // even if the file is cut short.
    let tail_start = source.size.saturating_sub(2 * OGG_MAX_PAGE_SIZE);
    let tail = source.read(tail_start, source.size - tail_start)?;
    // "OggS" can also turn up inside audio data; checking each candidate's
    // checksum costs up to a page, so a tail stuffed with fake page headers is
    // given up on after a few.
    let last = (0..tail.len())
        .rev()
        .filter(|offset| starts_with(&tail, b"OggS", *offset))
        .take(MAX_OGG_TAIL_CANDIDATES)
        .filter_map(|offset| ogg_page(&tail[offset..]))
        .filter(|page| page.serial == serial)
        .find_map(|page| page.granule);
    Ok(last
        .filter(|granule| *granule > pre_skip)
        .map(|granule| (granule - pre_skip) as f64 / f64::from(sample_rate)))
}

// ---------------------------------------------------------------- FLAC

fn flac_sample_rate(data: &[u8], at: usize) -> Option<u32> {
    let [a, b, c] = bytes(data, at)?;
    Some(u32::from(a) << 12 | u32::from(b) << 4 | u32::from(c) >> 4)
}
/// Total samples over the sample rate, both from the STREAMINFO block every
/// FLAC file starts with.
fn flac_duration(data: &[u8]) -> Option<f64> {
    if data.len() < 26 || data[4] & 0x7f != 0 {
        return None;
    }
    let sample_rate = flac_sample_rate(data, 18)?;
    let samples = u64::from(data[21] & 0x0f) << 32 | u64::from(be32(data, 22)?);
    (sample_rate != 0 && samples != 0).then(|| samples as f64 / f64::from(sample_rate))
}

// ---------------------------------------------------------------- WAV

/// Chunks before the data chunk beyond this many are not looked at.
const MAX_RIFF_CHUNKS: usize = 256;

/// The size of the data chunk over the byte rate from the fmt chunk.
fn wav_duration<F: Read + Seek>(source: &mut Source<'_, F>) -> io::Result<Option<f64>> {
    let mut byte_rate = 0;
    let mut size64 = 0;
    let mut offset = 12;
    for _ in 0..MAX_RIFF_CHUNKS {
        let header = source.read(offset, 24)?;
        let Some(size) = le32(&header, 4) else { break };
        if header.starts_with(b"fmt ") {
            // Format tag, channels, sample rate, then the average bytes per second.
            match le32(&header, 16) {
                Some(rate) if size >= 16 => byte_rate = rate,
                _ => return Ok(None),
            }
        } else if header.starts_with(b"ds64")
            && let Some(size) = bytes(&header, 16).map(u64::from_le_bytes)
        {
            // RF64 keeps the sizes that don't fit in 32 bits here: the RIFF
            // size, then the data size.
            size64 = size;
        } else if header.starts_with(b"data") {
            // Streamed WAVs leave the size at 0 or all 1s, and a cut-short file
            // has less than it says.
            let available = source.size - offset - 8;
            let declared = match size {
                u32::MAX if size64 != 0 => size64,
                size => u64::from(size),
            };
            let size = if declared == 0 || declared > available {
                available
            } else {
                declared
            };
            return Ok((byte_rate != 0).then(|| size as f64 / f64::from(byte_rate)));
        }
        // Chunks are padded to an even length.
        offset += 8 + u64::from(size) + u64::from(size % 2);
    }
    Ok(None)
}

// ---------------------------------------------------------------- frame counting (ADTS, AMR, MP3)

/// Walk the frames from `start`, asking `frame` for the length and sample count
/// of each, up to the end of the file or the first bytes that aren't a frame.
/// Gives the samples and where they run to.
fn count_frames<F: Read + Seek, const N: usize>(
    source: &mut Source<'_, F>,
    start: u64,
    frame: impl Fn([u8; N]) -> Option<(u64, u64)>,
) -> io::Result<(f64, u64)> {
    let mut window = Window::default();
    let (mut offset, mut samples, mut frames) = (start, 0, 0);
    while frames < MAX_FRAMES {
        let header = window.get(source, offset, N)?.and_then(|h| bytes(h, 0));
        let Some((length, count)) = header.and_then(&frame) else {
            break;
        };
        if offset + length > source.size {
            break;
        }
        samples += count;
        offset += length;
        frames += 1;
    }
    let mut samples = samples as f64;
    if frames == MAX_FRAMES && offset < source.size {
        samples *= (source.size - start) as f64 / (offset - start) as f64;
        offset = source.size;
    }
    Ok((samples, offset))
}
const ADTS_SAMPLE_RATES: [u32; 13] = [
    96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000, 7350,
];
fn is_adts(header: &[u8; 7]) -> bool {
    header[0] == 0xff && header[1] & 0xf6 == 0xf0
}
/// Each ADTS frame holds 1 to 4 raw blocks of 1024 samples, at the sample rate
/// of the first frame.
fn adts_duration<F: Read + Seek>(
    source: &mut Source<'_, F>,
    start: u64,
    first: [u8; 7],
) -> io::Result<Option<f64>> {
    let rate_index = |header: &[u8; 7]| header[2] >> 2 & 0x0f;
    let index = rate_index(&first);
    let Some(sample_rate) = ADTS_SAMPLE_RATES.get(usize::from(index)) else {
        return Ok(None);
    };
    let (samples, _) = count_frames(source, start, |header: [u8; 7]| {
        let length = u64::from(header[3] & 0x03) << 11
            | u64::from(header[4]) << 3
            | u64::from(header[5]) >> 5;
        (is_adts(&header) && rate_index(&header) == index && length >= 7)
            .then(|| (length, (u64::from(header[6] & 0x03) + 1) * 1024))
    })?;
    Ok(Some(samples / f64::from(*sample_rate)))
}
/// Sizes in bytes, header included, of each frame type; 15 is "no data", a
/// 1-byte frame of silence.
const AMR_NB_FRAME_SIZES: [u64; 16] = [13, 14, 16, 18, 20, 21, 27, 32, 6, 1, 1, 1, 1, 1, 1, 1];
const AMR_WB_FRAME_SIZES: [u64; 16] = [18, 24, 33, 37, 41, 47, 51, 59, 61, 6, 1, 1, 1, 1, 1, 1];
/// Every AMR frame is 20 ms; the frame type in each 1-byte header gives its size.
fn amr_duration<F: Read + Seek>(
    source: &mut Source<'_, F>,
    start: u64,
    sizes: &[u64; 16],
) -> io::Result<f64> {
    let (frames, _) = count_frames(source, start, |[header]: [u8; 1]| {
        // The first bit is always 0 in the storage format.
        (header & 0x80 == 0).then(|| (sizes[usize::from(header >> 3 & 0x0f)], 1))
    })?;
    Ok(frames * 0.02)
}

// ---------------------------------------------------------------- MP3

/// Kilobits per second by bitrate index. Index 0 is the "free" bitrate, which
/// can't be located without decoding; 15 is invalid.
const MP3_V1_L1: [u32; 15] = [
    0, 32, 64, 96, 128, 160, 192, 224, 256, 288, 320, 352, 384, 416, 448,
];
const MP3_V1_L2: [u32; 15] = [
    0, 32, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, 384,
];
const MP3_V1_L3: [u32; 15] = [
    0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320,
];
const MP3_V2_L1: [u32; 15] = [
    0, 32, 48, 56, 64, 80, 96, 112, 128, 144, 160, 176, 192, 224, 256,
];
const MP3_V2_L23: [u32; 15] = [0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160];
struct Mp3Frame {
    sample_rate: u32,
    samples: u32,
    length: usize,
    side_info: usize,
}
fn mp3_frame(data: &[u8], offset: usize) -> Option<Mp3Frame> {
    let [sync, kind, rates, mode]: [u8; 4] = bytes(data, offset)?;
    if sync != 0xff || kind & 0xe0 != 0xe0 {
        return None;
    }
    // MPEG 1, 2 and 2.5; layer 3 = I, 2 = II, 1 = III.
    let (v1, sample_rates) = match kind >> 3 & 0x03 {
        3 => (true, [44100, 48000, 32000]),
        2 => (false, [22050, 24000, 16000]),
        0 => (false, [11025, 12000, 8000]),
        _ => return None,
    };
    let sample_rate = *sample_rates.get(usize::from(rates >> 2 & 0x03))?;
    let layer = kind >> 1 & 0x03;
    let (table, samples) = match (layer, v1) {
        (3, true) => (MP3_V1_L1, 384),
        (3, false) => (MP3_V2_L1, 384),
        (2, true) => (MP3_V1_L2, 1152),
        (2, false) => (MP3_V2_L23, 1152),
        (1, true) => (MP3_V1_L3, 1152),
        (1, false) => (MP3_V2_L23, 576),
        _ => return None,
    };
    let bitrate = table.get(usize::from(rates >> 4)).filter(|b| **b != 0)? * 1000;
    let padding = u32::from(rates >> 1 & 0x01);
    let length = if layer == 3 {
        (12 * bitrate / sample_rate + padding) * 4
    } else {
        samples / 8 * bitrate / sample_rate + padding
    };
    let side_info = match (v1, mode >> 6 == 3) {
        (true, false) => 32,
        (true, true) | (false, false) => 17,
        (false, true) => 9,
    };
    Some(Mp3Frame {
        sample_rate,
        samples,
        length: length as usize,
        side_info,
    })
}
/// The first frame and where it is in the data at `start`. Junk or a mis-sized
/// tag can sit between an ID3 tag and the first frame, so after a tag it is
/// searched for; a frame header only counts if another one follows it (or the
/// file ends).
fn mp3_first_frame<F: Read + Seek>(
    source: &mut Source<'_, F>,
    start: u64,
    search: bool,
) -> io::Result<Option<(Vec<u8>, usize, Mp3Frame)>> {
    let data = source.read(start, CHUNK_SIZE)?;
    let candidates = match (search, data.len()) {
        (true, length) => length.saturating_sub(3),
        (false, _) => 1,
    };
    let whole = start + data.len() as u64 >= source.size;
    let found = (0..candidates).find_map(|offset| {
        let frame = mp3_frame(&data, offset)?;
        let next = offset + frame.length;
        (mp3_frame(&data, next).is_some() || (next >= data.len() && whole))
            .then_some((offset, frame))
    });
    Ok(found.map(|(offset, frame)| (data, offset, frame)))
}
/// The frame count from a Xing/Info or VBRI header in the first frame, else the
/// frames are counted: the bitrate of the first one says nothing about the rest
/// of a variable bitrate file.
fn mp3_duration<F: Read + Seek>(
    source: &mut Source<'_, F>,
    start: u64,
    search: bool,
) -> io::Result<Option<f64>> {
    let Some((data, offset, frame)) = mp3_first_frame(source, start, search)? else {
        return Ok(None);
    };
    let of_frames = |frames: u32| {
        Some(f64::from(frames) * f64::from(frame.samples) / f64::from(frame.sample_rate))
    };
    let xing = offset + 4 + frame.side_info;
    if (starts_with(&data, b"Xing", xing) || starts_with(&data, b"Info", xing))
        && be32(&data, xing + 4).is_some_and(|flags| flags & 0x01 != 0)
        && let Some(frames) = be32(&data, xing + 8)
    {
        return Ok(of_frames(frames));
    }
    // VBRI always sits 32 bytes after the frame header.
    let vbri = offset + 4 + 32;
    if starts_with(&data, b"VBRI", vbri)
        && let Some(frames) = be32(&data, vbri + 14)
    {
        return Ok(of_frames(frames));
    }
    // Leave out an ID3v1 tag at the end.
    let mut end = source.size;
    if end >= 128 && source.read(end - 128, 3)? == b"TAG" {
        end -= 128;
    }
    let audio_start = start + offset as u64;
    let (sample_rate, samples) = (frame.sample_rate, frame.samples);
    let (counted, counted_end) = count_frames(source, audio_start, |header: [u8; 4]| {
        mp3_frame(&header, 0)
            .filter(|next| next.sample_rate == sample_rate && next.samples == samples)
            .map(|next| (next.length as u64, u64::from(next.samples)))
    })?;
    // A damaged or cut-short frame ends the count early; what follows is
    // estimated from the frames before it.
    let walked = counted_end - audio_start;
    Ok((walked > 0).then(|| {
        counted * (end.max(counted_end) - audio_start) as f64
            / walked as f64
            / f64::from(sample_rate)
    }))
}

// ---------------------------------------------------------------- dispatch

/// ID3v2 tags stacked at the start beyond this many are not skipped.
const MAX_ID3_TAGS: usize = 4;
/// The offset past any ID3v2 tags at the start of the file.
fn skip_id3_tags<F: Read + Seek>(source: &mut Source<'_, F>) -> io::Result<u64> {
    let mut offset = 0;
    for _ in 0..MAX_ID3_TAGS {
        let header = source.read(offset, 10)?;
        if header.len() < 10 || !header.starts_with(b"ID3") {
            break;
        }
        // Meant as 7 bits per byte; like upstream, the top bits aren't masked.
        let size = u64::from(header[6]) << 21
            | u64::from(header[7]) << 14
            | u64::from(header[8]) << 7
            | u64::from(header[9]);
        let footer = header[5] & 0x10 != 0;
        offset += 10 + size + if footer { 10 } else { 0 };
    }
    Ok(offset)
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AudioFormat {
    Ogg,
    Wav,
    Amr,
    AmrWb,
    Mp4,
    Flac,
    Aac,
    Mp3,
}
/// The format of the audio in `source` and where it starts, past any ID3v2 tags.
fn detect_format<F: Read + Seek>(
    source: &mut Source<'_, F>,
) -> io::Result<Option<(AudioFormat, u64)>> {
    let head = source.read(0, 16)?;
    if head.starts_with(b"OggS") {
        return Ok(Some((AudioFormat::Ogg, 0)));
    }
    if (head.starts_with(b"RIFF") || head.starts_with(b"RF64")) && starts_with(&head, b"WAVE", 8) {
        return Ok(Some((AudioFormat::Wav, 0)));
    }
    if head.starts_with(b"#!AMR-WB\n") {
        return Ok(Some((AudioFormat::AmrWb, 9)));
    }
    if head.starts_with(b"#!AMR\n") {
        return Ok(Some((AudioFormat::Amr, 6)));
    }
    if bytes(&head, 4).is_some_and(|kind: [u8; 4]| {
        [
            b"ftyp", b"moov", b"mdat", b"free", b"skip", b"wide", b"pnot",
        ]
        .contains(&&kind)
    }) {
        return Ok(Some((AudioFormat::Mp4, 0)));
    }
    let start = skip_id3_tags(source)?;
    let frame = source.read(start, 7)?;
    if frame.starts_with(b"fLaC") {
        return Ok(Some((AudioFormat::Flac, start)));
    }
    if bytes(&frame, 0).is_some_and(|header| is_adts(&header)) {
        return Ok(Some((AudioFormat::Aac, start)));
    }
    // After an ID3 tag, a file is MP3 only if a frame is found.
    let mp3 = if start > 0 {
        mp3_first_frame(source, start, true)?.is_some()
    } else {
        mp3_frame(&frame, 0).is_some()
    };
    Ok(mp3.then_some((AudioFormat::Mp3, start)))
}
/// The duration in seconds of an Ogg (Opus, Vorbis, FLAC, Speex), MP4/M4A, MP3,
/// AAC (ADTS), WAV (also RF64), AMR or FLAC file. `None` for other formats and
/// for files whose duration can't be read.
pub fn audio_duration(file: &mut (impl Read + Seek)) -> io::Result<Option<f64>> {
    let mut source = Source::new(file)?;
    let source = &mut source;
    let Some((format, start)) = detect_format(source)? else {
        return Ok(None);
    };
    let duration = match format {
        AudioFormat::Ogg => ogg_duration(source)?,
        AudioFormat::Wav => wav_duration(source)?,
        AudioFormat::AmrWb => Some(amr_duration(source, start, &AMR_WB_FRAME_SIZES)?),
        AudioFormat::Amr => Some(amr_duration(source, start, &AMR_NB_FRAME_SIZES)?),
        AudioFormat::Mp4 => Mp4::new(source).track_duration(b"soun")?,
        AudioFormat::Flac => flac_duration(&source.read(start, 26)?),
        AudioFormat::Aac => match bytes(&source.read(start, 7)?, 0) {
            Some(header) => adts_duration(source, start, header)?,
            None => None,
        },
        AudioFormat::Mp3 => mp3_duration(source, start, start > 0)?,
    };
    Ok(duration.filter(|d| d.is_finite() && *d > 0.0 && *d <= f64::from(u32::MAX)))
}
/// The mimetype to send an audio file with, read from its headers, as WhatsApp
/// Web names them (WAWebMimeTypes): `None` for a format it has none for (FLAC,
/// AMR-WB, Ogg other than Opus) and for anything that isn't audio.
pub fn audio_mimetype(file: &mut (impl Read + Seek)) -> io::Result<Option<&'static str>> {
    let mut source = Source::new(file)?;
    let source = &mut source;
    Ok(match detect_format(source)? {
        Some((AudioFormat::Ogg, _)) => ogg_audio_stream(source)?
            .filter(|(_, (codec, _, _))| *codec == OggCodec::Opus)
            .map(|_| "audio/ogg; codecs=opus"),
        Some((AudioFormat::Wav, _)) => Some("audio/wav"),
        Some((AudioFormat::Amr, _)) => Some("audio/amr"),
        Some((AudioFormat::Mp4, _)) => Some("audio/mp4"),
        Some((AudioFormat::Aac, _)) => Some("audio/aac"),
        Some((AudioFormat::Mp3, _)) => Some("audio/mpeg"),
        Some((AudioFormat::AmrWb | AudioFormat::Flac, _)) | None => None,
    })
}
