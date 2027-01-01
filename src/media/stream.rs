use super::{Error, Keys, MediaType};
use crate::crypto;
use aes::cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use zeroize::Zeroizing;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Metadata {
    pub mac: [u8; 10],
    pub file_sha256: [u8; 32],
    pub file_enc_sha256: [u8; 32],
    pub file_length: u64,
    /// The streaming sidecar, when it was asked for
    /// ([`encrypt_stream_with_sidecar`]) and the file plays while it
    /// downloads ([`StreamableCheck`]).
    pub streaming_sidecar: Option<Vec<u8>>,
}
/// Upstream 7.3.0's streaming sidecar (1317da6d), which lets a receiver
/// play video and audio before the whole file has arrived: over the stream
/// `iv || ciphertext || mac`, the first 10 bytes of HMAC-SHA256 (the media
/// MAC key) of each 64 KiB slice plus the 16 bytes that follow it, and of
/// the rest when it is longer than those 16 bytes.
pub struct Sidecar {
    key: Zeroizing<[u8; 32]>,
    current: Hmac<Sha256>,
    /// Bytes in `current`'s slice so far.
    length: usize,
    /// The next slice, which starts 16 bytes before `current`'s ends.
    next: Option<Hmac<Sha256>>,
    hashes: Vec<u8>,
}
impl Sidecar {
    const SLICE: usize = 64 * 1024;
    const OVERLAP: usize = 16;
    pub fn new(mac_key: &[u8; 32]) -> Self {
        let key = Zeroizing::new(*mac_key);
        Self {
            current: Self::hmac(&key),
            key,
            length: 0,
            next: None,
            hashes: vec![],
        }
    }
    fn hmac(key: &[u8; 32]) -> Hmac<Sha256> {
        <Hmac<Sha256> as Mac>::new_from_slice(key).expect("HMAC key")
    }
    fn push(&mut self, slice: Hmac<Sha256>) {
        self.hashes
            .extend_from_slice(&slice.finalize().into_bytes()[..10]);
    }
    pub fn update(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let take = if self.length < Self::SLICE {
                let take = data.len().min(Self::SLICE - self.length);
                self.current.update(&data[..take]);
                take
            } else {
                let take = data.len().min(Self::SLICE + Self::OVERLAP - self.length);
                self.current.update(&data[..take]);
                self.next
                    .get_or_insert_with(|| Self::hmac(&self.key))
                    .update(&data[..take]);
                take
            };
            self.length += take;
            data = &data[take..];
            if self.length == Self::SLICE + Self::OVERLAP {
                let next = self.next.take().expect("the next slice has begun");
                let done = std::mem::replace(&mut self.current, next);
                self.push(done);
                self.length = Self::OVERLAP;
            }
        }
    }
    pub fn finish(mut self) -> Vec<u8> {
        if self.length > Self::OVERLAP {
            let last = std::mem::replace(&mut self.current, Self::hmac(&self.key));
            self.push(last);
        }
        std::mem::take(&mut self.hashes)
    }
}
/// Upstream master #3637 (768bb81062, `createStreamableCheck`): whether a file
/// plays while it downloads, read from its start. An MP4 whose index (`moov`)
/// comes after its media (`mdat`) doesn't, and with a streaming sidecar the
/// recipient's app tries anyway and fails to open it. Anything that isn't an
/// MP4, a size of 0 (to the end of the file) and broken box sizes count as
/// playable; 64-bit box sizes are followed.
#[derive(Debug, Default)]
pub struct StreamableCheck {
    header: [u8; 16],
    header_bytes: usize,
    skip: u64,
    not_first: bool,
    streamable: Option<bool>,
}
impl StreamableCheck {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn update(&mut self, data: &[u8]) {
        let mut pos = 0;
        while self.streamable.is_none() && pos < data.len() {
            if self.skip > 0 {
                let skipped = self.skip.min((data.len() - pos) as u64);
                self.skip -= skipped;
                pos += skipped as usize;
                continue;
            }
            self.header[self.header_bytes] = data[pos];
            self.header_bytes += 1;
            pos += 1;
            if self.header_bytes < 8 {
                continue;
            }
            let kind = &self.header[4..8];
            if kind == b"moov" || (!self.not_first && kind != b"ftyp") {
                self.streamable = Some(true);
            } else if kind == b"mdat" {
                self.streamable = Some(false);
            } else {
                // A size of 1 means that the real one follows as 64 bits.
                let size = u32::from_be_bytes(self.header[..4].try_into().unwrap());
                if size == 1 && self.header_bytes < 16 {
                    continue;
                }
                let size = if size == 1 {
                    u64::from_be_bytes(self.header[8..16].try_into().unwrap())
                } else {
                    u64::from(size)
                };
                match size.checked_sub(self.header_bytes as u64) {
                    Some(skip) => self.skip = skip,
                    // 0 means up to the end of the file, and anything else is broken.
                    None => self.streamable = Some(true),
                }
                self.header_bytes = 0;
                self.not_first = true;
            }
        }
    }
    pub fn is_streamable(&self) -> bool {
        self.streamable.unwrap_or(true)
    }
}
/// Stream to any writer without retaining the full input. Writers may contain partial data on error.
pub fn encrypt_stream(
    input: impl Read,
    output: impl Write,
    keys: &Keys,
    original: Option<&mut dyn Write>,
) -> Result<Metadata, Error> {
    encrypt_stream_with_sidecar(input, output, keys, original, false)
}
/// [`encrypt_stream`], also computing the streaming sidecar when `sidecar`
/// is set, whatever the media type (upstream computes it for video and
/// audio only: see [`EncryptedFile::encrypt_with_sidecar`]).
pub fn encrypt_stream_with_sidecar(
    mut input: impl Read,
    mut output: impl Write,
    keys: &Keys,
    mut original: Option<&mut dyn Write>,
    sidecar: bool,
) -> Result<Metadata, Error> {
    let mut aes = cbc::Encryptor::<aes::Aes256>::new(keys.cipher_key().into(), (&keys.iv).into());
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(keys.mac_key()).expect("HMAC key");
    mac.update(&keys.iv);
    let mut sidecar = sidecar.then(|| Sidecar::new(keys.mac_key()));
    let mut streamable = StreamableCheck::new();
    let check_streamable = sidecar.is_some();
    if let Some(sidecar) = sidecar.as_mut() {
        sidecar.update(&keys.iv);
    }
    let mut plain_hash = Sha256::new();
    let mut enc_hash = Sha256::new();
    let mut count = 0u64;
    let mut block = [0u8; 16];
    let mut used = 0usize;
    let mut buffer = Zeroizing::new(vec![0u8; 64 * 1024]);
    let mut write_block = |block: &mut [u8; 16]| -> Result<(), Error> {
        aes.encrypt_block_mut(block.into());
        mac.update(block);
        if let Some(sidecar) = sidecar.as_mut() {
            sidecar.update(block);
        }
        enc_hash.update(*block);
        output.write_all(block)?;
        Ok(())
    };
    loop {
        let n = match input.read(&mut buffer) {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        if n == 0 {
            break;
        }
        count = count.checked_add(n as u64).ok_or(Error::Range)?;
        plain_hash.update(&buffer[..n]);
        if check_streamable {
            streamable.update(&buffer[..n]);
        }
        if let Some(original) = original.as_mut() {
            original.write_all(&buffer[..n])?;
        }
        for byte in &buffer[..n] {
            block[used] = *byte;
            used += 1;
            if used == 16 {
                write_block(&mut block)?;
                used = 0;
            }
        }
    }
    block[used..].fill((16 - used) as u8);
    write_block(&mut block)?;
    let tag: [u8; 10] = mac.finalize().into_bytes()[..10].try_into().unwrap();
    let streaming_sidecar = sidecar
        .filter(|_| streamable.is_streamable())
        .map(|mut sidecar| {
            sidecar.update(&tag);
            sidecar.finish()
        });
    enc_hash.update(tag);
    output.write_all(&tag)?;
    output.flush()?;
    if let Some(original) = original {
        original.flush()?;
    }
    Ok(Metadata {
        mac: tag,
        file_sha256: plain_hash.finalize().into(),
        file_enc_sha256: enc_hash.finalize().into(),
        file_length: count,
        streaming_sidecar,
    })
}
/// Owned temporary files are deleted on failure/drop; callers may persist them explicitly.
pub struct EncryptedFile {
    pub encrypted: tempfile::NamedTempFile,
    pub original: Option<tempfile::NamedTempFile>,
    pub media_key: Zeroizing<[u8; 32]>,
    pub metadata: Metadata,
}
impl std::fmt::Debug for EncryptedFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedFile")
            .field("file_length", &self.metadata.file_length)
            .finish_non_exhaustive()
    }
}
impl EncryptedFile {
    pub fn encrypt(input: impl Read, kind: MediaType, save_original: bool) -> Result<Self, Error> {
        let mut key = [0u8; 32];
        getrandom::fill(&mut key).map_err(|_| crypto::Error::Random)?;
        Self::encrypt_with(input, kind, key, save_original)
    }
    pub fn encrypt_with(
        input: impl Read,
        kind: MediaType,
        key: [u8; 32],
        save_original: bool,
    ) -> Result<Self, Error> {
        Self::encrypt_with_options(input, kind, key, save_original, false)
    }
    /// [`Self::encrypt_with`], with the streaming sidecar of a video or
    /// audio file in its metadata, as upstream 7.3.0's `encryptedStream`
    /// computes it for `video` and `audio` (1317da6d).
    pub fn encrypt_with_sidecar(
        input: impl Read,
        kind: MediaType,
        key: [u8; 32],
        save_original: bool,
    ) -> Result<Self, Error> {
        let sidecar = matches!(kind, MediaType::Video | MediaType::Audio);
        Self::encrypt_with_options(input, kind, key, save_original, sidecar)
    }
    fn encrypt_with_options(
        input: impl Read,
        kind: MediaType,
        key: [u8; 32],
        save_original: bool,
        sidecar: bool,
    ) -> Result<Self, Error> {
        let key = Zeroizing::new(key);
        let keys = Keys::derive(key.as_ref(), kind)?;
        let mut encrypted = tempfile::Builder::new()
            .prefix(kind.as_str())
            .suffix("-enc")
            .tempfile()?;
        let mut original = if save_original {
            Some(
                tempfile::Builder::new()
                    .prefix(kind.as_str())
                    .suffix("-original")
                    .tempfile()?,
            )
        } else {
            None
        };
        let metadata = {
            let mut encrypted_writer = std::io::BufWriter::with_capacity(64 * 1024, &mut encrypted);
            let mut original_writer = original
                .as_mut()
                .map(|f| std::io::BufWriter::with_capacity(64 * 1024, f));
            encrypt_stream_with_sidecar(
                input,
                &mut encrypted_writer,
                &keys,
                original_writer.as_mut().map(|f| f as &mut dyn Write),
                sidecar,
            )?
        };
        Ok(Self {
            encrypted,
            original,
            media_key: key,
            metadata,
        })
    }
}
/// Full-file decryption with truncated HMAC verification, unlike the legacy download helper.
pub fn decrypt_verified(upload: &[u8], keys: &Keys) -> Result<Vec<u8>, Error> {
    let offset = upload
        .len()
        .checked_sub(10)
        .ok_or(crypto::Error::Authentication)?;
    let (ciphertext, tag) = upload.split_at(offset);
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(keys.mac_key()).expect("HMAC key");
    mac.update(&keys.iv);
    mac.update(ciphertext);
    mac.verify_truncated_left(tag)
        .map_err(|_| crypto::Error::Authentication)?;
    Ok(crypto::aes_decrypt_cbc_with_iv(
        ciphertext,
        keys.cipher_key(),
        &keys.iv,
    )?)
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Range {
    pub start_byte: Option<u64>,
    pub end_byte: Option<u64>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadPlan {
    pub range: Range,
    pub fetch_start: u64,
    /// Inclusive HTTP range endpoint, as upstream emits it.
    pub fetch_end: Option<u64>,
    pub previous_block_iv: bool,
    pub plaintext_offset: u64,
    pub auto_padding: bool,
    /// Check the trailing 10-byte MAC (upstream 7.0.2, GHSA-j837-5w38-8ccf).
    /// Only a full download can be checked: a range, or a response to a Range
    /// header the caller set (206), turns it off.
    pub verify_mac: bool,
}
impl DownloadPlan {
    pub fn new(range: Range) -> Result<Self, Error> {
        let chunk = range.start_byte.unwrap_or(0) / 16 * 16;
        let end = range
            .end_byte
            .filter(|e| *e != 0)
            .map(|e| (e / 16 * 16).checked_add(16).ok_or(Error::Range))
            .transpose()?;
        Ok(Self {
            range,
            fetch_start: chunk.saturating_sub(16),
            fetch_end: end,
            previous_block_iv: chunk != 0,
            plaintext_offset: chunk,
            auto_padding: end.is_none(),
            verify_mac: range.start_byte.unwrap_or(0) == 0 && range.end_byte.unwrap_or(0) == 0,
        })
    }
    pub fn range_header(&self) -> Option<String> {
        (self.fetch_start != 0 || self.fetch_end.is_some()).then(|| {
            format!(
                "bytes={}-{}",
                self.fetch_start,
                self.fetch_end.map(|e| e.to_string()).unwrap_or_default()
            )
        })
    }
}
/// Decrypt the body returned for a DownloadPlan, as upstream's
/// downloadEncryptedContent. With `verify_mac` the trailing partial block must be
/// the 10-byte MAC over iv || ciphertext, checked before the last block is
/// written; plaintext before it is written as it arrives, so it is untrusted
/// until this returns Ok. Without it, trailing partial blocks are ignored.
/// WhatsApp media ends with the first 10 bytes of HMAC-SHA256(macKey, iv || ciphertext).
const MEDIA_MAC_LENGTH: usize = 10;
pub fn decrypt_download(
    mut input: impl Read,
    mut output: impl Write,
    keys: &Keys,
    plan: &DownloadPlan,
) -> Result<u64, Error> {
    let mut cipher =
        cbc::Decryptor::<aes::Aes256>::new(keys.cipher_key().into(), (&keys.iv).into());
    let mut need_iv = plan.previous_block_iv;
    let mut block = [0u8; 16];
    let mut used = 0usize;
    let mut pending: Option<[u8; 16]> = None;
    let mut offset = plan.plaintext_offset;
    let mut emitted = 0u64;
    let ranged = plan.range.start_byte.is_some_and(|s| s != 0)
        || plan.range.end_byte.is_some_and(|e| e != 0);
    let mut push = |data: &[u8]| -> Result<(), Error> {
        let selected = if ranged {
            let start = plan
                .range
                .start_byte
                .unwrap_or(0)
                .saturating_sub(offset)
                .min(data.len() as u64) as usize;
            // No end byte means the rest of the file (upstream 7.2.2, #3108).
            let end = plan
                .range
                .end_byte
                .filter(|end| *end != 0)
                .unwrap_or(u64::MAX)
                .saturating_sub(offset)
                .min(data.len() as u64) as usize;
            &data[start.min(end)..end]
        } else {
            data
        };
        output.write_all(selected)?;
        emitted = emitted
            .checked_add(selected.len() as u64)
            .ok_or(Error::Range)?;
        offset = offset.checked_add(data.len() as u64).ok_or(Error::Range)?;
        Ok(())
    };
    let mut mac = plan.verify_mac.then(|| {
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(keys.mac_key()).expect("HMAC key");
        mac.update(&keys.iv);
        mac
    });
    let mut buffer = Zeroizing::new(vec![0u8; 64 * 1024]);
    loop {
        let n = match input.read(&mut buffer) {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        if n == 0 {
            break;
        }
        for byte in &buffer[..n] {
            block[used] = *byte;
            used += 1;
            if used != 16 {
                continue;
            }
            used = 0;
            if let Some(mac) = &mut mac {
                mac.update(&block);
            }
            if need_iv {
                cipher =
                    cbc::Decryptor::<aes::Aes256>::new(keys.cipher_key().into(), (&block).into());
                need_iv = false;
                continue;
            }
            cipher.decrypt_block_mut((&mut block).into());
            if plan.auto_padding {
                if let Some(previous) = pending.replace(block) {
                    push(&previous)?;
                }
            } else {
                push(&block)?;
            }
        }
    }
    if need_iv {
        return Err(crypto::Error::Padding.into());
    }
    if let Some(mac) = mac {
        if used != MEDIA_MAC_LENGTH {
            return Err(Error::Integrity("Media file is truncated or malformed"));
        }
        mac.verify_truncated_left(&block[..MEDIA_MAC_LENGTH])
            .map_err(|_| Error::Integrity("Media MAC mismatch"))?;
        if pending.is_none() && plan.auto_padding {
            return Err(Error::Integrity("Media file is empty"));
        }
    }
    if plan.auto_padding {
        let final_block = pending.ok_or(crypto::Error::Padding)?;
        let padding = usize::from(final_block[15]);
        if padding == 0
            || padding > 16
            || !final_block[16 - padding..]
                .iter()
                .all(|b| usize::from(*b) == padding)
        {
            return Err(crypto::Error::Padding.into());
        }
        push(&final_block[..16 - padding])?;
    }
    Ok(emitted)
}
