//! Chunked AES-256-GCM and the authenticated metadata document.

use aes_gcm::{AeadInOut, Aes256Gcm, Nonce, Tag};
use async_stream::try_stream;
use bytes::{Buf, Bytes, BytesMut};
use futures::{StreamExt, stream::BoxStream};
use object_store::{path::Path, *};
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_bytes::ByteArray;
use std::{ops::Range, sync::Arc};

use super::ranges::{aligned_range, decrypt_chunk, decrypt_span, read_ranges};
use crate::{
    codec::{Codec, SidecarMeta, retain},
    generation::{commit_e_tag, unix_ms},
    limits::{MetadataLimits, limit_error},
    upload::CiphertextParts,
};

pub(super) const CHUNK_AAD_LEGACY: u8 = 0;
pub(super) const CHUNK_AAD_BOUND: u8 = 1;

/// Per-object encryption metadata stored alongside the ciphertext.
///
/// Serialized as compact CBOR (single-letter field names) and persisted at
/// `meta/<location>` — the object's commit point. The ciphertext is part of
/// the document for a small object, otherwise the immutable payload object of
/// `generation` (or, for pre-0.10 documents without a generation, the legacy
/// `data/<location>` object). It is laid out as `ceil(size / chunk_size)` fixed-size encrypted
/// chunks.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Metadata {
    /// Size of the ciphertext in bytes (also the plaintext size, since
    /// AES-256-GCM in this implementation is length-preserving and the
    /// authentication tags are stored out-of-band in [`Metadata::aes_tags`]).
    #[serde(rename = "s")]
    pub(super) size: u64,

    /// Opaque commit token. New writes derive it from the generation; old
    /// nonce/ciphertext-derived tokens remain valid opaque strings. The token
    /// participates in metadata authentication, not payload checksum validation.
    #[serde(rename = "e")]
    pub(super) e_tag: Option<String>,

    /// Legacy field of the pre-0.10 mutable dual-object layout (the inner
    /// backend's ETag). Retained because it participates in the sealed AAD
    /// of existing documents; never populated by new writes.
    #[serde(rename = "o")]
    pub(super) original_tag: Option<String>,

    /// Legacy field of the pre-0.10 mutable dual-object layout (the inner
    /// backend's version). Retained because it participates in the sealed
    /// AAD of existing documents; never populated by new writes.
    #[serde(rename = "v")]
    pub(super) original_version: Option<String>,

    /// 12-byte base nonce, randomly generated per object. The per-chunk GCM
    /// nonce is derived as `derive_gcm_nonce(base_nonce, chunk_index)` so
    /// that every chunk uses a unique nonce under the shared key.
    #[serde(rename = "n")]
    pub(super) aes_nonce: ByteArray<12>,

    /// 16-byte AES-GCM authentication tag for each ciphertext chunk, in
    /// chunk-index order. The number of entries equals
    /// `ceil(size / chunk_size)`.
    #[serde(rename = "t")]
    pub(super) aes_tags: Vec<ByteArray<16>>,

    /// Plaintext chunk size (in bytes) the object was encrypted with.
    /// Recorded at write time so reads keep working even when the store is
    /// later reconfigured with a different chunk size. Metadata written by
    /// older versions lacks this field; readers then fall back to the
    /// store's configured chunk size.
    #[serde(rename = "c", default, skip_serializing_if = "Option::is_none")]
    pub(super) chunk_size: Option<u64>,

    /// Chunk authentication-data version.
    ///
    /// Older objects used an empty AAD for each AES-GCM chunk. New objects
    /// bind the chunk size and index into the chunk tag. This field lets
    /// path-authenticated metadata keep legacy objects readable after a
    /// copy/rename migration.
    #[serde(rename = "av", default, skip_serializing_if = "Option::is_none")]
    pub(super) chunk_aad_version: Option<u8>,

    /// Nonce used to authenticate the sidecar metadata with AES-GCM GMAC.
    #[serde(rename = "an", default, skip_serializing_if = "Option::is_none")]
    pub(super) auth_nonce: Option<ByteArray<12>>,

    /// Authentication tag over the logical path and metadata fields.
    #[serde(rename = "at", default, skip_serializing_if = "Option::is_none")]
    pub(super) auth_tag: Option<ByteArray<16>>,

    /// Identity of the commit and, without `inline`, the pointer to the
    /// ciphertext (see [`crate::generation`]). `None` means the legacy layout
    /// (`data/<location>`). Bound into the metadata authentication AAD when
    /// present (absent for pre-0.10 documents, whose AAD layout is
    /// preserved byte-for-byte).
    #[serde(rename = "g", default, skip_serializing_if = "Option::is_none")]
    pub(super) generation: Option<String>,

    /// Logical commit timestamp in milliseconds since the Unix epoch. Bound
    /// into the authenticated metadata for new writes.
    #[serde(rename = "m", default, skip_serializing_if = "Option::is_none")]
    pub(super) committed_at_ms: Option<u64>,

    /// Ciphertext of a small object. The chunk tags authenticate it, so the
    /// metadata tag does not cover it a second time.
    #[serde(rename = "p", default, skip_serializing_if = "Option::is_none")]
    pub(super) inline: Option<Bytes>,
}

impl SidecarMeta for Metadata {
    fn e_tag(&self) -> Option<&str> {
        self.e_tag.as_deref()
    }

    fn size(&self) -> u64 {
        self.size
    }

    fn generation(&self) -> Option<&str> {
        self.generation.as_deref()
    }

    fn committed_at_ms(&self) -> Option<u64> {
        self.committed_at_ms
    }

    fn inline(&self) -> Option<&Bytes> {
        self.inline.as_ref()
    }

    fn take_inline(&mut self) -> Option<Bytes> {
        self.inline.take()
    }

    fn cache_weight(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.aes_tags.capacity().saturating_mul(16)
            + self.inline.as_ref().map_or(0, Bytes::len)
            + [
                &self.e_tag,
                &self.original_tag,
                &self.original_version,
                &self.generation,
            ]
            .iter()
            .map(|s| s.as_ref().map_or(0, String::capacity))
            .sum::<usize>()
    }
}

/// Key, chunking and metadata-authentication policy of one store.
pub struct Crypto {
    pub(super) cipher: Arc<Aes256Gcm>,
    /// Reject legacy sidecar metadata that carries no authentication fields
    /// instead of accepting it with a warning.
    pub(super) strict: bool,
    /// Plaintext chunk size for new writes. Each chunk is encrypted
    /// independently with its own derived nonce and authentication tag.
    pub(super) chunk_size: u64,
    /// Physical multipart part size.
    pub(super) part_size: usize,
    pub(super) limits: MetadataLimits,
}

impl Crypto {
    fn chunks(&self, size: u64, chunk_size: u64) -> Result<usize> {
        self.limits.check_size(size, "EncryptedStore")?;
        if chunk_size == 0 || chunk_size > usize::MAX as u64 {
            return Err(limit_error(
                "EncryptedStore",
                "invalid encryption chunk size",
            ));
        }
        let count = usize::try_from(size.div_ceil(chunk_size))
            .map_err(|_| limit_error("EncryptedStore", "encryption chunk count overflow"))?;
        if count > self.limits.max_chunks || count > self.limits.max_metadata_bytes / 17 {
            return Err(limit_error(
                "EncryptedStore",
                "encryption metadata chunk limit exceeded",
            ));
        }
        Ok(count)
    }

    /// Chunk size an object was written with, preferring the size recorded
    /// in its metadata over the store's current configuration. Validation
    /// rejects zero and oversized values.
    fn read_chunk_size(&self, meta: &Metadata) -> u64 {
        meta.chunk_size.unwrap_or(self.chunk_size)
    }

    fn check_tags(&self, meta: &Metadata) -> Result<()> {
        if meta.aes_tags.len() != self.chunks(meta.size, self.read_chunk_size(meta))? {
            return Err(limit_error(
                "EncryptedStore",
                "encryption tag count does not match object size",
            ));
        }
        Ok(())
    }

    /// Encrypts whole chunks (and possibly a short last one) in place.
    fn encrypt(&self, encoder: &mut Encryptor, data: &mut [u8], location: &Path) -> Result<()> {
        for chunk in data.chunks_mut(self.chunk_size as usize) {
            let tag: [u8; 16] = self
                .cipher
                .encrypt_inout_detached(
                    &Nonce::from(derive_gcm_nonce(&encoder.nonce, encoder.index)),
                    &chunk_aad(self.chunk_size, encoder.index),
                    chunk.into(),
                )
                .map_err(|err| Error::Generic {
                    store: Self::NAME,
                    source: format!("AES256 encrypt failed for path {location}: {err:?}").into(),
                })?
                .into();
            encoder.index = encoder
                .index
                .checked_add(1)
                .ok_or_else(|| limit_error(Self::NAME, "encryption chunk counter exhausted"))?;
            encoder.tags.push(tag.into());
        }
        Ok(())
    }
}

/// Encryption state of one payload.
pub struct Encryptor {
    nonce: [u8; 12],
    index: u64,
    tags: Vec<ByteArray<16>>,
    /// Plaintext tail of a multipart upload, shorter than one chunk.
    plaintext: Vec<u8>,
    /// Ciphertext not yet handed to the backend.
    ciphertext: CiphertextParts,
}

impl Codec for Crypto {
    const NAME: &'static str = "EncryptedStore";
    type Meta = Metadata;
    type Encoder = Encryptor;

    fn limits(&self) -> &MetadataLimits {
        &self.limits
    }

    fn strict_listing(&self) -> bool {
        self.strict
    }

    fn check_size(&self, size: u64) -> Result<()> {
        self.chunks(size, self.chunk_size).map(drop)
    }

    fn validate(&self, location: &Path, meta: &Metadata) -> Result<()> {
        // Encoded size is bounded when a document is fetched or written.
        if meta.aes_tags.len() > self.limits.max_chunks {
            return Err(limit_error(
                Self::NAME,
                "encryption metadata limit exceeded",
            ));
        }
        // Authenticate before interpreting fields.
        verify_metadata(&self.cipher, location, meta, self.strict)?;
        self.check_tags(meta)
    }

    fn encoder(&self) -> Encryptor {
        Encryptor {
            nonce: rand_bytes(),
            index: 0,
            tags: Vec::new(),
            plaintext: Vec::new(),
            ciphertext: CiphertextParts::default(),
        }
    }

    fn encode(
        &self,
        encoder: &mut Encryptor,
        payload: PutPayload,
        location: &Path,
    ) -> Result<PutPayload> {
        // One mutable buffer for in-place encryption. A single uniquely owned
        // segment keeps its allocation.
        let mut data = Vec::from(Bytes::from(payload));
        self.encrypt(encoder, &mut data, location)?;
        Ok(data.into())
    }

    fn encode_part(
        &self,
        encoder: &mut Encryptor,
        payload: Option<PutPayload>,
        location: &Path,
    ) -> Result<Vec<PutPayload>> {
        let last = payload.is_none();
        for segment in payload.iter().flatten() {
            encoder.plaintext.extend_from_slice(segment);
        }
        let chunk_size = self.chunk_size as usize;
        let whole = match last {
            true => encoder.plaintext.len(),
            false => encoder.plaintext.len() / chunk_size * chunk_size,
        };
        if whole > 0 {
            let mut data = std::mem::take(&mut encoder.plaintext);
            encoder.plaintext = data.split_off(whole);
            self.encrypt(encoder, &mut data, location)?;
            encoder.ciphertext.push(data.into());
        }

        let mut parts = Vec::new();
        while encoder.ciphertext.len() >= self.part_size {
            parts.push(encoder.ciphertext.take(self.part_size));
        }
        if last && encoder.ciphertext.len() > 0 {
            parts.push(encoder.ciphertext.take(encoder.ciphertext.len()));
        } else if !parts.is_empty() {
            encoder.ciphertext.compact_tail();
        }
        Ok(parts)
    }

    fn commit(
        &self,
        encoder: Encryptor,
        size: u64,
        generation: String,
        inline: Option<Bytes>,
    ) -> Metadata {
        Metadata {
            size,
            e_tag: Some(commit_e_tag(&generation)),
            original_tag: None,
            original_version: None,
            aes_nonce: encoder.nonce.into(),
            aes_tags: encoder.tags,
            chunk_size: Some(self.chunk_size),
            chunk_aad_version: Some(CHUNK_AAD_BOUND),
            auth_nonce: None,
            auth_tag: None,
            generation: Some(generation),
            committed_at_ms: None,
            inline,
        }
    }

    /// The ciphertext chunks are not bound to the path (their AAD carries
    /// chunk size and index only), so a copy only needs its document resealed.
    fn recommit(&self, source: &Metadata, generation: String) -> Result<Metadata> {
        Ok(Metadata {
            e_tag: Some(commit_e_tag(&generation)),
            generation: Some(generation),
            original_tag: None,
            original_version: None,
            chunk_size: Some(self.read_chunk_size(source)),
            // Pinned, so that legacy ciphertext stays readable under the
            // resealed (authenticated) document.
            chunk_aad_version: Some(chunk_aad_version(source)?),
            ..source.clone()
        })
    }

    fn seal(&self, location: &Path, meta: &mut Metadata) -> Result<()> {
        meta.committed_at_ms = Some(unix_ms());
        self.check_tags(meta)?;
        seal_metadata(&self.cipher, location, meta)
    }

    fn decode_inline(&self, location: &Path, meta: &Metadata, data: &Bytes) -> Result<Bytes> {
        let chunk_size = self.read_chunk_size(meta);
        decrypt_span(&self.cipher, meta, chunk_size, 0, data.clone(), location)
    }

    async fn read<T: ObjectStore>(
        &self,
        store: &T,
        payload: &Path,
        location: &Path,
        meta: Arc<Metadata>,
        range: Range<u64>,
        mut options: GetOptions,
    ) -> Result<GetResult> {
        // Expand the request to whole-chunk boundaries: AES-GCM is not a
        // streaming cipher, so we must read each chunk in full to verify its
        // authentication tag before yielding the (possibly trimmed) plaintext.
        let chunk_size = self.read_chunk_size(&meta);
        let aligned = aligned_range(&range, chunk_size, meta.size);
        if aligned.is_empty() {
            options.range = None;
            options.head = true;
        } else {
            options.range = Some(GetRange::Bounded(aligned.clone()));
        }
        let mut res = store.get_opts(payload, options).await?;
        let attributes = std::mem::take(&mut res.attributes);
        let extensions = std::mem::take(&mut res.extensions);
        let backend = res.meta.clone();
        let stream = create_decryption_stream(
            res,
            self.cipher.clone(),
            meta,
            location.clone(),
            chunk_size as usize,
            (aligned.start / chunk_size) as usize,
            (range.start - aligned.start) as usize,
            range.end - range.start,
        );
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream),
            meta: backend,
            range,
            attributes,
            extensions,
        })
    }

    fn read_ranges<T: ObjectStore>(
        &self,
        store: &T,
        payload: &Path,
        location: &Path,
        meta: &Metadata,
        ranges: &[Range<u64>],
    ) -> impl Future<Output = Result<Vec<Bytes>>> + Send {
        let chunk_size = self.read_chunk_size(meta);
        read_ranges(
            store,
            payload,
            location,
            &self.cipher,
            meta,
            chunk_size,
            ranges,
        )
    }
}

/// Ciphertext spans up to this size are read with a single body read and
/// decrypted in place. File backends otherwise deliver small blocks, each
/// read on the blocking pool.
const WHOLE_READ_BYTES: u64 = 1024 * 1024;

/// Builds a [`BoxStream`] of plaintext bytes from the underlying ciphertext
/// stream returned by the backend.
///
/// Small spans are read whole. Larger ones are re-buffered into chunk-sized
/// blocks, and each block is decrypted in place using the supplied per-chunk
/// authentication tag. The leading and trailing bytes are trimmed so the
/// consumer only sees the caller's requested plaintext range:
///
/// - `start_idx` — index of the first chunk that intersects the request.
/// - `start_offset` — byte offset within the first chunk to begin yielding.
/// - `size` — total number of plaintext bytes to yield before completing.
///
/// The function expects the upstream stream to deliver every requested
/// ciphertext chunk in full. The final batch is bounded by the authenticated
/// object size, including a short last chunk; truncated batches are rejected.
#[allow(clippy::too_many_arguments)]
fn create_decryption_stream(
    res: GetResult,
    cipher: Arc<Aes256Gcm>,
    meta: Arc<Metadata>,
    location: Path,
    chunk_size: usize,
    start_idx: usize,
    start_offset: usize,
    size: u64,
) -> BoxStream<'static, Result<Bytes>> {
    try_stream! {
        if size == 0 { return; }
        let available = meta.size - start_idx as u64 * chunk_size as u64;
        let mut ciphertext_remaining = (size + start_offset as u64).div_ceil(chunk_size as u64)
            .saturating_mul(chunk_size as u64).min(available);
        if ciphertext_remaining <= WHOLE_READ_BYTES
            && res.range.end.saturating_sub(res.range.start) <= WHOLE_READ_BYTES
        {
            let mut data = res.bytes().await?;
            if (data.len() as u64) < ciphertext_remaining {
                Err(limit_error("EncryptedStore", "truncated encrypted data"))?;
            }
            data.truncate(ciphertext_remaining as usize);
            let plaintext = decrypt_span(
                &cipher, &meta, chunk_size as u64, start_idx as u64, data, &location,
            )?;
            yield retain(&plaintext, start_offset..start_offset + size as usize);
            return;
        }

        let mut stream = res.into_stream();
        let mut buf = BytesMut::new();
        let mut index = start_idx as u64;
        let mut skip = start_offset;
        let mut remaining = size;
        // Batch small crypto chunks to avoid allocating once per tiny chunk,
        // but never copy an unbounded upstream buffer into plaintext storage.
        let batch = (64 * 1024 / chunk_size).max(1) * chunk_size;
        while let Some(data) = stream.next().await {
            let mut data = data?;
            while !data.is_empty() {
                let target = (ciphertext_remaining.min(batch as u64)) as usize;
                if buf.is_empty() { buf.reserve(target); }
                let take = (target - buf.len()).min(data.len());
                buf.extend_from_slice(&data[..take]);
                data.advance(take);
                if buf.len() != target { continue; }
                let mut chunk = std::mem::take(&mut buf);
                for bytes in chunk.chunks_mut(chunk_size) {
                    decrypt_chunk(&cipher, &meta, chunk_size as u64, index, bytes, &location)?;
                    index += 1;
                }
                ciphertext_remaining -= chunk.len() as u64;
                let end = (skip as u64 + remaining).min(chunk.len() as u64) as usize;
                remaining -= (end - skip) as u64;
                yield retain(&chunk.freeze(), skip..end);
                skip = 0;
                if remaining == 0 { return; }
            }
        }
        // No partial batch is exposed: its required ciphertext never arrived.
        if remaining != 0 { Err(limit_error("EncryptedStore", "truncated encrypted data"))?; }
    }
    .boxed()
}

pub(super) fn normalize_chunk_size(chunk_size: u64) -> u64 {
    chunk_size.clamp(1, usize::MAX as u64)
}

pub(super) fn seal_metadata(
    cipher: &Aes256Gcm,
    location: &Path,
    meta: &mut Metadata,
) -> Result<()> {
    let nonce: [u8; 12] = rand_bytes();
    let aad = metadata_auth_aad(location, meta);
    let mut empty = [];
    let tag = cipher
        .encrypt_inout_detached(&Nonce::from(nonce), &aad, (&mut empty[..]).into())
        .map_err(|err| Error::Generic {
            store: "EncryptedStore",
            source: format!("metadata authentication failed for path {location}: {err:?}").into(),
        })?;
    let tag: [u8; 16] = tag.into();
    meta.auth_nonce = Some(nonce.into());
    meta.auth_tag = Some(tag.into());
    Ok(())
}

fn verify_metadata(
    cipher: &Aes256Gcm,
    location: &Path,
    meta: &Metadata,
    strict: bool,
) -> Result<()> {
    let (nonce, tag) = match (meta.auth_nonce.as_ref(), meta.auth_tag.as_ref()) {
        (Some(nonce), Some(tag)) => (nonce, tag),
        (None, None) => {
            // `chunk_aad_version`, the generation pointer, the commit
            // timestamp and inline payloads were introduced together with (or
            // after) metadata authentication: every writer that records them
            // also seals the document. Their presence without authentication
            // fields therefore means the fields were stripped (a downgrade
            // attack) or the document is corrupted — never genuine legacy
            // metadata.
            if meta.chunk_aad_version.is_some()
                || meta.generation.is_some()
                || meta.committed_at_ms.is_some()
                || meta.inline.is_some()
            {
                return Err(Error::Generic {
                    store: "EncryptedStore",
                    source: format!("stripped metadata authentication fields for path {location}")
                        .into(),
                });
            }
            if strict {
                return Err(Error::Generic {
                    store: "EncryptedStore",
                    source: format!(
                        "unauthenticated legacy metadata rejected (strict mode) for path {location}"
                    )
                    .into(),
                });
            }
            chunk_aad_version(meta)?;
            log::warn!(
                "EncryptedStore: accepting unauthenticated legacy metadata for {location}; \
                 rewrite the object (or copy/rename it) to seal it, then enable \
                 strict metadata authentication"
            );
            return Ok(());
        }
        (None, Some(_)) => {
            return Err(Error::Generic {
                store: "EncryptedStore",
                source: format!("missing metadata authentication nonce for path {location}").into(),
            });
        }
        (Some(_), None) => {
            return Err(Error::Generic {
                store: "EncryptedStore",
                source: format!("missing metadata authentication tag for path {location}").into(),
            });
        }
    };

    let aad = metadata_auth_aad(location, meta);
    let mut empty = [];
    cipher
        .decrypt_inout_detached(
            &Nonce::from(**nonce),
            &aad,
            (&mut empty[..]).into(),
            &Tag::from(**tag),
        )
        .map_err(|err| Error::Generic {
            store: "EncryptedStore",
            source: format!("metadata authentication failed for path {location}: {err:?}").into(),
        })?;
    chunk_aad_version(meta)?;
    Ok(())
}

fn metadata_auth_aad(location: &Path, meta: &Metadata) -> Vec<u8> {
    let mut aad = Vec::with_capacity(
        meta.aes_tags
            .len()
            .saturating_mul(24)
            .saturating_add(location.as_ref().len())
            .saturating_add(256),
    );
    aad.extend_from_slice(b"anda_object_store.encrypted.metadata.v1");
    push_bytes(&mut aad, location.as_ref().as_bytes());
    aad.extend_from_slice(&meta.size.to_le_bytes());
    push_opt_str(&mut aad, meta.e_tag.as_deref());
    push_opt_str(&mut aad, meta.original_tag.as_deref());
    push_opt_str(&mut aad, meta.original_version.as_deref());
    push_bytes(&mut aad, meta.aes_nonce.as_slice());
    push_opt_u64(&mut aad, meta.chunk_size);
    push_opt_u8(&mut aad, meta.chunk_aad_version);
    aad.extend_from_slice(&(meta.aes_tags.len() as u64).to_le_bytes());
    for tag in &meta.aes_tags {
        push_bytes(&mut aad, tag.as_slice());
    }
    // Documents sealed before the immutable-generation protocol carry no
    // generation; append the field only when present so their AAD stays
    // byte-identical and they keep verifying.
    if let Some(generation) = &meta.generation {
        aad.extend_from_slice(b".g");
        push_bytes(&mut aad, generation.as_bytes());
    }
    if let Some(committed_at_ms) = meta.committed_at_ms {
        aad.extend_from_slice(b".m");
        aad.extend_from_slice(&committed_at_ms.to_le_bytes());
    }
    aad
}

fn chunk_aad_version(meta: &Metadata) -> Result<u8> {
    let version = meta.chunk_aad_version.unwrap_or_else(|| {
        if meta.auth_nonce.is_some() && meta.auth_tag.is_some() {
            CHUNK_AAD_BOUND
        } else {
            CHUNK_AAD_LEGACY
        }
    });
    match version {
        CHUNK_AAD_LEGACY | CHUNK_AAD_BOUND => Ok(version),
        _ => Err(Error::Generic {
            store: "EncryptedStore",
            source: format!("unsupported encrypted chunk AAD version {version}").into(),
        }),
    }
}

pub(super) fn chunk_aad_for_meta(
    meta: &Metadata,
    chunk_size: u64,
    chunk_index: u64,
) -> Result<Option<[u8; 52]>> {
    Ok(match chunk_aad_version(meta)? {
        CHUNK_AAD_LEGACY => None,
        _ => Some(chunk_aad(chunk_size, chunk_index)),
    })
}

pub(super) fn chunk_aad(chunk_size: u64, chunk_index: u64) -> [u8; 52] {
    let mut aad = [0u8; 52];
    aad[..36].copy_from_slice(b"anda_object_store.encrypted.chunk.v1");
    aad[36..44].copy_from_slice(&chunk_size.to_le_bytes());
    aad[44..].copy_from_slice(&chunk_index.to_le_bytes());
    aad
}

fn push_bytes(out: &mut Vec<u8>, value: &[u8]) {
    out.extend_from_slice(&(value.len() as u64).to_le_bytes());
    out.extend_from_slice(value);
}

fn push_opt_str(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(value) => {
            out.push(1);
            push_bytes(out, value.as_bytes());
        }
        None => out.push(0),
    }
}

fn push_opt_u64(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        Some(value) => {
            out.push(1);
            out.extend_from_slice(&value.to_le_bytes());
        }
        None => out.push(0),
    }
}

fn push_opt_u8(out: &mut Vec<u8>, value: Option<u8>) {
    match value {
        Some(value) => {
            out.push(1);
            out.push(value);
        }
        None => out.push(0),
    }
}

/// Generates `N` cryptographically-strong random bytes using [`rand::rng`],
/// a user-space CSPRNG (ChaCha) that is periodically reseeded from OS
/// entropy.
fn rand_bytes<const N: usize>() -> [u8; N] {
    let mut rng = rand::rng();
    let mut bytes = [0u8; N];
    rng.fill_bytes(&mut bytes);
    bytes
}

/// Derives a unique 96-bit AES-GCM nonce for chunk `idx` from a per-object
/// `base` nonce.
///
/// The first 4 bytes of `base` are kept as a random salt; the trailing 8
/// bytes are interpreted as a little-endian counter and incremented by `idx`.
/// Because each object has its own random `base`, distinct chunks of distinct
/// objects have probabilistically separated counter ranges. Within one object,
/// distinct indices produce distinct nonces; random cross-object collisions are
/// not impossible and key-use limits must account for all AEAD invocations.
pub(super) fn derive_gcm_nonce(base: &[u8; 12], idx: u64) -> [u8; 12] {
    let mut nonce = *base;
    let mut ctr = [0u8; 8];
    ctr.copy_from_slice(&nonce[4..12]);
    let c = u64::from_le_bytes(ctr).wrapping_add(idx);
    nonce[4..12].copy_from_slice(&c.to_le_bytes());
    nonce
}
