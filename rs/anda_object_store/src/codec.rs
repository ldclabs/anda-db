//! What differs between the two wrappers: the metadata document and the
//! mapping between logical and stored payload bytes. Everything else, from the
//! commit protocol to the `ObjectStore` surface, is shared.

use crate::limits::MetadataLimits;
use bytes::Bytes;
use object_store::{path::Path, *};
use serde::{Serialize, de::DeserializeOwned};
use std::{ops::Range, sync::Arc};

/// Copy out a small result so it does not pin an entire payload or crypto batch.
pub(crate) fn retain(bytes: &Bytes, range: Range<usize>) -> Bytes {
    if range.len() >= bytes.len().div_ceil(2) {
        bytes.slice(range)
    } else {
        Bytes::copy_from_slice(&bytes[range])
    }
}

/// The metadata document at `meta/<location>`, an object's commit point.
///
/// Each implementor owns its serialized representation, so both wrappers keep
/// their existing (and distinct) compact CBOR formats.
pub trait SidecarMeta: Clone + Serialize + DeserializeOwned + Send + Sync + 'static {
    /// The logical ETag exposed to callers; unique per commit.
    fn e_tag(&self) -> Option<&str>;

    /// Size of the logical object in bytes.
    fn size(&self) -> u64;

    /// The generation this document commits. `None` means the pre-0.10
    /// layout: the payload lives at `data/<location>`.
    fn generation(&self) -> Option<&str>;

    /// Millisecond timestamp captured immediately before publishing this
    /// commit point. Absent on older metadata.
    fn committed_at_ms(&self) -> Option<u64>;

    /// The stored payload bytes of a small object. Such an object has no
    /// payload of its own in the backend.
    fn inline(&self) -> Option<&Bytes>;

    /// Moves the stored bytes to a separate payload when they cannot stay inline.
    fn take_inline(&mut self) -> Option<Bytes>;

    /// Estimated memory held by a cached document.
    fn cache_weight(&self) -> usize;
}

/// Payload transformation and metadata policy of one wrapper.
pub trait Codec: Send + Sync + 'static {
    /// Store name used in error messages (e.g. `"MetaStore"`).
    const NAME: &'static str;

    type Meta: SidecarMeta;

    /// State of one payload while it is being encoded.
    type Encoder: Send + 'static;

    fn limits(&self) -> &MetadataLimits;

    /// When false, listings skip documents that no longer decode (with a
    /// warning); validation failures always propagate.
    fn strict_listing(&self) -> bool {
        false
    }

    /// Rejects a logical object size this store must not hold.
    fn check_size(&self, size: u64) -> Result<()>;

    /// Accepts or rejects a document read from the backend.
    fn validate(&self, location: &Path, meta: &Self::Meta) -> Result<()>;

    fn encoder(&self) -> Self::Encoder;

    /// Encodes a whole payload at once.
    fn encode(
        &self,
        encoder: &mut Self::Encoder,
        payload: PutPayload,
        location: &Path,
    ) -> Result<PutPayload>;

    /// Encodes one caller part of a multipart upload and returns the backend
    /// parts that are complete. `None` ends the payload and flushes the rest.
    fn encode_part(
        &self,
        encoder: &mut Self::Encoder,
        payload: Option<PutPayload>,
        location: &Path,
    ) -> Result<Vec<PutPayload>>;

    /// Builds the unsealed document of a newly encoded payload.
    fn commit(
        &self,
        encoder: Self::Encoder,
        size: u64,
        generation: String,
        inline: Option<Bytes>,
    ) -> Self::Meta;

    /// Builds the unsealed document of a copy whose stored bytes equal those
    /// of `source`.
    fn recommit(&self, source: &Self::Meta, generation: String) -> Result<Self::Meta>;

    /// Stamps the commit time and authenticates the document for `location`.
    fn seal(&self, location: &Path, meta: &mut Self::Meta) -> Result<()>;

    /// Decodes the stored bytes of a small object held in its document.
    fn decode_inline(&self, location: &Path, meta: &Self::Meta, data: &Bytes) -> Result<Bytes>;

    /// Serves `range` of the object from its backend payload. `options`
    /// carries the caller's request without the answered preconditions.
    fn read<T: ObjectStore>(
        &self,
        store: &T,
        payload: &Path,
        location: &Path,
        meta: Arc<Self::Meta>,
        range: Range<u64>,
        options: GetOptions,
    ) -> impl Future<Output = Result<GetResult>> + Send;

    /// Serves several validated ranges from the backend payload.
    fn read_ranges<T: ObjectStore>(
        &self,
        store: &T,
        payload: &Path,
        location: &Path,
        meta: &Self::Meta,
        ranges: &[Range<u64>],
    ) -> impl Future<Output = Result<Vec<Bytes>>> + Send;
}
