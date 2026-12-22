//! [`MetaStore`]: payload bytes are stored as they are.

use crate::{
    codec::{Codec, SidecarMeta},
    generation::{commit_e_tag, unix_ms},
    limits::{
        DEFAULT_CACHE_BYTES, DEFAULT_INLINE_LIMIT, MetadataLimits, limit_error, metadata_cache,
    },
    store::{Store, Uploader},
};
use bytes::Bytes;
use object_store::{path::Path, *};
use serde::{Deserialize, Serialize};
use std::{ops::Range, sync::Arc, time::Duration};

/// `MetaStore` is a wrapper around an `ObjectStore` implementation that adds metadata capabilities.
///
/// It stores metadata for each object in a separate location, which enables conditional updates
/// for storage backends that don't natively support them (like `LocalFileSystem`).
///
/// The metadata includes:
/// - Size of the object
/// - Opaque ETag (derived from the unique generation for each commit)
/// - The payload of a small object, or the generation pointer to the
///   immutable payload object
/// - The logical commit timestamp reported as `last_modified`
///
/// # Example
/// ```rust,no_run
/// use anda_object_store::MetaStoreBuilder;
/// use object_store::local::LocalFileSystem;
///
/// let storage = MetaStoreBuilder::new(
///    LocalFileSystem::new_with_prefix("my_store").unwrap(),
///    10000,
/// )
/// .build();
/// ```
pub type MetaStore<T> = Store<T, Plain>;

/// Multipart upload of a [`MetaStore`].
pub type MetaStoreUploader<T> = Uploader<T, Plain>;

/// Builder for creating a `MetaStore` instance.
///
/// This builder configures:
/// - The underlying storage implementation
/// - Metadata cache settings
pub struct MetaStoreBuilder<T: ObjectStore> {
    /// The underlying storage implementation
    store: T,
    /// Maximum number of metadata entries to cache
    meta_cache_capacity: u64,
    meta_cache_ttl: Duration,
    meta_cache_bytes: u64,
    limits: MetadataLimits,
    inline_limit: u64,
}

impl<T: ObjectStore> MetaStoreBuilder<T> {
    /// Creates a new `MetaStoreBuilder` with the specified underlying store and cache capacity.
    ///
    /// # Parameters
    /// - `store`: The underlying storage implementation
    /// - `meta_cache_capacity`: Maximum number of metadata entries to cache
    ///
    /// # Returns
    /// A new `MetaStoreBuilder` instance
    pub fn new(store: T, meta_cache_capacity: u64) -> Self {
        MetaStoreBuilder {
            store,
            meta_cache_capacity,
            meta_cache_ttl: Duration::from_secs(3600),
            meta_cache_bytes: DEFAULT_CACHE_BYTES,
            limits: MetadataLimits::default(),
            inline_limit: DEFAULT_INLINE_LIMIT,
        }
    }

    /// Sets the time-to-live (TTL) for the metadata cache.
    pub fn with_meta_cache_ttl(mut self, ttl: Duration) -> Self {
        self.meta_cache_ttl = ttl;
        self
    }

    /// Sets the estimated key/value byte budget while retaining the entry limit.
    /// The payloads of small objects count towards it.
    pub fn with_meta_cache_bytes(mut self, bytes: u64) -> Self {
        self.meta_cache_bytes = bytes;
        self
    }

    /// Configures bounds for metadata decoding and logical object sizes.
    pub fn with_metadata_limits(mut self, limits: MetadataLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Objects up to this size are written into their metadata document
    /// instead of a payload object of their own (default 16 KiB). `0` gives
    /// every object its own payload. Reads accept both at any setting.
    pub fn with_inline_limit(mut self, bytes: u64) -> Self {
        self.inline_limit = bytes;
        self
    }

    /// Builds a `MetaStore` from this builder.
    ///
    /// # Returns
    /// A new `MetaStore` instance
    pub fn build(self) -> MetaStore<T> {
        let cache = metadata_cache(
            self.meta_cache_capacity,
            self.meta_cache_bytes,
            self.meta_cache_ttl,
            None,
        );
        let codec = Plain {
            limits: self.limits,
        };
        Store::new(self.store, cache, codec, self.inline_limit)
    }
}

/// Metadata structure for objects stored in `MetaStore`.
///
/// Serialized as compact CBOR (single-letter field names) and stored at
/// `meta/<location>`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Metadata {
    /// Size of the (logical) object in bytes.
    #[serde(rename = "s")]
    pub(crate) size: u64,

    /// Opaque logical ETag, derived from the generation for new writes and
    /// encoded with padded URL-safe Base64. Existing older tokens are kept as
    /// opaque strings. Used by all logical precondition checks.
    #[serde(rename = "e")]
    pub(crate) e_tag: Option<String>,

    /// Legacy field of the pre-0.10 mutable dual-object layout (the inner
    /// backend's ETag). Retained so old documents decode; never written.
    #[serde(rename = "o", default, skip_serializing_if = "Option::is_none")]
    original_tag: Option<String>,

    /// Legacy field of the pre-0.10 mutable dual-object layout (the inner
    /// backend's version). Retained so old documents decode; never written.
    #[serde(rename = "v", default, skip_serializing_if = "Option::is_none")]
    original_version: Option<String>,

    /// Identity of the commit and, without `inline`, the pointer to the
    /// payload (see [`crate::generation`]). `None` means the legacy layout
    /// (`data/<location>`). Never exposed as a caller-visible version.
    #[serde(rename = "g", default, skip_serializing_if = "Option::is_none")]
    pub(crate) generation: Option<String>,

    /// Logical commit timestamp in milliseconds since the Unix epoch. It is
    /// captured after the payload is complete and immediately before the
    /// metadata is published.
    #[serde(rename = "m", default, skip_serializing_if = "Option::is_none")]
    committed_at_ms: Option<u64>,

    /// Payload of a small object.
    #[serde(rename = "p", default, skip_serializing_if = "Option::is_none")]
    inline: Option<Bytes>,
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
            + self.inline.as_ref().map_or(0, Bytes::len)
            + [
                &self.e_tag,
                &self.original_tag,
                &self.original_version,
                &self.generation,
            ]
            .iter()
            .map(|v| v.as_ref().map_or(0, String::capacity))
            .sum::<usize>()
    }
}

/// Stores payloads unchanged.
pub struct Plain {
    limits: MetadataLimits,
}

impl Codec for Plain {
    const NAME: &'static str = "MetaStore";
    type Meta = Metadata;
    type Encoder = ();

    fn limits(&self) -> &MetadataLimits {
        &self.limits
    }

    fn check_size(&self, size: u64) -> Result<()> {
        self.limits.check_size(size, Self::NAME)
    }

    fn validate(&self, _location: &Path, _meta: &Metadata) -> Result<()> {
        Ok(())
    }

    fn encoder(&self) {}

    fn encode(&self, _: &mut (), payload: PutPayload, _location: &Path) -> Result<PutPayload> {
        Ok(payload)
    }

    fn encode_part(
        &self,
        _: &mut (),
        payload: Option<PutPayload>,
        _location: &Path,
    ) -> Result<Vec<PutPayload>> {
        Ok(payload.into_iter().collect())
    }

    fn commit(&self, _: (), size: u64, generation: String, inline: Option<Bytes>) -> Metadata {
        Metadata {
            size,
            e_tag: Some(commit_e_tag(&generation)),
            original_tag: None,
            original_version: None,
            generation: Some(generation),
            committed_at_ms: None,
            inline,
        }
    }

    fn recommit(&self, source: &Metadata, generation: String) -> Result<Metadata> {
        Ok(self.commit((), source.size, generation, source.inline.clone()))
    }

    fn seal(&self, _location: &Path, meta: &mut Metadata) -> Result<()> {
        meta.committed_at_ms = Some(unix_ms());
        Ok(())
    }

    fn decode_inline(&self, _location: &Path, _meta: &Metadata, data: &Bytes) -> Result<Bytes> {
        Ok(data.clone())
    }

    async fn read<T: ObjectStore>(
        &self,
        store: &T,
        payload: &Path,
        _location: &Path,
        meta: Arc<Metadata>,
        _range: Range<u64>,
        options: GetOptions,
    ) -> Result<GetResult> {
        let res = store.get_opts(payload, options).await?;
        // A generation is immutable, so another size means a damaged payload,
        // for example after a power failure without fsync. The pre-0.10 layout
        // overwrote payloads in place and can legitimately disagree.
        if meta.generation.is_some() && res.meta.size != meta.size {
            return Err(damaged_payload());
        }
        Ok(res)
    }

    async fn read_ranges<T: ObjectStore>(
        &self,
        store: &T,
        payload: &Path,
        _location: &Path,
        _meta: &Metadata,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>> {
        let data = store.get_ranges(payload, ranges).await?;
        // Every range lies within the committed size.
        if data
            .iter()
            .zip(ranges)
            .any(|(data, range)| data.len() as u64 != range.end - range.start)
        {
            return Err(damaged_payload());
        }
        Ok(data)
    }
}

fn damaged_payload() -> Error {
    limit_error(Plain::NAME, "payload size does not match its metadata")
}
