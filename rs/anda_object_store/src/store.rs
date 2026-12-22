//! The [`ObjectStore`] surface both wrappers share.

use crate::{
    codec::{Codec, SidecarMeta, retain},
    generation::new_generation,
    limits::{GarbageCollectionOptions, limit_error},
    sidecar::{
        PublicationBaseline, SidecarStore, backend_object_meta, committed_object_meta, empty_body,
    },
    upload::{Lifecycle, Phase, abort_upload},
};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use moka::future::Cache;
use object_store::{path::Path, *};
use std::{ops::Range, sync::Arc};

/// Shared implementation of [`MetaStore`](crate::MetaStore) and
/// [`EncryptedStore`](crate::EncryptedStore), which differ only in how they
/// encode payloads and metadata. Clones share one cache and one set of per-key
/// commit locks.
pub struct Store<T: ObjectStore, C: Codec> {
    pub(crate) inner: Arc<SidecarStore<T, C>>,
}

impl<T: ObjectStore, C: Codec> Clone for Store<T, C> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T: ObjectStore, C: Codec> std::fmt::Display for Store<T, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}({:?})", C::NAME, self.inner.store)
    }
}

impl<T: ObjectStore, C: Codec> std::fmt::Debug for Store<T, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}({:?})", C::NAME, self.inner.store)
    }
}

impl<T: ObjectStore, C: Codec> Store<T, C> {
    pub(crate) fn new(
        store: T,
        cache: Cache<Path, Arc<C::Meta>>,
        codec: C,
        inline_limit: u64,
    ) -> Self {
        Self {
            inner: Arc::new(SidecarStore::new(store, cache, codec, inline_limit)),
        }
    }

    /// Deletes payload objects that no commit references, which an
    /// interrupted write or a failed cleanup can leave behind.
    ///
    /// Every payload is checked against its key's freshly read metadata, so
    /// the cost grows with the number of payload objects; small objects have
    /// none. Readers and writers of this instance and its clones may run
    /// concurrently, so a service can collect in the background after opening
    /// its store. No other process may write the store, in line with the
    /// single-writer contract.
    ///
    /// Returns the number of payload objects deleted.
    pub fn collect_garbage(&self) -> impl Future<Output = Result<usize>> + Send {
        self.collect_garbage_with_options(GarbageCollectionOptions::default())
    }

    /// Like [`Store::collect_garbage`], for one logical namespace or with
    /// another I/O concurrency.
    pub fn collect_garbage_with_options(
        &self,
        options: GarbageCollectionOptions,
    ) -> impl Future<Output = Result<usize>> + Send {
        Box::pin(self.inner.collect_garbage(options))
    }

    /// Serves one `get_opts` attempt against a resolved commit point.
    async fn read_object(
        &self,
        location: &Path,
        meta: Arc<C::Meta>,
        reply: Extensions,
        mut options: GetOptions,
    ) -> Result<GetResult> {
        let core = &self.inner;
        let object = committed_object_meta(location, &*meta);
        check_get_preconditions(location, &mut options, meta.e_tag(), object.as_ref())?;
        if options.head {
            // A logical object exists iff its commit point does, which is also
            // what listings report. Only the date of a pre-0.10 object has to
            // come from its payload.
            if let Some(object) = object {
                return Ok(GetResult {
                    payload: empty_body(),
                    range: 0..0,
                    meta: object,
                    attributes: Attributes::default(),
                    extensions: Extensions::default(),
                });
            }
            options.range = None;
            let payload = core.payload_path(location, meta.generation());
            let res = core.store.get_opts(&payload, options).await?;
            return Ok(GetResult {
                payload: empty_body(),
                range: 0..0,
                meta: backend_object_meta(location, &*meta, &res.meta),
                ..res
            });
        }

        let range = match &options.range {
            Some(range) => range.as_range(meta.size()).map_err(|err| Error::Generic {
                store: C::NAME,
                source: err.into(),
            })?,
            None => 0..meta.size(),
        };
        if let Some(data) = meta.inline() {
            let object = object
                .ok_or_else(|| limit_error(C::NAME, "invalid commit timestamp in metadata"))?;
            let data = core.codec.decode_inline(location, &meta, data)?;
            let data = retain(&data, range.start as usize..range.end as usize);
            return Ok(GetResult {
                payload: GetResultPayload::Stream(
                    futures::stream::once(async move { Ok(data) }).boxed(),
                ),
                range,
                meta: object,
                attributes: Attributes::default(),
                extensions: reply,
            });
        }

        let payload = core.payload_path(location, meta.generation());
        let mut res = core
            .codec
            .read(
                &core.store,
                &payload,
                location,
                meta.clone(),
                range,
                options,
            )
            .await?;
        res.meta = object.unwrap_or_else(|| backend_object_meta(location, &*meta, &res.meta));
        Ok(res)
    }
}

#[async_trait]
impl<T: ObjectStore, C: Codec> ObjectStore for Store<T, C> {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let core = &self.inner;
        let codec = &core.codec;
        let size = payload.content_length() as u64;
        codec.check_size(size)?;
        let create = matches!(opts.mode, PutMode::Create);
        let extensions = opts.extensions.clone();
        // Shields the new payload from garbage collection until its commit.
        let mut _in_flight = None;
        let in_flight_out = &mut _in_flight;
        let result = core
            .update_meta_with(location, create, extensions, async |current| {
                if let PutMode::Update(version) = &opts.mode {
                    let current = current.ok_or_else(|| Error::Precondition {
                        path: location.to_string(),
                        source: "metadata not found".into(),
                    })?;
                    check_update_version(location, current.e_tag(), version)?;
                }
                let mut encoder = codec.encoder();
                let data = codec.encode(&mut encoder, payload, location)?;
                let generation = new_generation(location);
                let inline = if core.inlines(size, &opts) {
                    // An own copy: the cache must not pin a larger buffer the
                    // caller's payload may be a slice of.
                    Some(Bytes::copy_from_slice(&Bytes::from(data)))
                } else {
                    *in_flight_out = Some(
                        core.put_new_generation(location, &generation, data, opts)
                            .await?,
                    );
                    None
                };
                let mut meta = codec.commit(encoder, size, generation, inline);
                codec.seal(location, &mut meta)?;
                Ok(meta)
            })
            .await?;
        Ok(result.into_put_result())
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let core = &self.inner;
        let extensions = opts.extensions.clone();
        let (generation, in_flight) = core.allocate_generation(location);
        let inner = core
            .store
            .put_multipart_opts(&core.generation_path(location, &generation), opts)
            .await?;
        Ok(Box::new(Uploader {
            size: 0,
            location: location.clone(),
            generation,
            lifecycle: Lifecycle::new(in_flight, C::NAME),
            encoder: core.codec.encoder(),
            prepared: None,
            publication_baseline: None,
            extensions,
            store: core.clone(),
            inner,
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let extensions = options.extensions.clone();
        self.inner
            .with_payload(location, extensions, |meta, reply| {
                self.read_object(location, meta, reply, options.clone())
            })
            .await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        let core = &self.inner;
        core.with_payload(location, Extensions::default(), |meta, _| async move {
            validate_ranges(C::NAME, ranges, meta.size())?;
            if let Some(data) = meta.inline() {
                let data = core.codec.decode_inline(location, &meta, data)?;
                return Ok(ranges
                    .iter()
                    .map(|range| retain(&data, range.start as usize..range.end as usize))
                    .collect());
            }
            let payload = core.payload_path(location, meta.generation());
            core.codec
                .read_ranges(&core.store, &payload, location, &meta, ranges)
                .await
        })
        .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.clone().delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.clone().list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.clone().list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    /// Copies the stored bytes verbatim into a fresh generation of the target
    /// and commits a new document around them, with an ETag of its own.
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let CopyOptions { mode, extensions } = options;
        let create = matches!(mode, CopyMode::Create);
        let core = &self.inner;
        // `_in_flight` shields the copied generation until the commit below.
        let (source, generation, _in_flight) = core
            .copy_payload(from, to, create, extensions.clone())
            .await?;
        let mut meta = core.codec.recommit(&source, generation)?;
        core.update_meta_with(to, create, extensions, async |_| {
            core.codec.seal(to, &mut meta)?;
            Ok(meta)
        })
        .await?;
        Ok(())
    }

    /// A copy followed by a logical delete of `from`.
    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        let RenameOptions {
            target_mode,
            extensions,
        } = options;
        let create = matches!(target_mode, RenameTargetMode::Create);
        if from == to {
            // Copy and delete would destroy the object.
            self.inner.get_meta(from, extensions).await?;
            if create {
                return Err(Error::AlreadyExists {
                    path: from.to_string(),
                    source: "rename target already exists".into(),
                });
            }
            return Ok(());
        }

        let mode = if create {
            CopyMode::Create
        } else {
            CopyMode::Overwrite
        };
        let copy = CopyOptions {
            mode,
            extensions: extensions.clone(),
        };
        self.copy_opts(from, to, copy).await?;
        match self.inner.delete_object(from, extensions).await {
            Ok(()) | Err(Error::NotFound { .. }) => Ok(()),
            Err(err) => Err(err),
        }
    }
}

/// Multipart upload with explicit failure and publication states.
///
/// The payload always gets an object of its own. Failed or cancelled parts
/// require a new upload. A metadata-only failure after payload completion can
/// be retried without completing the backend twice.
///
/// An [`EncryptedStore`](crate::EncryptedStore) upload encrypts while
/// streaming, and all but the last backend part have the configured part size,
/// regardless of the caller's part boundaries.
pub struct Uploader<T: ObjectStore, C: Codec> {
    size: u64,
    location: Path,
    generation: String,
    lifecycle: Lifecycle,
    encoder: C::Encoder,
    prepared: Option<C::Meta>,
    publication_baseline: PublicationBaseline,
    extensions: Extensions,
    store: Arc<SidecarStore<T, C>>,
    inner: Box<dyn MultipartUpload>,
}

impl<T: ObjectStore, C: Codec> std::fmt::Debug for Uploader<T, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}Uploader({})", C::NAME, self.location)
    }
}

impl<T: ObjectStore, C: Codec> Uploader<T, C> {
    /// Accounts for one caller part and encodes it into backend parts.
    fn accept(&mut self, payload: PutPayload) -> Result<Vec<PutPayload>> {
        let codec = &self.store.codec;
        let size = self
            .size
            .checked_add(payload.content_length() as u64)
            .ok_or_else(|| limit_error(C::NAME, "object size overflow"))?;
        codec.check_size(size)?;
        self.size = size;
        codec.encode_part(&mut self.encoder, Some(payload), &self.location)
    }
}

#[async_trait]
impl<T: ObjectStore, C: Codec> MultipartUpload for Uploader<T, C> {
    fn put_part(&mut self, payload: PutPayload) -> UploadPart {
        if let Err(err) = self.lifecycle.receiving() {
            return Box::pin(async { Err(err) });
        }
        let parts = match self.accept(payload) {
            Ok(parts) => parts,
            Err(err) => {
                self.lifecycle.fail();
                return Box::pin(async { Err(err) });
            }
        };
        // Reserve the backend part numbers in invocation order.
        let uploads: Vec<_> = parts
            .into_iter()
            .map(|part| self.inner.put_part(part))
            .collect();
        self.lifecycle.track(async move {
            futures::stream::iter(uploads)
                .buffer_unordered(8)
                .try_collect::<()>()
                .await
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        if let Some(result) = &self.lifecycle.result {
            return Ok(result.clone());
        }
        let codec = &self.store.codec;
        if self.lifecycle.phase == Phase::Receiving {
            // Finalizing's drop guard poisons the upload on error or cancellation.
            // Split field borrows so no mutation can escape that guard.
            let attempt = self.lifecycle.finalizing()?;
            for part in codec.encode_part(&mut self.encoder, None, &self.location)? {
                self.inner.put_part(part).await?;
            }
            self.inner.complete().await?;
            let encoder = std::mem::replace(&mut self.encoder, codec.encoder());
            self.prepared = Some(codec.commit(encoder, self.size, self.generation.clone(), None));
            attempt.materialized();
        }
        self.lifecycle.ready()?;
        let meta = self
            .prepared
            .clone()
            .expect("materialized upload has metadata");
        let result = self
            .store
            .publish_upload(
                &self.location,
                meta,
                &mut self.publication_baseline,
                self.extensions.clone(),
            )
            .await?;
        self.prepared = None;
        Ok(self.lifecycle.committed(result.into_put_result()))
    }

    async fn abort(&mut self) -> Result<()> {
        abort_upload(
            &mut self.lifecycle,
            self.store.as_ref(),
            self.inner.as_mut(),
            &self.location,
            &self.generation,
            self.extensions.clone(),
        )
        .await?;
        self.encoder = self.store.codec.encoder();
        self.prepared = None;
        Ok(())
    }
}

/// Evaluates a `PutMode::Update` precondition against the committed metadata.
///
/// The logical ETag is the compare-and-swap token: it is minted fresh for
/// every commit (see the crate documentation), so comparing it answers "is
/// this still the version I read?" rather than "does it still hold the bytes
/// I read?".
fn check_update_version(
    location: &Path,
    current_e_tag: Option<&str>,
    update: &UpdateVersion,
) -> Result<()> {
    // Mirror `object_store`'s in-memory reference behavior: an e_tag is
    // required for conditional updates.
    let Some(expected) = &update.e_tag else {
        return Err(Error::Precondition {
            path: location.to_string(),
            source: "missing e_tag for conditional update".into(),
        });
    };

    if current_e_tag != Some(expected.as_str()) {
        return Err(Error::Precondition {
            path: location.to_string(),
            source: format!("{:?} does not match {:?}", current_e_tag, update.e_tag).into(),
        });
    }

    if update.version.is_some() {
        return Err(Error::Precondition {
            path: location.to_string(),
            source: "version-addressed updates are not supported; use e_tag".into(),
        });
    }

    Ok(())
}

/// Evaluates the read preconditions against the logical object described by
/// the metadata commit point and strips what it answered from the request.
///
/// The ETag conditions are always answered here: the payload object is
/// immutable and carries the backend's own ETag, which is not the logical
/// one. The date conditions are answered here whenever the logical
/// `last_modified` is known (`Some`, the regular generation layout), so the
/// answer is consistent with the timestamp the same call reports; for
/// pre-0.10 documents (`None`) they are left to the backend, which evaluates
/// them against the legacy payload object — the very timestamp such a read
/// reports.
///
/// The evaluation mirrors [`GetOptions::check_preconditions`], including RFC
/// 9110 §13.2.2 precedence: when an ETag condition is present the
/// corresponding date condition is ignored, so it must not reach the backend
/// either.
fn check_get_preconditions(
    location: &Path,
    options: &mut GetOptions,
    logical_e_tag: Option<&str>,
    object: Option<&ObjectMeta>,
) -> Result<()> {
    if options.version.is_some() {
        return Err(Error::NotSupported {
            source: "version-addressed reads are not supported; use logical e_tag conditions"
                .into(),
        });
    }
    if let Some(object) = object {
        options.check_preconditions(object)?;
        options.if_match = None;
        options.if_unmodified_since = None;
        options.if_none_match = None;
        options.if_modified_since = None;
        return Ok(());
    }

    // Legacy payloads supply the dates; resolve only ETags locally.
    let if_match = options.if_match.take();
    let if_none_match = options.if_none_match.take();

    if let Some(if_match) = if_match {
        options.if_unmodified_since = None;
        let matched = if_match == "*"
            || logical_e_tag
                .is_some_and(|e_tag| if_match.split(',').map(str::trim).any(|tag| tag == e_tag));
        if !matched {
            return Err(Error::Precondition {
                path: location.to_string(),
                source: format!(
                    "{} does not match {if_match}",
                    logical_e_tag.unwrap_or("<none>")
                )
                .into(),
            });
        }
    }

    if let Some(if_none_match) = if_none_match {
        options.if_modified_since = None;
        let matched = if_none_match == "*"
            || logical_e_tag.is_some_and(|e_tag| {
                if_none_match
                    .split(',')
                    .map(str::trim)
                    .any(|tag| tag == e_tag)
            });
        if matched {
            return Err(Error::NotModified {
                path: location.to_string(),
                source: format!(
                    "{} matches {if_none_match}",
                    logical_e_tag.unwrap_or("<none>")
                )
                .into(),
            });
        }
    }

    Ok(())
}

pub(crate) fn validate_ranges(store: &'static str, ranges: &[Range<u64>], len: u64) -> Result<()> {
    for range in ranges {
        if range.start >= len {
            return Err(Error::Generic {
                store,
                source: format!("start {} is larger than length {}", range.start, len).into(),
            });
        }
        if range.end <= range.start {
            return Err(Error::Generic {
                store,
                source: format!("end {} is less than start {}", range.end, range.start).into(),
            });
        }
        if range.end > len {
            return Err(Error::Generic {
                store,
                source: format!("end {} is larger than length {}", range.end, len).into(),
            });
        }
    }
    Ok(())
}
