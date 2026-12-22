//! Collection extensions implementation.
use super::*;
use crate::extensions::{Extensible, Extensions, decode, encode};

impl Extensible for CollectionMetadata {
    const PATH: &'static str = Collection::METADATA_PATH;
    // Flush overlays live counters (ids, hit counts, save time) on the
    // snapshot; each CBOR u64 can grow by at most 8 bytes.
    const SLACK: u64 = 64;

    fn extensions_mut(&mut self) -> &mut Extensions {
        &mut self.extensions
    }
}

impl Collection {
    /// Gets the value of a user-defined extension key.
    pub fn get_extension(&self, key: &str) -> Option<FieldValue> {
        self.metadata.read().extensions.get(key).cloned()
    }

    /// Gets the value of a user-defined extension key and deserializes it into the specified type.
    pub fn get_extension_as<T>(&self, key: &str) -> Option<T>
    where
        T: DeserializeOwned,
    {
        self.get_extension(key).and_then(decode)
    }

    /// See [`Extensible::replace_extension`]. Bumps the version so the next
    /// flush persists the change.
    fn replace_extension<F>(&self, key: String, f: F) -> Option<FieldValue>
    where
        F: FnOnce(Option<&FieldValue>) -> Result<Option<FieldValue>, DBError>,
    {
        self.update_metadata(|meta| {
            let (old, changed) = meta.replace_extension(&self.storage, key, |old| {
                self.ensure_mutable()?;
                f(old)
            });
            meta.stats.version += u64::from(changed);
            old
        })
    }

    /// Sets a user-defined extension key-value pair.
    /// The change is persisted on the next `flush()`.
    /// The extensions should not be large, as they are stored in the same object as collection metadata which size is expected to be small (<= 1MB) and loaded frequently.
    /// Values that fail [`FieldValue::validate_complexity`] or would push the
    /// metadata past the storage object budget are dropped with a warning.
    pub fn set_extension(&self, key: String, value: FieldValue) {
        self.replace_extension(key, |_| Ok(Some(value)));
    }

    /// Sets a user-defined extension key-value pair with a serializable value.
    /// Values that fail to serialize are dropped with a warning, matching
    /// [`Collection::set_extension`]'s handling of over-complex values.
    pub fn set_extension_from<T>(&self, key: String, value: T)
    where
        T: Serialize,
    {
        self.replace_extension(key, |_| encode(&value).map(Some));
    }

    /// Updates a user-defined extension using a functional approach.
    ///
    /// This method retrieves the current value for the given key (if any) and computes
    /// a new value using the provided function. If the function returns `None`,
    /// no change is made to the extensions.
    ///
    /// # Arguments
    /// * `key` - The name of the extension key to update.
    /// * `f` - An update function that takes `Option<&FieldValue>` and returns `Option<FieldValue>`.
    ///
    /// # Returns
    /// Returns the previous value `Option<FieldValue>` if a change was made.
    ///
    /// # Notes
    /// The change is persisted to storage on the next `flush()` call.
    /// Values rejected like in [`Collection::set_extension`] are dropped with a warning.
    pub fn set_extension_with<F>(&self, key: String, f: F) -> Option<FieldValue>
    where
        F: FnOnce(Option<&FieldValue>) -> Option<FieldValue>,
    {
        self.replace_extension(key, |old| Ok(f(old)))
    }

    /// Updates a user-defined extension with a serializable value using a functional approach.
    pub fn set_extension_from_with<F, T>(&self, key: String, f: F) -> Option<T>
    where
        F: FnOnce(Option<T>) -> Option<T>,
        T: Serialize + DeserializeOwned,
    {
        self.replace_extension(key, |old| {
            f(old.cloned().and_then(decode))
                .as_ref()
                .map(encode)
                .transpose()
        })
        .and_then(decode)
    }

    /// Sets a user-defined extension key-value pair and immediately persists the change.
    /// The extensions should not be large, as they are stored in the same object as collection metadata which size is expected to be small (<= 1MB) and loaded frequently.
    /// Returns [`DBError::PayloadTooLarge`] without changing anything when
    /// the value would push the metadata past the storage object budget.
    pub fn save_extension(
        &self,
        key: String,
        value: FieldValue,
    ) -> impl Future<Output = Result<(), DBError>> + Send {
        Box::pin(async move {
            let _operation_lease = self.mutation_lease().await?;
            self.guarded("Collection::save_extension", async {
                self.update_metadata(|meta| {
                    meta.insert_extension(&self.storage, key, value)?;
                    meta.stats.version += 1;
                    Ok::<_, DBError>(())
                })?;
                // Persist the metadata object directly (a single small put)
                // instead of running a full flush: extensions live only in the
                // metadata object, and the full flush caused write amplification
                // plus an unpersisted window — a concurrent flusher could claim
                // the version first, making this call take the fast path and
                // return Ok while the winner's snapshot (possibly without this
                // extension) was still in flight or failed. The unclaimed write
                // keeps the "returning Ok means persisted" contract and does not
                // advance `last_saved_version`, so the next full flush still
                // persists the ids bitmap alongside the metadata.
                self.store_metadata_unclaimed().await
            })
            .await
        })
    }

    /// Sets a user-defined extension key-value pair with a serializable value and immediately persists the change.
    pub fn save_extension_from<T>(
        &self,
        key: String,
        value: &T,
    ) -> impl Future<Output = Result<(), DBError>>
    where
        T: Serialize,
    {
        Box::pin(async move { self.save_extension(key, encode(value)?).await })
    }

    /// Removes a user-defined extension key and immediately persists the change.
    /// Returns the previous value if the key existed.
    pub fn remove_extension(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Option<FieldValue>, DBError>> + Send {
        Box::pin(async move {
            let _operation_lease = self.mutation_lease().await?;

            self.guarded("Collection::remove_extension", async {
                let old = self.update_metadata(|meta| {
                    let old = meta.extensions.remove(key);
                    if old.is_some() {
                        meta.stats.version += 1;
                    }
                    old
                });
                if old.is_some() {
                    // See `save_extension` for why this is a direct, unclaimed
                    // metadata write instead of a full flush.
                    self.store_metadata_unclaimed().await?;
                }
                Ok(old)
            })
            .await
        })
    }

    /// Provides access to the entire extensions map for advanced use cases.
    pub fn extensions_with<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&BTreeMap<String, FieldValue>) -> R,
    {
        f(&self.metadata.read().extensions)
    }
}
