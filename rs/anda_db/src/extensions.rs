//! User-defined extension values, stored inside the metadata object of a
//! database or collection. Both owners share the admission rules here.
use serde::{Serialize, de::DeserializeOwned};
use std::collections::BTreeMap;

use crate::{error::DBError, schema::FieldValue, storage::Storage};

pub(crate) type Extensions = BTreeMap<String, FieldValue>;

/// A metadata object that carries extensions.
pub(crate) trait Extensible: Serialize {
    /// Path of the metadata object.
    const PATH: &'static str;
    /// Bytes the stored object may exceed the in-memory one by.
    const SLACK: u64;

    fn extensions_mut(&mut self) -> &mut Extensions;

    /// Inserts an extension only if the metadata still fits the budget it is
    /// written under. An oversized value left in memory would make every
    /// later metadata write fail.
    fn insert_extension(
        &mut self,
        storage: &Storage,
        key: String,
        value: FieldValue,
    ) -> Result<Option<FieldValue>, DBError> {
        value.validate_complexity()?;
        let limit = storage.max_small_object_size();
        let old = self.extensions_mut().insert(key.clone(), value);
        let size = cbor2::serialized_size(&*self).map_err(|source| DBError::Serialization {
            name: Self::PATH.to_string(),
            source: source.into(),
        })?;
        if size.saturating_add(Self::SLACK) > limit as u64 {
            match old {
                Some(old) => self.extensions_mut().insert(key, old),
                None => self.extensions_mut().remove(&key),
            };
            return Err(DBError::PayloadTooLarge {
                path: storage.full_path(Self::PATH).to_string(),
                size: usize::try_from(size).unwrap_or(usize::MAX),
                limit,
            });
        }
        Ok(old)
    }

    /// Replaces the extension `key` by what `f` makes of its current value,
    /// unless that is `None`. Returns the previous value and whether anything
    /// changed. A rejected value is dropped with a warning: the callers have
    /// no way to report it.
    fn replace_extension<F>(
        &mut self,
        storage: &Storage,
        key: String,
        f: F,
    ) -> (Option<FieldValue>, bool)
    where
        F: FnOnce(Option<&FieldValue>) -> Result<Option<FieldValue>, DBError>,
    {
        let replaced = match f(self.extensions_mut().get(&key)) {
            Ok(None) => return (None, false),
            Ok(Some(value)) => self.insert_extension(storage, key.clone(), value),
            Err(err) => Err(err),
        };
        match replaced {
            Ok(old) => (old, true),
            Err(err) => {
                log::warn!(
                    action = "set_extension",
                    path = storage.full_path(Self::PATH).as_ref(),
                    key;
                    "Dropping extension value: {err:?}",
                );
                (None, false)
            }
        }
    }
}

pub(crate) fn encode<T: Serialize>(value: &T) -> Result<FieldValue, DBError> {
    Ok(FieldValue::serialized(value, None)?)
}

pub(crate) fn decode<T: DeserializeOwned>(value: FieldValue) -> Option<T> {
    value.deserialized().ok()
}
