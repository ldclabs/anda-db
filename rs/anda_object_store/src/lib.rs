//! # anda_object_store
//!
//! `anda_object_store` extends the [`object_store`] crate with two composable
//! wrappers that are used as the storage substrate for AndaDB and the AI memory
//! brain:
//!
//! - [`MetaStore`] provides sidecar metadata and per-commit logical ETags.
//! - [`EncryptedStore`] adds chunked AES-256-GCM encryption and authenticated
//!   metadata with seekable range access.
//!
//! ## Logical ETag
//!
//! ETags are opaque commit identities derived from fresh generation IDs, not
//! content fingerprints. Identical payloads in successive commits get distinct
//! tokens, closing ABA lost updates without hashing the full payload. Older
//! payload-derived ETags remain readable and comparable as opaque strings.
//!
//! ## Immutable-generation write protocol
//!
//! Both wrappers use the same two kinds of backend objects:
//!
//! - `meta/<location>` — a small metadata document, the **only commit
//!   point**. It holds the payload itself for an object of at most 16 KiB
//!   ([`MetaStoreBuilder::with_inline_limit`]), so that a put is a single
//!   backend put. Otherwise it carries a pointer (the *generation*) to the
//!   payload.
//! - `gen/<location>.<id>` — the immutable payload of a larger object. Every
//!   put writes a fresh one and then commits by atomically switching the
//!   metadata pointer with a single backend put.
//!
//! ## Crash semantics
//!
//! A small object is replaced by one atomic put. For any other:
//!
//! - A crash **before** the pointer switch leaves the previous version fully
//!   intact and readable; the new generation is unreferenced garbage.
//! - A crash **after** the pointer switch means the put took effect; the
//!   replaced generation is garbage.
//! - Torn reads ("old metadata + new payload") are impossible by
//!   construction: readers resolve the pointer and then read an immutable
//!   object.
//!
//! Garbage is deleted best-effort right after each successful pointer switch
//! and otherwise reclaimed by an explicit [`Store::collect_garbage`], which
//! never deletes a payload that a commit point references. It may run beside
//! the readers and writers of the same instance, for example in the
//! background after opening a store.
//!
//! Once a metadata mutation has reached the backend its outcome is unknown on
//! failure: an error evicts that key from the shared cache, and a
//! cancellation synchronously invalidates the whole cache. Local durability
//! still depends on the backend and its fsync configuration.
//!
//! ## Backward compatibility
//!
//! Deployments written by anda_object_store < 0.10 store payloads directly at
//! `data/<location>` ("legacy layout"); their metadata carries no generation
//! pointer. Such objects stay fully readable, and the first overwrite
//! migrates them to the generation layout (the old `data/` object is deleted
//! after the pointer switch). So do objects written before 0.15, whose payload
//! is `gen/<location>/<id>`. The format only rolls forward: data written by
//! this version cannot be read by versions before 0.15.
//!
//! ## Single-writer contract
//!
//! Concurrent mutations of the **same key** must be coordinated by the
//! caller (AndaDB deploys one writer per store). Clones share the
//! per-key metadata critical section and cache; separately built instances
//! do not. Commits and deletes resolve the current document from that cache
//! when it holds the key, which is the committed truth only while this
//! instance is the sole writer. A second `PutMode::Create` writer is rejected
//! by the backend's conditional write of the commit point, but
//! `Overwrite`/`Update` writers and the garbage collector are only safe under
//! the single-writer assumption.
//!
//! See `docs/anda_object_store.md` in the repository for the full design
//! document.

mod codec;
/// Transparent AES-256-GCM encryption-at-rest layer for any
/// [`ObjectStore`](object_store::ObjectStore).
pub mod encryption;
/// Fault-injection wrapper for crash-consistency and chaos testing.
pub mod fault;
mod generation;
mod limits;
mod plain;
mod sidecar;
mod store;
mod upload;

pub use encryption::{EncryptedStore, EncryptedStoreBuilder, EncryptedStoreUploader};
pub use fault::{
    FaultEvent, FaultGate, FaultHandle, FaultKind, FaultOp, FaultOutcome, FaultRule, FaultStore,
};
pub use limits::{GarbageCollectionOptions, MetadataLimits};
pub use plain::{MetaStore, MetaStoreBuilder, MetaStoreUploader};
pub use store::{Store, Uploader};

/// SHA3-256 of `data`. Builds the fixtures of pre-0.10 layouts, whose ETag was
/// the bare hash of the payload.
#[cfg(test)]
fn sha3_256(data: &[u8]) -> [u8; 32] {
    use sha3::Digest;
    sha3::Sha3_256::digest(data).into()
}

#[cfg(test)]
mod tests;
