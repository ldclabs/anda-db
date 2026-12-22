//! # Anda-DB HNSW Vector Search Library
//!
//! A vector index that scans small collections exactly and searches larger ones
//! through a Hierarchical Navigable Small World (HNSW) graph.
//!
//! - Euclidean, Cosine, Inner Product and Manhattan distances;
//! - vectors stored as bf16 (brain floating point), queries in `f32`;
//! - searches that run next to a writer;
//! - incremental persistence through callbacks, committed by a single write.
//!
//! [`HnswIndex`] is the entry point.

mod config;
mod distance;
mod error;
mod hnsw;

pub use config::*;
pub use distance::*;
pub use error::*;
pub use half;
pub use hnsw::*;
