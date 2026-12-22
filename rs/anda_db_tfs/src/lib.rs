//! # Anda-DB BM25 Full-Text Search Library
//!
//! `anda_db_tfs` is a thread-safe, embeddable full-text search engine based on
//! the [Okapi BM25](https://en.wikipedia.org/wiki/Okapi_BM25) ranking algorithm.
//! It is the text-indexing component of AndaDB and is specifically designed to
//! back the long-term textual memory of AI agents.
//!
//! ## Features
//!
//! - **BM25 ranking** with configurable `k1` and `b` parameters.
//! - **Tokenization** for text with spaces between words
//!   ([`default_tokenizer`]) and for Chinese, Japanese and Korean (the
//!   `jieba` feature), or any other `tantivy-tokenizer-api` [`Tokenizer`].
//! - **Boolean query language** with `AND`, `OR`, `NOT`, and parentheses,
//!   exposed through [`BM25Index::try_search_advanced`].
//! - **Concurrent use** from any number of threads.
//! - **Incremental persistence**: documents are partitioned into *buckets* of
//!   bounded size, and [`BM25Index::flush_with`] writes only the buckets whose
//!   documents changed.
//!
//! ## Quick start
//!
//! ```no_run
//! use anda_db_tfs::{BM25Index, default_tokenizer};
//!
//! let index = BM25Index::new("notes".to_string(), default_tokenizer(), None);
//! index.insert(1, "The quick brown fox jumps over the lazy dog", 0).unwrap();
//! index.insert(2, "A fast brown fox runs past the lazy dog", 0).unwrap();
//!
//! let hits = index.search("fox", 10, None);
//! for (doc_id, score) in hits {
//!     println!("doc {doc_id}: {score}");
//! }
//! ```
//!
//! See the [README](https://github.com/ldclabs/anda-db/tree/main/rs/anda_db_tfs)
//! and `docs/anda_db_tfs.md` for a full technical overview.

mod bm25;
mod error;
mod query;
mod tokenizer;

pub use bm25::*;
pub use error::*;
pub use query::*;
pub use tokenizer::*;
