//! Converts buckets written before 0.15.
//!
//! Those buckets were split by token: each held the complete postings of some
//! tokens, plus the token count of every document they mention. Adding one
//! document therefore rewrote nearly all of them.

use super::bucket::{Bucket, DOCUMENT_SIZE, POSTING_SIZE, TOKEN_SIZE};
use rustc_hash::FxHashMap;
use serde::Deserialize;

/// Largest `max_bucket_id` accepted from metadata without a manifest.
///
/// Loading then probes every bucket id in `0..=max_bucket_id`, and that
/// watermark comes from untrusted storage.
pub(super) const MAX_BUCKET_ID: u32 = 1 << 20;

#[derive(Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
pub(super) struct LegacyBucket {
    #[serde(rename = "p")]
    pub postings: FxHashMap<String, (u32, Vec<(u64, usize)>)>,
    #[serde(rename = "d")]
    pub doc_tokens: FxHashMap<u64, usize>,
}

#[derive(Default)]
pub(super) struct Legacy {
    postings: FxHashMap<String, Vec<(u64, usize)>>,
    doc_tokens: FxHashMap<u64, usize>,
}

impl Legacy {
    /// Buckets must be added in ascending id order: an interrupted flush of
    /// the oldest releases could leave a token in two buckets, and the copy in
    /// the highest one is current.
    pub fn add(&mut self, bucket: LegacyBucket) {
        self.doc_tokens.extend(bucket.doc_tokens);
        self.postings.extend(
            bucket
                .postings
                .into_iter()
                .map(|(token, (_, postings))| (token, postings)),
        );
    }

    /// Splits the documents by id into buckets of about `limit` bytes.
    /// Postings without a token count, and token counts without a posting, are
    /// remains of removed documents and are dropped.
    pub fn into_buckets(self, limit: usize) -> Vec<Bucket> {
        let mut sizes: FxHashMap<u64, usize> = FxHashMap::default();
        for (token, postings) in &self.postings {
            let share = (TOKEN_SIZE + token.len()).div_ceil(postings.len().max(1));
            for (id, _) in postings {
                if self.doc_tokens.contains_key(id) {
                    *sizes.entry(*id).or_insert(DOCUMENT_SIZE) += POSTING_SIZE + share;
                }
            }
        }
        let mut sizes: Vec<(u64, usize)> = sizes.into_iter().collect();
        sizes.sort_unstable();

        let mut buckets: Vec<Bucket> = Vec::new();
        let mut places: FxHashMap<u64, (usize, u32)> = FxHashMap::default();
        for (id, size) in sizes {
            if buckets.last().is_none_or(|bucket| bucket.size >= limit) {
                buckets.push(Bucket {
                    version: 1,
                    ..Default::default()
                });
            }
            let index = buckets.len() - 1;
            let bucket = &mut buckets[index];
            places.insert(id, (index, bucket.ids.len() as u32));
            bucket.ids.push(id);
            // Rebuild lengths from the surviving postings below. Older
            // buckets can disagree after a partially completed flush.
            bucket.lengths.push(0);
            bucket.live += 1;
            bucket.size += size;
        }

        for (token, postings) in self.postings {
            let mut placed: Vec<((usize, u32), usize)> = postings
                .into_iter()
                .filter_map(|(id, freq)| Some((*places.get(&id)?, freq)))
                .collect();
            placed.sort_unstable();
            placed.dedup_by_key(|(place, _)| *place);
            for group in placed.chunk_by(|a, b| a.0.0 == b.0.0) {
                let bucket = &mut buckets[group[0].0.0];
                let mut postings = Vec::with_capacity(group.len());
                for &((_, slot), freq) in group {
                    let freq = u32::try_from(freq).unwrap_or(u32::MAX).max(1);
                    let length = &mut bucket.lengths[slot as usize];
                    *length = length.saturating_add(freq);
                    postings.push((slot, freq));
                }
                bucket.terms.insert(token.as_str().into(), postings);
            }
        }
        for bucket in &mut buckets {
            bucket.size = bucket.encoded_size();
        }
        buckets
    }
}
