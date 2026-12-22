//! One bucket: a self-contained inverted index over some of the documents.

use rustc_hash::FxHashMap;
use std::collections::hash_map::Entry;

/// First byte of an encoded bucket. Releases before 0.15 wrote CBOR maps,
/// whose first byte is `0xa0` or above.
pub(super) const FORMAT: u8 = 1;

/// Rough encoded sizes, used between two exact measurements to decide when
/// the bucket is full.
pub(super) const DOCUMENT_SIZE: usize = 6;
pub(super) const TOKEN_SIZE: usize = 4;
pub(super) const POSTING_SIZE: usize = 2;

/// The documents of a bucket are numbered by *slot*, in insertion order. A
/// token's postings are `(slot, term frequency)` pairs in ascending slot
/// order, and they never mention a removed document.
#[derive(Default)]
pub(super) struct Bucket {
    /// Document id by slot. A removed document keeps its slot until
    /// [`Bucket::absorb`] copies the others into a new bucket.
    pub ids: Vec<u64>,
    /// Token count by slot, `0` once the document is removed.
    pub lengths: Vec<u32>,
    pub terms: FxHashMap<Box<str>, Vec<(u32, u32)>>,
    /// Documents that are not removed.
    pub live: usize,
    /// Encoded size, estimated while the bucket changes.
    pub size: usize,
    /// Counts modifications; the bucket is dirty while it is ahead of `saved`.
    pub version: u64,
    pub saved: u64,
}

impl Bucket {
    pub fn is_dirty(&self) -> bool {
        self.version > self.saved
    }

    /// Adds a document and returns its slot and token count.
    pub fn insert(&mut self, id: u64, tokens: FxHashMap<String, usize>) -> (u32, u32) {
        let slot = self.ids.len() as u32;
        let mut length = 0u32;
        for (token, freq) in tokens {
            let freq = u32::try_from(freq).unwrap_or(u32::MAX);
            length = length.saturating_add(freq);
            self.size += POSTING_SIZE;
            if let Some(postings) = self.terms.get_mut(token.as_str()) {
                postings.push((slot, freq));
            } else {
                self.size += TOKEN_SIZE + token.len();
                self.terms.insert(token.into(), vec![(slot, freq)]);
            }
        }
        self.ids.push(id);
        self.lengths.push(length);
        self.live += 1;
        self.size += DOCUMENT_SIZE;
        self.version += 1;
        (slot, length)
    }

    /// Removes the document in `slot` and returns its token count.
    ///
    /// `tokens` says where its postings are. Their frequencies add up to the
    /// token count; any other sum means the tokens are not the ones that were
    /// indexed, and the rest is found by reading the whole bucket.
    pub fn remove(&mut self, slot: u32, tokens: &FxHashMap<String, usize>) -> u32 {
        let length = self.mark_removed(slot);
        let mut found = 0u32;
        for token in tokens.keys() {
            let Some(postings) = self.terms.get_mut(token.as_str()) else {
                continue;
            };
            if let Ok(at) = postings.binary_search_by_key(&slot, |(slot, _)| *slot) {
                found = found.saturating_add(postings.remove(at).1);
                self.size = self.size.saturating_sub(POSTING_SIZE);
                if postings.is_empty() {
                    self.size = self.size.saturating_sub(TOKEN_SIZE + token.len());
                    self.terms.remove(token.as_str());
                }
            }
        }
        if found != length {
            self.sweep();
        }
        length
    }

    /// Marks a document as removed. Its postings must be dropped before the
    /// bucket is used again.
    pub fn mark_removed(&mut self, slot: u32) -> u32 {
        self.live -= 1;
        self.version += 1;
        std::mem::take(&mut self.lengths[slot as usize])
    }

    /// Drops the postings of every removed document.
    pub fn sweep(&mut self) {
        let lengths = &self.lengths;
        self.terms.retain(|_, postings| {
            postings.retain(|(slot, _)| lengths[*slot as usize] != 0);
            !postings.is_empty()
        });
        self.size = self.encoded_size();
    }

    /// Moves the documents of `other`, without the removed ones, behind the
    /// documents of this bucket.
    pub fn absorb(&mut self, other: Bucket) {
        let mut slots = vec![0u32; other.ids.len()];
        for (slot, (id, length)) in other.ids.into_iter().zip(other.lengths).enumerate() {
            if length != 0 {
                slots[slot] = self.ids.len() as u32;
                self.ids.push(id);
                self.lengths.push(length);
            }
        }
        for (token, postings) in other.terms {
            let moved = postings
                .into_iter()
                .map(|(slot, freq)| (slots[slot as usize], freq));
            match self.terms.entry(token) {
                Entry::Occupied(mut entry) => entry.get_mut().extend(moved),
                Entry::Vacant(entry) => {
                    entry.insert(moved.collect());
                }
            }
        }
        self.live += other.live;
        self.version += 1;
        self.size = self.encoded_size();
    }

    pub fn encode(&self) -> Vec<u8> {
        debug_assert_eq!(self.live, self.ids.len());
        let mut data = Vec::with_capacity(self.size);
        data.push(FORMAT);
        self.write(&mut data);
        data
    }

    pub fn encoded_size(&self) -> usize {
        let mut size = Measure(1);
        self.write(&mut size);
        size.0
    }

    /// The encoding is a sequence of LEB128 integers and token bytes:
    ///
    /// ```text
    /// documents, then per document: zigzag(id - previous id), token count
    /// tokens,    then per token:    byte length, bytes, postings,
    ///                  per posting: (slots skipped since the previous) * 2 + more,
    ///                               frequency - 2 if `more`, else it is 1
    /// ```
    ///
    /// Encoding requires a bucket without removed documents; measuring skips
    /// removed document headers so [`Self::sweep`] keeps an accurate estimate.
    fn write(&self, out: &mut impl Output) {
        out.integer(self.live as u64);
        let mut previous = 0u64;
        for (id, length) in self.ids.iter().zip(&self.lengths) {
            if *length == 0 {
                continue;
            }
            let delta = id.wrapping_sub(previous) as i64;
            out.integer(((delta << 1) ^ (delta >> 63)) as u64);
            out.integer(*length as u64);
            previous = *id;
        }
        out.integer(self.terms.len() as u64);
        for (token, postings) in &self.terms {
            out.integer(token.len() as u64);
            out.bytes(token.as_bytes());
            out.integer(postings.len() as u64);
            let mut next = 0u32;
            for (slot, freq) in postings {
                let more = *freq > 1;
                out.integer((slot.wrapping_sub(next) as u64) << 1 | more as u64);
                if more {
                    out.integer(*freq as u64 - 2);
                }
                next = slot + 1;
            }
        }
    }

    /// Reads an encoded bucket. Stored data is not trusted: everything a
    /// search indexes by is checked here.
    pub fn decode(data: &[u8]) -> Result<Self, &'static str> {
        let mut input = Input(
            data.strip_prefix(&[FORMAT])
                .ok_or("unknown bucket format")?,
        );
        let mut bucket = Self {
            size: data.len(),
            ..Default::default()
        };
        let documents = input.count()?;
        bucket.live = documents;
        bucket.ids.reserve_exact(documents);
        bucket.lengths.reserve_exact(documents);
        let mut previous = 0u64;
        for _ in 0..documents {
            let zigzag = input.integer()?;
            previous = previous.wrapping_add((zigzag >> 1) ^ (zigzag & 1).wrapping_neg());
            bucket.ids.push(previous);
            match input.small()? {
                0 => return Err("document without tokens"),
                length => bucket.lengths.push(length),
            }
        }
        let tokens = input.count()?;
        bucket.terms.reserve(tokens);
        // Removal relies on the sum of a document's frequencies to detect
        // missing postings when the caller supplies different text.
        let mut lengths = vec![0u32; documents];
        for _ in 0..tokens {
            let length = input.count()?;
            let token = std::str::from_utf8(input.bytes(length)?)
                .map_err(|_| "token is not valid UTF-8")?;
            let count = input.count()?;
            if count == 0 {
                return Err("token without postings");
            }
            let mut postings = Vec::with_capacity(count);
            let mut next = 0u64;
            for _ in 0..count {
                let gap = input.integer()?;
                let slot = next.saturating_add(gap >> 1);
                if slot >= documents as u64 {
                    return Err("posting of an unknown document");
                }
                let freq = if gap & 1 == 1 {
                    input
                        .small()?
                        .checked_add(2)
                        .ok_or("frequency out of range")?
                } else {
                    1
                };
                let length = &mut lengths[slot as usize];
                *length = length.saturating_add(freq);
                postings.push((slot as u32, freq));
                next = slot + 1;
            }
            if bucket.terms.insert(token.into(), postings).is_some() {
                return Err("token listed twice");
            }
        }
        if !input.0.is_empty() {
            return Err("trailing bytes");
        }
        if lengths != bucket.lengths {
            return Err("document length disagrees with postings");
        }
        Ok(bucket)
    }
}

trait Output {
    fn integer(&mut self, value: u64);
    fn bytes(&mut self, bytes: &[u8]);
}

impl Output for Vec<u8> {
    fn integer(&mut self, mut value: u64) {
        while value >= 0x80 {
            self.push(value as u8 | 0x80);
            value >>= 7;
        }
        self.push(value as u8);
    }

    fn bytes(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }
}

struct Measure(usize);

impl Output for Measure {
    fn integer(&mut self, value: u64) {
        self.0 += (u64::BITS - (value | 1).leading_zeros()).div_ceil(7) as usize;
    }

    fn bytes(&mut self, bytes: &[u8]) {
        self.0 += bytes.len();
    }
}

struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn integer(&mut self) -> Result<u64, &'static str> {
        let mut value = 0u64;
        for (index, byte) in self.0.iter().enumerate().take(10) {
            if index == 9 && *byte > 1 {
                return Err("integer out of range");
            }
            value |= ((byte & 0x7f) as u64) << (7 * index);
            if byte & 0x80 == 0 {
                self.0 = &self.0[index + 1..];
                return Ok(value);
            }
        }
        Err("truncated integer")
    }

    fn small(&mut self) -> Result<u32, &'static str> {
        u32::try_from(self.integer()?).map_err(|_| "integer out of range")
    }

    /// Reads the number of following items. Each takes at least one byte, so
    /// a corrupt count cannot reserve more memory than the input justifies.
    fn count(&mut self) -> Result<usize, &'static str> {
        match self.integer()? {
            count if count <= self.0.len() as u64 => Ok(count as usize),
            _ => Err("count exceeds the remaining input"),
        }
    }

    fn bytes(&mut self, length: usize) -> Result<&'a [u8], &'static str> {
        let (bytes, rest) = self.0.split_at_checked(length).ok_or("truncated bytes")?;
        self.0 = rest;
        Ok(bytes)
    }
}
