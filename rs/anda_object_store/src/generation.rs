//! Generation identities, their payload paths and compare-and-swap tokens.
//!
//! A generation is an ID of the form `<ms>-<salt>-<sequence>`, in hex. With a
//! leading dot its payload is the sibling object `gen/<location>.<ID>`. Without
//! one it is `gen/<location>/<ID>`: the only form before 0.15, where every key
//! has a directory of its own. File system backends do not remove directories,
//! so each deleted key would leave an empty one behind.

use base64::{Engine, prelude::BASE64_URL_SAFE};
use object_store::path::{Path, PathPart};
use rand::RngExt;
use sha3::Digest;
use std::sync::atomic::{AtomicU64, Ordering};

/// File systems limit a name to 255 bytes. Longer keys keep the directory
/// form, which adds nothing to their name.
const MAX_SIBLING_NAME: usize = 180;

static SEQUENCE: AtomicU64 = AtomicU64::new(0);

pub(crate) fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub(crate) fn new_generation(location: &Path) -> String {
    let id = generation_at(unix_ms(), rand::rng().random());
    match location.filename() {
        Some(name) if name.len() <= MAX_SIBLING_NAME => format!(".{id}"),
        _ => id,
    }
}

fn generation_at(ms: u64, salt: u128) -> String {
    // Unique within a process even after clock rollback or RNG repetition.
    // Across processes the random 128-bit component provides isolation.
    let sequence = SEQUENCE
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .expect("generation sequence exhausted");
    format!("{ms:016x}-{salt:032x}-{sequence:016x}")
}

/// The mint time of a well-formed generation of either form.
pub(crate) fn generation_timestamp_ms(value: &str) -> Option<u64> {
    let mut fields = value.strip_prefix('.').unwrap_or(value).split('-');
    let timestamp = fields.next()?;
    let salt = fields.next()?;
    let sequence = fields.next();
    let hex = |value: &str, len| value.len() == len && value.bytes().all(|b| b.is_ascii_hexdigit());
    if !hex(timestamp, 16) || fields.next().is_some() {
        return None;
    }
    match sequence {
        Some(sequence) if hex(salt, 32) && hex(sequence, 16) => {}
        None if hex(salt, 8) => {}
        _ => return None,
    }
    u64::from_str_radix(timestamp, 16).ok()
}

/// Maps a location and one of its generations to the payload path below
/// `prefix`.
pub(crate) fn generation_path(prefix: &Path, location: &Path, generation: &str) -> Path {
    if generation.starts_with('.')
        && let Some(name) = location.filename()
    {
        let name = format!("{name}{generation}");
        let name = PathPart::parse(&name).expect("a valid name plus an ID is valid");
        let parents = location.parts().take(location.parts_count() - 1);
        return prefix.parts().chain(parents).chain([name]).collect();
    }
    prefix
        .parts()
        .chain(location.parts())
        .chain([PathPart::from(generation)])
        .collect()
}

/// Splits a payload path below `prefix` into its location and generation.
/// Returns `None` for objects this crate did not write.
pub(crate) fn split_generation(prefix: &Path, path: &Path) -> Option<(Path, String)> {
    let mut parts: Vec<_> = path.prefix_match(prefix)?.collect();
    let last = parts.pop()?;
    let last = last.as_ref();
    let generation = match last.rfind('.') {
        Some(0) => return None,
        Some(dot) => {
            parts.push(PathPart::parse(&last[..dot]).ok()?);
            &last[dot..]
        }
        None => last,
    };
    generation_timestamp_ms(generation)?;
    let location: Path = parts.into_iter().collect();
    (!location.is_root()).then(|| (location, generation.to_string()))
}

/// ETags identify commits, not payload contents. Older payload-derived tokens
/// remain valid opaque strings when read from existing metadata.
pub(crate) fn commit_e_tag(generation: &str) -> String {
    let mut hash = sha3::Sha3_256::new();
    hash.update(b"anda_object_store.commit.v2:");
    hash.update(generation.as_bytes());
    BASE64_URL_SAFE.encode(hash.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_randomness_and_clock_rollback_do_not_reuse_identity() {
        let a = generation_at(10, 0);
        let b = generation_at(10, 0);
        let c = generation_at(9, 0);
        assert_ne!(a, b);
        assert_ne!(b, c);
        assert_eq!(generation_timestamp_ms(&a), Some(10));
        assert_eq!(
            generation_timestamp_ms("0000000000000001-deadbeef"),
            Some(1)
        );
        assert_eq!(
            generation_timestamp_ms(".0000000000000001-deadbeef"),
            Some(1)
        );
        for value in [
            "",
            ".",
            "0123",
            "not-a-generation",
            "zzzzzzzzzzzzzzzz-00000000",
            "..0000000000000001-deadbeef",
            "0000000000000001-not-hex!",
            "0000000000000001-00000000/child",
            "0000000000000001-00000000-extra",
        ] {
            assert_eq!(generation_timestamp_ms(value), None);
        }
    }

    #[test]
    fn payload_paths_round_trip_in_both_forms() {
        let prefix = Path::from("gen");
        let long = "x".repeat(MAX_SIBLING_NAME + 1);
        for (key, sibling) in [
            ("a", true),
            ("db/docs/1.cbor", true),
            ("with space/100%", true),
            (long.as_str(), false),
        ] {
            let location = Path::from(key);
            let generation = new_generation(&location);
            assert_eq!(generation.starts_with('.'), sibling, "{key}");
            assert!(unix_ms() - generation_timestamp_ms(&generation).unwrap() < 60_000);

            let path = generation_path(&prefix, &location, &generation);
            let depth = location.parts_count() + if sibling { 1 } else { 2 };
            assert_eq!(path.parts_count(), depth, "{path}");
            assert_eq!(
                split_generation(&prefix, &path),
                Some((location, generation))
            );
        }
        let old = "0000000000000001-deadbeef";
        let location = Path::from("db/1.cbor");
        let path = generation_path(&prefix, &location, old);
        assert_eq!(path.as_ref(), "gen/db/1.cbor/0000000000000001-deadbeef");
        assert_eq!(
            split_generation(&prefix, &path),
            Some((location, old.to_string()))
        );
        for foreign in [
            "gen/0000000000000001-deadbeef",
            "gen/.0000000000000001-deadbeef",
            "gen/a/.0000000000000001-deadbeef",
            "gen/a/readme.txt",
            "gen/a",
            "data/a.0000000000000001-deadbeef",
        ] {
            assert_eq!(
                split_generation(&prefix, &Path::from(foreign)),
                None,
                "{foreign}"
            );
        }
    }
}
