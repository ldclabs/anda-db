//! Allocation budgets run in their own test binary so other index tests cannot
//! contaminate the allocator counters. These are broad budgets, not exact layouts.
use anda_db_tfs::{BM25Index, default_tokenizer};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    collections::BTreeSet,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
};
use support::RawTokenizer;

mod support;

struct MeteredAllocator;
static METERING: AtomicBool = AtomicBool::new(false);
static ALLOCATED: AtomicUsize = AtomicUsize::new(0);
static FREED: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every operation forwards the original pointer and layout to System.
// Accounting uses only atomics and cannot recursively allocate.
unsafe impl GlobalAlloc for MeteredAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() && METERING.load(Relaxed) {
            ALLOCATED.fetch_add(layout.size(), Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if METERING.load(Relaxed) {
            FREED.fetch_add(layout.size(), Relaxed);
        }
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let next = unsafe { System.realloc(ptr, layout, new_size) };
        if !next.is_null() && METERING.load(Relaxed) {
            ALLOCATED.fetch_add(new_size, Relaxed);
            FREED.fetch_add(layout.size(), Relaxed);
        }
        next
    }
}

#[global_allocator]
static ALLOCATOR: MeteredAllocator = MeteredAllocator;

fn measure<R>(f: impl FnOnce() -> R) -> (R, usize, usize) {
    ALLOCATED.store(0, Relaxed);
    FREED.store(0, Relaxed);
    METERING.store(true, Relaxed);
    let result = f();
    METERING.store(false, Relaxed);
    (result, ALLOCATED.load(Relaxed), FREED.load(Relaxed))
}

#[test]
fn search_allocations_and_maintenance_reclamation() {
    for count in [1000, 20_000] {
        let index = BM25Index::new("allocations".into(), default_tokenizer(), None);
        for id in 0..count {
            index.insert(id, &format!("common term{id:06}"), 0).unwrap();
        }
        for query in ["missing", "term000099"] {
            let (hits, allocated, _) = measure(|| index.search(query, 10, None));
            assert_eq!(hits.len(), usize::from(query != "missing"));
            eprintln!("TFS_ALLOC docs={count} query={query} allocated={allocated}");
            // A match needs one score per document of its bucket, whose size is
            // bounded; a miss needs nothing.
            let scores = if hits.is_empty() {
                0
            } else {
                count as usize * 4
            };
            assert!(
                allocated < 8192 + scores,
                "small query allocated {allocated} bytes"
            );
        }
        for logical in [false, true] {
            let (hits, allocated, _) = measure(|| {
                index
                    .try_search_in_ids("common", 10, None, &[], logical)
                    .unwrap()
            });
            assert!(hits.is_empty());
            eprintln!("TFS_ALLOC docs={count} empty_scope logical={logical} allocated={allocated}");
            assert!(allocated < 8192, "empty scope allocated {allocated} bytes");
        }
    }

    // The slots of removed documents are reclaimed by compaction, and by a
    // flush for the buckets it writes.
    for flush in [false, true] {
        let index = BM25Index::new("reclamation".into(), RawTokenizer, None);
        for id in 0..20_000 {
            index.insert(id, "common", 0).unwrap();
        }
        index.purge_ids(&(1000..20_000).collect::<BTreeSet<_>>(), 1);
        let before = index.search("common", 10, None);
        let version = index.stats().version;
        let (_, allocated, freed) = measure(|| {
            if flush {
                futures::executor::block_on(index.flush_with(
                    1,
                    1,
                    |_| std::future::ready(Ok(())),
                    |_, _| std::future::ready(Ok(())),
                ))
                .unwrap();
            } else {
                index.compact_buckets();
            }
        });
        eprintln!("TFS_RECLAIM flush={flush} allocated={allocated} freed={freed}");
        assert!(
            freed > allocated + 200_000,
            "maintenance did not release the space of removed documents"
        );
        assert_eq!(index.search("common", 10, None), before);
        assert_eq!(index.stats().version, version);
        assert_eq!(index.has_pending_flush(), !flush);
        index.insert(20_000, "common", 2).unwrap();
        assert_eq!(index.len(), 1001);
    }
}
