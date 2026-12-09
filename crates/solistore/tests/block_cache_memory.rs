//! The block cache's bound holds for the process, not only for its own
//! count: a block it evicts is freed, not kept until some later read.
//!
//! An evicted block is freed through the epoch (a reader may still hold it
//! from its slot). Those frees were only deferred to the thread's bag and
//! collected when crossbeam got round to it, a few bags at a time: reads
//! through a cache smaller than the data left every block they evicted
//! allocated. A SoliDB reading a 42 GB data directory through a 128 MB cache
//! grew by the size of what it read, about 370 MB per pass over 180,000
//! documents, until it was OOM-killed.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};

use solistore::{Db, Options, WriteBatch};

/// The system allocator, counting the bytes live.
struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            LIVE.fetch_add(layout.size() as isize, Ordering::Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size() as isize, Ordering::Relaxed);
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            LIVE.fetch_add(
                new_size as isize - layout.size() as isize,
                Ordering::Relaxed,
            );
        }
        p
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn live() -> isize {
    LIVE.load(Ordering::Relaxed)
}

const DOCS: usize = 20_000;
const CACHE: u64 = 1 << 20;

/// A value of ~1 KB that compresses poorly, so that the data is ~20 times
/// the cache.
fn value(i: usize) -> Vec<u8> {
    let mut x = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..1024)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

fn key(i: usize) -> Vec<u8> {
    format!("doc:{i:06}").into_bytes()
}

fn loaded() -> (tempfile::TempDir, Db) {
    let dir = tempfile::tempdir().unwrap();
    let opts = Options {
        block_cache_size: CACHE,
        ..Options::default()
    };
    let db = Db::open(dir.path(), opts).unwrap();
    let cf = db.default_cf();
    for chunk in (0..DOCS).collect::<Vec<_>>().chunks(1000) {
        let mut batch = WriteBatch::new();
        for &i in chunk {
            batch.put(&cf, key(i), value(i));
        }
        db.write(batch).unwrap();
    }
    db.flush().unwrap();
    db.compact_range(&cf, None, None).unwrap();
    (dir, db)
}

/// Every document, read in batches as SoliDB's index reads do.
fn read_all(db: &Db, stride: usize) {
    let cf = db.default_cf();
    let keys: Vec<Vec<u8>> = (0..DOCS).map(|i| key((i * stride) % DOCS)).collect();
    for batch in keys.chunks(1024) {
        let got = db.multi_get(&cf, batch).unwrap();
        assert!(got.iter().all(Option::is_some));
    }
}

/// What one pass reads: what each pass kept when evicted blocks were never
/// freed (six passes, +117 MB).
const PASS: isize = (DOCS * 1024) as isize;

/// What the passes after the first may add to what the first left. On Linux
/// it is a few MB; on macOS and Windows live memory jumps between passes as
/// the background threads come and go (Windows: 46 MB after the first, then
/// 107, 76, 94, 67, 112, 136), so it is the lowest of the last three passes
/// that is compared: a jump comes back down, a leak never does (without the
/// fix, +1.5 GB by then).
const SLACK: isize = 2 * PASS;

/// The lowest of the last three readings, less the first.
fn grown(after_first: isize, after: &[isize]) -> isize {
    after[after.len() - 3..].iter().min().unwrap() - after_first
}

#[test]
fn reads_through_a_small_cache_free_what_they_evict() {
    let (_dir, db) = loaded();
    read_all(&db, 1);
    let after_first = live();
    let mut after = Vec::new();
    for pass in 0..6 {
        read_all(&db, 7 + pass * 2);
        after.push(live());
    }
    let grown = grown(after_first, &after);
    assert!(
        grown < SLACK,
        "six more passes over {} MB through a {} MB cache kept {} MB more \
         at their lowest (live after the first pass {} MB, then {:?} MB)",
        DOCS >> 10,
        CACHE >> 20,
        grown >> 20,
        after_first >> 20,
        after.iter().map(|b| b >> 20).collect::<Vec<_>>()
    );
}

#[test]
fn concurrent_reads_through_a_small_cache_free_what_they_evict() {
    let (_dir, db) = loaded();
    let db = std::sync::Arc::new(db);
    let round = |strides: [usize; 4]| {
        std::thread::scope(|s| {
            for stride in strides {
                let db = &db;
                s.spawn(move || read_all(db, stride));
            }
        });
    };
    round([1, 3, 7, 11]);
    let after_first = live();
    let mut after = Vec::new();
    for _ in 0..4 {
        round([13, 17, 19, 23]);
        after.push(live());
    }
    // Four readers each hold a guard for their batch, so the epoch trails
    // them and some evicted blocks are always waiting: a plateau of a few
    // batches' worth, not a slope (it was +380 MB a round, +1.5 GB in all).
    let grown = grown(after_first, &after);
    assert!(
        grown < SLACK,
        "four more rounds of four readers kept {} MB more at their lowest \
         (live after the first {} MB, then {:?} MB)",
        grown >> 20,
        after_first >> 20,
        after.iter().map(|b| b >> 20).collect::<Vec<_>>()
    );
}
