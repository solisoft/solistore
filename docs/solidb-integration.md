# Putting solistore under SoliDB

Status: plan, 2026-10-14. solistore passed the M7 go/no-go gates
(bench/results/2026-10-14-m7). This document is how it replaces RocksDB in
SoliDB without a flag day: every step ships on its own and keeps RocksDB
working until the last one.

## What SoliDB uses today

Surveyed in `~/Work/soli/db` (file:line references are to that tree):

- One RocksDB for data (`storage/engine.rs:315-339`, column families
  `default`, `_meta`, `__keyspaces__`, plus legacy 1.x per-collection
  families) and a second one for the replication log (`sync/log.rs:143-150`).
- Collection code already goes through `KsDbExt` / `KsBatchExt` / `KsCf`
  (`storage/keyspace.rs:305-539`): ~200 `*_ks` calls in 14 files. Their
  signatures still use RocksDB types: `IteratorMode`, `ReadOptions`,
  `DBPinnableSlice`, `rust_rocksdb::Error`, `WriteBatch`.
- Raw column-family code bypasses those traits: `collection_registry.rs`,
  `engine.rs`, `pending_drops.rs`, `database.rs`, `cf_ops.rs`,
  `keyspace_gc.rs`, `keyspace_migration.rs`; `_meta` is only ever reached
  that way.
- `WriteBatch` crosses modules: ~55 constructions, ~10 functions taking
  `&mut WriteBatch` (crud, txn, versioning, columnar, registry), batches
  spanning `_meta` and `__keyspaces__`.
- Errors: one `From<rust_rocksdb::Error> for DbError` plus ~130
  `map_err(.. InternalError(format!(..)))` sites. `DbError` itself carries
  no RocksDB type, but the public `solidb::storage` API does: `RocksDb`,
  `Database::db_arc()`, `Collection::new/open`, `KsIter::Item`.
- RocksDB features in use, each with a solistore equivalent:

  | SoliDB uses | solistore |
  |---|---|
  | create/drop CF at run time, `list_cf` | `create_cf`, `drop_cf`, `cf_names` |
  | get, pinned get, multi_get | `get` (`Bytes`), `multi_get` (one batched read), `multi_get_with` (values lent, no copy) |
  | atomic batch across CFs, `sync` per write | `WriteBatch`, `WriteOptions { sync }` |
  | `delete_range` in a batch, then `compact_range` | same; reclaim measured at M7 |
  | bounded iterators, `From(k, Reverse)` as seek-for-prev | `iterator_opt` with the same modes |
  | `prefix_iterator` without extractor (= seek, caller stops) | `From(prefix, Forward)` |
  | checkpoint (`POST /_api/backup`) | `checkpoint` (hard links) |
  | memtable / table-reader / block-cache / files-per-level properties | `memtable_bytes`, `table_readers_bytes`, `block_cache_usage`, `files_per_level` |
  | `get_approximate_sizes_cf` (keyspace disk usage) | `approximate_size(cf, start, end)` |
  | `set_readahead_size` | no-op (pread); revisit if scans need it |
  | `delete_file_in_range_cf` (migration only) | not needed |

## Two decisions (taken 2026-10-14: Eventual 100 ms; refuse the 1.x layout)

1. **Durability.** SoliDB writes with `sync = false` today, except
   transaction commits. solistore's default is an fsync per commit
   group. Ship with `Durability::Eventual { 100 ms }`, which keeps today's
   behaviour (process crash loses nothing; power loss up to 100 ms) and
   measured at RocksDB's speed. Offer `--durability full` and decide on the
   default after measuring SoliDB's own workloads with both.
2. **The 1.x layout.** About 1,700 lines exist only for per-collection
   column families (migration, CF reuse grace, legacy branches, legacy disk
   usage). Since 2.0 every start migrates them. Recommendation: solistore
   refuses a database that is not fully on the shared-keyspace layout
   (`_meta storage_format=2`, no `pending_drop:` markers, no column family
   besides the three), and the legacy code is removed in the major version
   that drops RocksDB.

## Steps

### S1 — A storage interface in SoliDB, RocksDB behind it (no behaviour change)

**Done** on SoliDB's `feat/storage-kv` branch: `storage::kv::Kv` is an
enum-dispatched engine with RocksDB's method names and SoliDB's own types
(`KvCf`, `KvBatch`, `KvIter`, `KvError`, read and write options), and the
`RocksDb` alias names it. RocksDB is configured and opened in
`storage/kv/rocks.rs`; `rust_rocksdb` is named nowhere else outside tests of
the 1.x layout. A trait was not needed: a closed enum keeps every call
statically dispatched.

New module `storage::kv`, owned by SoliDB:

- `Kv` (open, `cf(name)`, `create_cf`, `drop_cf`, `cf_names`, `get`,
  `get_pinned`, `multi_get`, `write(batch, sync)`, `iter(cf, bounds, mode)`,
  `compact_range`, `flush`, `checkpoint`, `approximate_size`, `metrics()`),
  `KvBatch`, `KvIter`, `IterMode`, `Bounds`, `KvError`.
- `RocksKv` implements it over today's `RocksDb`.
- Move, in this order, each a reviewable change with the full test suite
  green in CI:
  1. `keyspace.rs`: `KsDbExt`/`KsBatchExt` over `Kv`/`KvBatch`; `KsIter`
     items become `Result<(Bytes, Bytes), KvError>`; drop `KsCf::raw()`
     (one caller, legacy disk usage).
  2. The `&mut WriteBatch` functions (crud, txn, versioning, columnar,
     registry) to `KvBatch`.
  3. `IteratorMode`/`ReadOptions` sites outside keyspace.rs (crud, scan,
     versioning, indexes, index_opt, driver) to `IterMode`/`Bounds`.
  4. Raw CF code (registry, engine, gc, cf_ops, pending_drops, database) to
     `Kv`.
  5. Metrics (`engine.rs:1095-1145`) and checkpoint (`engine.rs:410-438`)
     through `Kv::metrics`/`Kv::checkpoint`.
  6. `sync/log.rs` onto its own `Kv` instance.
  7. Public API: `Database::db_arc()` and `Collection::new/open` stop
     exposing `Arc<RocksDb>`.
- Done when `rust_rocksdb` is named only in `storage/kv/rocks.rs` and in
  tests that exercise the legacy layout.

Estimate: the largest step. ~30 files, mostly mechanical; the 130
`map_err` sites shrink to one `From<KvError>`.

### S2 — solistore behind a feature, chosen per data directory

**Done** (SoliDB `feat/storage-kv`, 2026-10-14):

- solistore is a second `Kv` engine behind `engine-solistore`, with a git
  dependency on this repository.
- Each data directory records its engine in an `ENGINE` file. An unmarked
  directory with RocksDB `OPTIONS-*` files is RocksDB's; any other
  ambiguous one is refused. A new directory takes `SOLIDB_ENGINE`.
- Durability on solistore is set by `SOLIDB_DURABILITY`: `eventual`
  (100 ms) by default, or `full`.
- `KvBatch` takes its engine from its first column family, and memory
  figures come from a database-wide `Kv::memory()`.
- `/metrics` exports `solidb_storage_*` counters on both engines.
- All 121 SoliDB test binaries pass on both engines.

Measured in the whole server against RocksDB 11.8.1, at 1M documents over
the native driver with the query cache off. The numbers are on the
results dashboard and in `bench/results/2026-10-14-solidb-server`.

| | Ratio |
|---|---|
| Driver phases, 64 connections | 0.99-1.11 |
| Driver phases, 256 connections | 1.00-1.14 |
| SDBQL queries, writes included | 1.02-1.16 |

Peak RSS is 1.02-1.08x RocksDB's. Getting there took these solistore
changes (d1fc8f5 to f3d1618):

- Block seeks without key copies.
- A fast block-cache hasher.
- No fsync inside a memtable switch, with point-in-time recovery across
  WALs.
- Memtables counted like RocksDB's.
- Each table opened once, before it is installed.
- A commit pipeline that holds up with more writers than cores.

The CI job that runs SoliDB's tests on solistore (`test-solistore`) is in
place, and the release job waits for it.

Since then (2026-10-15):

- Point reads copy a small value instead of handing out a slice that kept
  its 4 KiB block or 1 MiB arena chunk alive (53fa0eb). At 5M documents,
  with 64 connections each reading 5,000 documents per query, peak RSS went
  from 1.27x RocksDB's to 0.66x.
- A synced write in eventual mode fsyncs every older WAL itself (9ff023f).
  It could rely on the background syncer's fsync of one, started but not
  finished, and be lost with that WAL's tail. Seen once on macOS CI.
- Compaction to the bottom of the tree writes sequence 0, as RocksDB does:
  tables 1.07x RocksDB's size -> 1.02x after a 1M-document load.

Since then (2026-11-08, Bonfire #777), for SoliDB's full scans and
aggregations:

- `Db::snapshot()` gives one view to any number of iterators and gets on
  any threads, passed as `ReadOptions { snapshot: Some(s), .. }` to
  `Db::iterator_opt` (or `s.get`, `s.iterator_opt`).
  `Db::split_points(cf, lo, hi, n)` (or the snapshot's) cuts a keyspace
  into `n` parts of about equal size, estimated from the table indexes
  and the memtables. A parallel scan is: snapshot, split points, one
  iterator per part on its own thread. A snapshot pins its memtables and
  table files until dropped.
- `DbIterator::next_ref()` borrows each entry until the next call, with no
  allocation per entry walking forward; `Db::for_each(cf, opts, mode, f)`
  is the same as a visitor. `KsIter` can hand out slices instead of
  `(Bytes, Bytes)`.
- `ReadOptions` gained a field: the release is 0.3.0.
- Warm, one thread, 1M documents of ~430 B: 147 ms a pass -> 71 ms
  through `next_ref` (84 ms through the owned iterator); 8 threads over
  one snapshot 23 -> 15 ms (`bench/results/2026-11-08-scan`).

Then (2026-11-08, `perf/point-reads`), for the documents a query fetches
by key. The release is 0.3.1: nothing changes signature.

- `multi_get` reads its keys as one batch instead of one by one: sorted
  once (not at all when they arrive in order), each memtable and each
  table read once for all of them, in stages (filters, then blocks, then
  the seeks) so that the cache misses of different keys overlap, and a
  block shared by consecutive keys read once.
- `Db::multi_get_with(cf, keys, f)` and `Snapshot::multi_get_with` call
  `f(i, Option<&[u8]>)` once per key, in the order of `keys`, with the
  value borrowed from its memtable or cached block for the length of the
  call; on an error `f` is not called. Two places in SoliDB can take it:
  - `storage/kv/solistore.rs` `multi_get` turns each `Bytes` into a `Vec`
    (`v.to_vec()`): two allocations and copies for a small document (one
    into the `Bytes`, one out of it) where `multi_get_with` needs one,
    straight from the block.
  - `Kv::multi_get_pinned_cf` (`multi_get_pinned_ks`, read by
    `collection/indexes.rs`) collects `Bytes`. A visitor over
    `multi_get_with` would let the index paths decode each document where
    it lies; RocksDB's side stays on `batched_multi_get_cf`.
- A get finds its data block from fences kept per block (an 8-byte word
  and an offset, ~12 bytes a block, ~200 KB per 64 MiB table, charged to
  the cache budget) instead of walking the index, and searches the block
  without rebuilding keys.
- Warm, 1M documents of ~430 B, 4 GiB cache, ns a document, medians of 5
  interleaved runs (`bench/results/2026-11-08-point-reads`):

  | | 0.3.0 | 0.3.1 | RocksDB |
  |---|---:|---:|---:|
  | `get`, 1 thread | 1,088 | 685 | 1,643 |
  | `get`, 8 threads | 1,187 | 784 | 1,995 |
  | `multi_get` of 20, 1 thread | 1,086 | 608 | 1,460 |
  | `multi_get_with` of 20, 1 thread | 1,084 (`multi_get`) | 493 | 1,466 |
  | `multi_get` of 20, 8 threads | 1,186 | 722 | 1,728 |

Then (2026-11-11), for SoliDB's durable transactions (its cards #788, #797
and #804). The release is 0.4.0: `Options` gained a field.

- A cached block is read from a slot of its table, without the cache:
  a point read whose block is cached takes no lock and writes nothing
  another thread reads (`bench/results/2026-11-10-block-cache-slots`).
- `Options::wal_allocate_ahead` (4 MiB, 0 for none): on Linux a WAL file
  is `fallocate`d ahead of its writes. An fdatasync after an append that
  grew the file took 32 µs on XFS over NVMe, 14.5 µs into blocks the file
  already owned; a recycled WAL already has them, a new one did not. The
  log's reader takes a tail of zeros of any length as the end of the log.
- The leader of an fsynced group of three writers or more, and of at most
  64 KiB, gives its place to the next group, inserts every member's batch
  and publishes before it wakes them: each is woken once, to find its
  write visible. With 32 durable committers on 8 CPUs, waiting for the
  group's publication was 9% of the CPU.
- `WriteBatch::append(other)`: two batches as one, written atomically with
  one WAL record and one fsync. SoliDB's group committer gathers the
  transaction commits of its connections with it instead of leaving each
  connection's thread asleep through its group's fsync.
- SoliDB's bank benchmark, 32 clients, every commit fsynced, in
  containers: 77,700 -> 108,600 transfers a second in one request over
  the day (PostgreSQL's function: 113,900), 51,800 -> 71,700 over five
  round trips (PostgreSQL: 67,400), of which the group insert is 80,800
  -> 86,400 and 53,400 -> 58,200.

- `storage/kv/solistore.rs`: `Kv` over `solistore::Db`, behind a cargo
  feature `engine-solistore` (git dependency on
  github.com/solisoft/solistore, crates.io once published).
- Missing in solistore: the `EngineProfile` knobs (prod/dev sizes) mapped
  onto `Options`. `approximate_size` is done.
- In SoliDB: `KvBatch::default()` cannot know its engine, so a batch takes
  its engine from the first column family written to it. Memory metrics
  move to a database-wide `Kv::metrics()`: solistore's figures are not
  per column family.
- The engine is recorded in the data directory (`ENGINE` file); a
  directory is opened with the engine that wrote it, so a binary with both
  can serve either. `--engine solistore` selects it for a new directory.
- CI: the `test` job runs twice, once per engine. A failure in one is a
  failure.

Then (2026-11-16), for SoliDB's bulk loads (its card #874). The release is
0.4.1: nothing public changed.

- A batch of 16 entries or more is applied to the memtable in key order,
  each entry searched from where the one before went
  (`SkipList::insert_hinted`): one descent of the list per batch instead
  of one per entry. `SkipList::insert` was 22% of the processor of a load
  of 8.64 million points into SoliDB (8 connections, batches of 5,000
  documents, a 2 GB write buffer); that load went from 1.19 to 1.41
  million points a second. An entry keeps the sequence number of its
  place in the batch.

### S3 — Moving existing data

**Done** (SoliDB `feat/storage-kv`, 942074d5): `solidb-migrate-engine`
copies a stopped RocksDB data directory into solistore, verifies each
column family (entries, bytes, a hash of every key and value), swaps the
directories and keeps the RocksDB one as a backup. 1.47M entries took
1.1 s; the server answered the same afterwards. It opens RocksDB itself
(which takes its lock) rather than a checkpoint.

- `solidb-migrate-engine <dir>`: open the RocksDB directory (taking its
  lock, so not while a server runs on it), build each column family into
  solistore as bottom-level tables with `Db::ingest` on up to eight
  threads, copy the sync log alongside, write `ENGINE`, verify per column
  family in parallel (entry count and a hash of keys and values), then
  swap directories. The source stays as a backup until removed by hand
  (711c1548, SoliDB 2.4.1).
- Logical `solidb-dump` / `solidb-restore` remain the fallback.

### S4 — Proving it on real workloads, then rolling out

- The dev box's server (92 databases, 1,809 collections) on solistore for
  a week, both engines' `/metrics` compared.
- SoliDB's own benchmarks on both: the framework bench through the driver
  with the query cache off (see the profiling note in SoliDB's memory),
  the HTTP API tests, `bench_all.sh` for the clients.
- Then production, one instance at a time, with the RocksDB directory kept
  for rollback.

### S5 — Removing RocksDB

- Default engine solistore; RocksDB kept one minor version for rollback.
- Then remove `rust-rocksdb`, `storage/kv/rocks.rs`, the 1.x layout code,
  and the CI work that exists for C++: the Windows job can run tests again
  instead of a compile-only check, the musl/aarch64 cross g++ toolchains
  go, `LIBCLANG_PATH` goes, and the 95-minute compile that motivated all
  of this should drop to the Rust part.
- `jemalloc`'s `unprefixed_malloc_on_supported_platforms` existed so that
  RocksDB's C++ allocations went through jemalloc; reconsider it.
- MSRV 1.91 was set by rust-rocksdb 0.53; solistore needs no more than
  that, so it can stay or be lowered.

## Open items in solistore before S2

- Write margins, thin at the go/no-go (load 0.81x, update 0.82x of
  RocksDB without sync), are now wide: 1.31x and 1.53x at 5M, medians of
  3 (2026-11-01). Durable commits from 8 threads are 3.4x; from one thread
  in eventual mode 0.89x, a 0.1 s phase the first fsync decides.
- Tables are ~2% larger than RocksDB's for the same data (was 7%, before
  sequences were zeroed at the bottom of the tree). The rest is the index.
  It now stores shortened separators as RocksDB does, but that alone took
  only 0.5% off a table of the bench's key mix (index 8.3% → 7.9% of the
  file). Index entries now share their prefix, restart every 4: tables
  1.6% smaller on the quick bench, reads as fast (16 saved 0.4% more and
  cost scans 3.5%).
- The memtable counts what it holds. Its skiplist keeps each node's
  links, key and value in one arena allocation (~22 bytes of overhead)
  where the crossbeam one cost ~112 bytes per entry counted as 32. A
  64 MiB memtable of the bench's key mix holds 369k entries (374k before:
  flushes are as frequent) in 68 MB of RSS instead of 104 MB. On the
  quick bench (1M documents), peak RSS is 0.88-0.97x what it was; peak
  RSS at 5M against RocksDB (1.05x before) is to be measured again.
- Level targets are dynamic (RocksDB's `level_compaction_dynamic_level_bytes`,
  on by default): at 5M documents the load ran 17% faster with a third less
  compaction writing (write amplification 2.57 against 3.06), scans 25% and
  updates 17% faster, and the database ended 17% smaller on disk (1,188 MB
  against 1,425 MB).
- Miri runs in CI on the skiplist and memtable tests, the crate's `unsafe`
  (the old cast went with the crossbeam skiplist; `sync_file_range` is FFI,
  out of Miri's reach). Stacked Borrows found nothing, data races and
  leaks included.
- The decoders are fuzzed (`fuzz/`, cargo-fuzz): the first runs found two
  panics, a key shorter than its trailer in a corrupt block and a MANIFEST
  without the default column family, both now errors.
- `loom` checks the commit path's leader election and publication
  (`commit_queue.rs`, extracted from `db.rs` for it), memtable switch
  included.
- Windows: `StdFs::sync_dir` flushes the directory (`FlushFileBuffers` on
  a handle opened with `FILE_FLAG_BACKUP_SEMANTICS`; a file system without
  it, FAT or some shares, is left as before). CI runs the crash test on
  NTFS, 20 process kills: recovery is checked there, power loss is not.
  `start_writeback` is still nothing on Windows (an optimisation, off by
  default).

Then (2026-11-17), for SoliDB's counter fields (its card #943). The release
is 0.4.2 (0.4.1 was never published).

- `Db::write_unsynced` applies a batch and returns once it is visible,
  without an fsync, whatever the durability; it is durable once a later
  `sync_wal`, or a later write that waits for its fsync, has returned.
  SoliDB numbers a document under a per-collection lock: in
  `Durability::Full` the write was fsynced under that lock and the inserts
  waiting shared nothing (455 a second whatever the clients). It now
  writes unsynced under the lock and syncs outside it: 3,482 a second
  from 32 clients, against 3,552 for a collection without a counter.

Then (2026-12-09), for SoliDB's memory: a local server reading a 42 GB
directory through its 128 MB cache grew to 17 GB of memory and 31 GB of
swap within minutes and was OOM-killed again and again. The release is
0.4.3: nothing public changed.

- A block the cache evicts is freed. The free goes through the epoch (a
  reader may still hold the block from its slot), and crossbeam collected
  deferred frees on one outermost pin in 128, a few bags at a time; an
  eviction happens under the guard of the read that caused it, and a
  `multi_get` holds one for its whole batch, so collection came about once
  per 128 batches while each batch evicted a block per miss. Each thread
  now flushes its deferred frees every 32 evictions, which also collects.
  20 MB read six times through a 1 MB cache kept 1.8 GB, now nothing
  (`tests/block_cache_memory.rs`). In SoliDB, five passes over 180,000
  documents of ~1 KB went from 664 -> 3,693 MB to a flat 330-350 MB.
