# Benchmarks

These numbers come from `db_bench` ([`tools/db_bench.cpp`](../tools/db_bench.cpp)) on
one machine, so read them as relative, not absolute: they show what each feature
costs or saves next to the baseline beside it.

**Setup.**

- Machine: a 4-vCPU cloud VM (Intel Xeon @ 2.30 GHz), Linux, ext4 on a virtual disk.
- Build: Release (`-O2`) with GCC 13 and Snappy.
- Workload: 1,000,000 entries, 16-byte keys and 100-byte values that compress
  to about 50%.
- Defaults otherwise: 8 MiB block cache, 4 MiB write buffer, one thread,
  `sync = false`, background compaction thread on.

The whole database (about 50 MB) fits in the OS page cache. So the "disk" reads
below are really page-cache reads, and the rate-limiter numbers show its
accuracy, not what it buys on a busy disk (see the
[rate limiter section](#compaction-rate-limiter)).

To reproduce:

```sh
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release -j
./build-release/db_bench --num=1000000 \
  --benchmarks=fillseq,fillrandom,overwrite,readrandom,multireadrandom,readseq,readreverse,seekrandom,mergerandom
./build-release/db_bench --num=1000000 --prefix_len=13 --prefix_bloom=true  --reads=200000 --benchmarks=fillrandom,prefixscan,prefixmiss
./build-release/db_bench --num=1000000 --prefix_len=13 --prefix_bloom=false --reads=200000 --benchmarks=fillrandom,prefixscan,prefixmiss
./build-release/db_bench --num=1000000 --compaction_rate=0        --benchmarks=fillrandom,overwrite,readwhilecompacting
./build-release/db_bench --num=1000000 --compaction_rate=33554432 --benchmarks=fillrandom,overwrite,readwhilecompacting
./build-release/db_bench --num=1000000 --compaction_rate=8388608  --benchmarks=fillrandom,overwrite,readwhilecompacting
```

## Core workloads

| Benchmark | µs/op | ops/s | Notes |
|---|---:|---:|---|
| `fillseq` | 2.41 | 415,700 | 13 compactions, 62 MB written |
| `fillrandom` | 4.74 | 211,100 | 22 compactions, 219 MB written; 2.2 s of write stops |
| `overwrite` | 7.05 | 141,900 | random overwrites of a full DB; 6 s of stalls while compaction catches up |
| `readrandom` | 8.82 | 113,400 | 63% of the keys exist (`fillrandom` repeats keys); 10% block-cache hits |
| `multireadrandom` | 8.69 | 115,100 | `MultiGet`, 32 keys per call |
| `readseq` | 0.41 | 2,469,600 | full forward scan |
| `readreverse` | 0.67 | 1,492,600 | full backward scan |
| `seekrandom` | 16.72 | 59,800 | iterator `Seek` to a random key |
| `mergerandom` | 2.50 | 399,500 | `Merge` (uint64 add) into 100,000 counters |

**MultiGet** is about 1.5% faster than the same reads done one `Get` at a
time. It takes one read view (memtables and version) for the whole batch,
and it sorts the keys so that neighbouring keys hit the same table and data
block. It does no parallel I/O, so most of the cost is still one block read
per key. The batch API is there so that I/O can be parallelized later without
changing callers.

**Merge** runs at about 1.9x the speed of `fillrandom`. Part of that is the
smaller value (8 bytes), and part is that a merge is a blind write: it
never reads the old value. The operands fold together later, on reads and in
compaction. One million merges into 100,000 counters grew the tables by only
about 2 MB, because compaction folds a counter's operands into one value.

## Prefix bloom filters

The prefix is the first 13 bytes of a 16-byte key, so each prefix holds up to
1,000 keys (about 630 after `fillrandom`). Both runs make the same seeks.
With `--prefix_bloom=false` there is no extractor and the benchmark checks the
prefix by hand, the way an application without this feature would.

| Benchmark | With extractor and prefix bloom | Without | Speedup |
|---|---:|---:|---:|
| `prefixscan` (seek to a prefix, read all its keys) | 251 µs/op | 291 µs/op | 1.16x |
| `prefixmiss` (seek to a prefix that has no keys) | **0.88 µs/op** | 3.94 µs/op | **4.5x** |

The biggest win is on misses. `prefixmiss` seeks to targets like
`000000000012a`, which sort between real keys, so key ranges can't rule any
table out. Without an extractor, every level has to position an iterator and
read a block just to learn that the next key has a different prefix. With
one, each table's filter answers "no such prefix" from memory, and the
`LevelIterator` drops the table before reading anything.

`prefixscan` gains less, because most of its time goes to reading the ~630
entries it returns. The filters only skip tables at the start. Still,
`prefix_same_as_start` also ends the scan at the prefix boundary inside the
engine, so the application doesn't compare keys itself.

The cost is filter space: every prefix is one more key in each table's
filter. Setting `whole_key_filtering = false` keeps only the prefixes, and
point lookups then check the prefix instead.

## Compaction rate limiter

This test runs `readrandom` in the foreground while a full `CompactRange`
rewrites the whole database (about 50 MB read and 50 MB written) on another
thread.

| `compaction_rate` | Compaction time | Reads during it | Read µs/op | p50 / p99 / p99.9 µs |
|---|---:|---:|---:|---:|
| unlimited | 1.14 s | 133,900 | 8.54 | 11.5 / 29.4 / 55.3 |
| 32 MiB/s | 3.32 s | 421,500 | 7.92 | 11.1 / 28.4 / 54.3 |
| 8 MiB/s | 14.21 s | 1,838,600 | 7.78 | 10.6 / 28.0 / 55.5 |

The limiter holds its rate. About 105 MB charged at 32 MiB/s should take
3.1 s, and it took 3.3 s. At 8 MiB/s it should take 13.1 s, and it took
14.2 s. The difference is the first burst and the fixed cost of compaction.

On this machine, foreground reads got only about 9% faster under the limiter.
That is expected here: the data sits in the page cache, so compaction competes
with reads for CPU, not for the disk. On a real disk, especially one shared
with the WAL, the gain comes from shorter I/O queues, and it is much larger.
The trade-off is the same either way: a throttled compaction takes longer to
work off L0, so set the rate above the sustained write rate times the write
amplification (here about 5x), or writes will stall.

## Checkpoints and backups

These were not timed with `db_bench`, since their cost is easy to work out.
`CreateCheckpoint` blocks writers only while it syncs and copies the live
WALs (at most a few `write_buffer_size`s) and writes one manifest record.
Tables are hard-linked afterwards: a few dozen links for this database,
done in milliseconds. `BackupEngine::CreateNewBackup` then copies only the tables
that aren't in `shared/` yet. A second backup after a small change copies the
new tables plus the WALs, as `BackupsAreIncrementalAndIndependent` in
[`tests/test_checkpoint.cpp`](../tests/test_checkpoint.cpp) checks.

## Parallel background work

Same setup, 1,000,000 random writes into a fresh database (`fillrandom`), then
1,000,000 more over the same keys (`overwrite`, which compacts much more).
"Before" is the previous release (`main` at PR 10), which flushed and compacted
on one background thread: a flush that came due during a long compaction had
to wait for it, and once two memtables were waiting, writers stopped. Two runs
each:

| Build | `fillrandom` ops/s | `overwrite` ops/s | Write stops | Time stalled (fill + overwrite) |
|---|---:|---:|---:|---:|
| before (one thread) | 210,500 / 228,400 | 153,100 / 180,800 | 63 / 49 | 8.6 s / 7.1 s |
| `max_background_compactions=1` | 248,500 / 272,100 | 187,300 / 189,100 | 0 / 0 | 4.9 s / 4.6 s |
| `max_background_compactions=2` (default) | 262,100 / 267,100 | 223,500 / 222,700 | 0 / 0 | 4.0 s / 4.5 s |

```sh
./build-release/db_bench --num=1000000 --benchmarks=fillrandom,overwrite --max_background_compactions=2
```

- **Stops are gone.** With a thread of its own, a flush starts as soon as a
  memtable is full, so writers never wait for a memtable slot. What is left
  is the 1 ms-per-write slowdown when level 0 reaches 8 tables, which works
  as designed: it paces writers to what compaction can absorb.
- **Two compactions beat one for heavy overwrites** (+18%): while L0 -> L1
  runs, an L1 -> L2 compaction on another key range can run beside it, so
  level 0 drains faster. For a fill into an empty key range the gain is
  small, because most compactions touch level 0, and only one L0 compaction
  can run at a time.
- Write amplification is unchanged (the bytes compactions wrote differ by a
  few percent between runs, in both directions).

## Bulk loading and transactions

| Benchmark | µs/op | ops/s | Notes |
|---|---:|---:|---|
| `fillseq` | 1.88 | 531,300 | 1M sequential `Put`s, 14 compactions, 65 MB written |
| `ingest` | 1.47 | 680,100 | the same 1M keys through `SstFileWriter` (16 files) + one `IngestExternalFiles` |
| `txnrandom`, 1 thread | 25.7 | 38,900 | per transaction: 2 `GetForUpdate`, 2 `Put`, `Commit` |
| `txnrandom`, 4 threads | 29.1 | 34,400 total | 1 conflict in 250,000 commits over 1M keys |
| `txnrandom`, 4 threads, 100K keys | 26.7 | 37,400 total | 4 conflicts |

```sh
./build-release/db_bench --num=1000000 --benchmarks=fillseq,ingest,readrandom
./build-release/db_bench --num=1000000 --benchmarks=fillrandom,txnrandom --threads=4
```

`ingest` includes writing the files with `SstFileWriter`. It writes each byte
twice (the file, then its copy with the sequence number stamped in) and runs
no compaction afterwards: the files go straight to the bottom level. `fillseq`
writes each byte to the WAL, then a table, and then rewrites it in compactions
(65 MB for 1M entries of 110 bytes).

A transaction costs about 6x a plain `Put` here, because its two
`GetForUpdate`s are random reads (this database is 7x the block cache) and the
commit check looks up both keys again. The check runs while the writer lock is
held, so transactions serialize at commit; that is also why 4 threads don't
add throughput. Keep commits small. Conflicts are rare unless threads really
do update the same keys: the counter test in `db_stress` (8 hot keys, 8
threads) sees about 1 conflict per 100 increments.

## Universal compaction

Same setup: 1,000,000 random writes into a fresh database (`fillrandom`), then
1,000,000 more over the same keys (`overwrite`), then 200,000 random reads and
a full scan. "Write amp" is what compactions wrote divided by what the user
wrote, since the database was opened (so the `overwrite` row covers both
phases).

| Style | `fillrandom` ops/s | write amp | `overwrite` ops/s | write amp | tables after | `readrandom` ops/s | `readseq` ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| leveled (default) | 242,800 | 2.25 | 193,500 | 2.70 | 54 MB | 116,000 | 2,397,000 |
| universal, trigger 4 | 324,300 | 1.62 | 268,800 | 1.64 | 102 MB | 111,300 | 1,181,000 |
| universal, trigger 8 | 279,500 | 1.11 | 292,400 | 1.05 | 101 MB | 104,900 | 1,124,000 |

```sh
./build-release/db_bench --num=1000000 --reads=200000 --benchmarks=fillrandom,overwrite,readrandom,readseq --compaction_style=universal --level0_file_num_compaction_trigger=8
```

- **Writes get cheaper.** Universal merges whole sorted runs of similar size
  instead of pushing every key down level by level, so each byte is
  rewritten fewer times: 1.05x against 2.70x for the overwrite workload.
  Writers stall less and run 40-50% faster.
- **Space and scans pay for it.** Old versions survive until the runs that
  hold them are merged; after the overwrite the tables take twice the space
  (`max_size_amplification_percent = 200` allows up to 3x). A full scan reads
  every run, so it is half as fast. Point reads barely change (bloom filters
  skip most runs).
- **The trigger is the main knob.** It bounds the number of runs, so it
  bounds read cost, but it must leave room: when every slot holds a run much
  bigger than a memtable, the newest run absorbs one flush at a time and is
  rewritten each time. With a data set hundreds of times the write buffer,
  trigger 8 writes a third less than trigger 4 here.

## Column families

`fillrandom` and `readrandom` with the keys spread over 1 or 4 column families
(key k in family k % 4), each with its own 4 MiB write buffer:

| Column families | `fillrandom` ops/s | stalls | compactions (MB written) | `readrandom` ops/s |
|---:|---:|---:|---:|---:|
| 1 | 240,700 | 1.25 s | 26 (251 MB) | 116,500 |
| 4 | 248,700 | 0 | 12 (85 MB) | 108,200 |

```sh
./build-release/db_bench --num=1000000 --reads=200000 --benchmarks=fillrandom,readrandom --column_families=4
```

Each family is a smaller LSM tree with its own memtable, so with four of them
there is four times the memtable memory and each tree is a level shallower:
less compaction and no stalls in this run. The write path itself costs the
same: every family shares the one WAL and its group commit. Reads were 7%
slower in this single run; the four trees have more L0 tables between them
(2 each), so a lookup checks more files.

## FIFO compaction

`fillrandom` then 200,000 random reads, per compaction style. FIFO's size limit
is 64 MiB, a little less than the data set, so the oldest tables are deleted
near the end of the fill.

| Style | `fillrandom` ops/s | compaction MB written | stalls | tables | `readrandom` ops/s | keys found |
|---|---:|---:|---:|---|---:|---:|
| leveled | 250,400 | 251 | 1.18 s | 24 in L1-L2 | 131,000 | 125,819 |
| universal, trigger 4 | 294,800 | 144 | 7 ms | 30 in 4 runs + L0 | 115,400 | 125,819 |
| FIFO, 64 MiB | 394,600 | 0 | 0 | 52 in L0 | 73,000 | 120,488 |

```sh
./build-release/db_bench --num=1000000 --reads=200000 --benchmarks=fillrandom,readrandom --compaction_style=fifo --fifo_max_table_files_size=67108864
```

- **Writes cost one flush.** FIFO never rewrites anything, so it writes 60%
  faster than leveled with no stalls, and the oldest data disappears by
  unlinking whole tables.
- **Reads pay for every table.** Tables in L0 overlap, so a lookup checks
  each one that may hold the key; bloom filters skip most, but reads are
  still about half as fast with 52 tables. Larger write buffers mean fewer,
  bigger tables.
- **It drops data on purpose.** About 4% of the keys were in the tables
  deleted to stay under 64 MiB. FIFO suits data whose value fades with age
  (logs, metrics, caches), with `ttl_seconds` for an age limit as well.

## Subcompactions

A full `CompactRange` of the 1,000,000-key database left by `fillrandom`
(about 50 MB of tables), with `max_subcompactions` 1, 2 and 4 on 4 vCPUs:

| `max_subcompactions` | full compaction | speedup |
|---:|---:|---:|
| 1 | 1.15 s | 1.0x |
| 2 | 0.79 s | 1.45x |
| 4 | 0.62 s | 1.85x |

```sh
./build-release/db_bench --num=1000000 --benchmarks=fillrandom,compact --max_subcompactions=4
```

A compaction is split at table boundaries into key ranges of about equal input
size, each merged on its own thread into its own output tables. The output is
the same as one compaction's (the equivalence test checks scans, gets,
snapshot reads and reopen). The gain is below linear because the pieces share
the disk and the last piece to finish sets the time.

## Blob files (key-value separation)

200,000 random writes of 4 KiB values (`fillrandom`), 200,000 overwrites, then
50,000 random reads and a full scan. 16 MiB write buffer; blob files hold values
of 1 KiB and more, uncompressed (the tables use Snappy).

| | `fillrandom` ops/s | write amp | `overwrite` ops/s | write amp | stalls (overwrite) | on disk after | `readrandom` ops/s | `readseq` ops/s |
|---|---:|---:|---:|---:|---:|---|---:|---:|
| values in tables | 25,000 | 1.95 | 19,500 | 2.46 | 11.5 s | 412 MB of tables | 118,000 | 80,000 |
| blob files | 41,200 | 0.79 | 29,700 | 1.09 | 4.8 s | 2 MB of tables + 567 MB of blob files | 122,600 | 101,700 |

```sh
./build-release/db_bench --num=200000 --value_size=4096 --reads=50000 --write_buffer_size=16777216 \
  --benchmarks=fillrandom,overwrite,readrandom,readseq --enable_blob_files=true --min_blob_size=1024
```

- **Compaction moves pointers.** With the values in blob files the tables are
  2 MB instead of 412 MB, so compactions rewrite almost nothing: write
  amplification drops from 2.5x to 1.1x (what remains is relocation, the
  garbage collection that moves live values out of the oldest blob files),
  and writes run 50-65% faster with less than half the stall time.
- **Reads don't lose.** A read of a separated value costs one more positioned
  read, but the tiny tables stay in the block cache (97% hits against 1%), so
  point reads are as fast and scans faster.
- **Space is the price.** Overwritten values stay in their blob file until
  relocation empties it, and these blob files are uncompressed: 567 MB against
  412 MB. `blob.compression` and a larger `gc_age_cutoff` trade CPU and write
  amplification for space.

## Blob garbage collection: by age, by garbage ratio, or not at all

Same 200,000 writes of 4 KiB values then 200,000 overwrites, values of 1 KiB
and more in blob files, measured after `overwrite`. Garbage collection by
age (`gc_age_cutoff`) relocates the oldest blob files whatever they hold;
by garbage ratio (`gc_force_threshold`) compacts only the tables of blob
files that are at least that much garbage.

| settings | `overwrite` ops/s | write amp | stalls | blob files on disk |
|---|---:|---:|---:|---:|
| no GC (`gc_age_cutoff=0`) | 63,400 | 0.02 | 0.2 s | 833 MB |
| ratio 0.5 (`gc_age_cutoff=0`, `gc_force_threshold=0.5`) | 50,600 | 0.39 | 0.7 s | 686 MB |
| age, the default (`gc_age_cutoff=0.25`) | 29,300 | 1.09 | 4.9 s | 595 MB |
| ratio 0.25 (`gc_age_cutoff=0`, `gc_force_threshold=0.25`) | 21,900 | 1.36 | 6.6 s | 603 MB |
| age and ratio 0.5 | 29,800 | 1.04 | 4.8 s | 654 MB |

```sh
./build-release/db_bench --num=200000 --value_size=4096 --write_buffer_size=16777216 \
  --enable_blob_files=true --min_blob_size=1024 --benchmarks=fillrandom,overwrite \
  --blob_gc_age_cutoff=0 --blob_gc_force_threshold=0.5
```

- **Ratio-based GC buys most of the space for a third of the work.** At 0.5
  it reclaims 147 MB (age-based GC: 238 MB) of what no GC leaves behind, at write
  amplification 0.39, against 1.09 for age-based GC, and overwrites run 1.7x
  faster. It works only on files known to be at least half garbage, so
  each byte it rewrites frees at least another.
- **Age-based GC is tighter on space but less selective.** It also rewrites
  old files that are still mostly live. A lower ratio (0.25) reaches the
  same space as age-based GC, at a little more write amplification.
- **Combining them is not additive here.** With the age cutoff on, ratio GC
  rarely finds files past 0.5: relocation has already emptied them. Pick
  one: `gc_force_threshold` alone when write amplification matters,
  `gc_age_cutoff` alone when space does.

## Ribbon against Bloom filters

1,000,000 random writes of 100-byte values, a full compaction, then 300,000
random reads of existing keys (`readrandom`) and of absent keys that sort
between them (`readmissing`), with a 64 MiB block cache. The filter
builders alone, on 100,000 keys:

| bits per key setting | filter | bits per key used | false positives | build time |
|---:|---|---:|---:|---:|
| 6 | Bloom | 6.00 | 5.6% | 1.3 ms |
| 6 | ribbon | 4.26 | 6.2% | 10.8 ms |
| 10 | Bloom | 10.00 | 0.81% | 1.7 ms |
| 10 | ribbon | 7.45 | 0.77% | 12.3 ms |
| 14 | Bloom | 14.00 | 0.091% | 2.5 ms |
| 14 | ribbon | 10.64 | 0.100% | 14.7 ms |

In the database:

| filter | `fillrandom` ops/s | `readrandom` ops/s | `readmissing` ops/s | database on disk |
|---|---:|---:|---:|---:|
| Bloom | 260,300 | 307,400 | 2,699,500 | 44.99 MB |
| ribbon | 247,200 | 359,200 | 2,721,300 | 44.79 MB |

- **The same false positives in 25-29% fewer bits.** That space is memory
  as well as disk: every open table keeps its filter in memory.
- **Builds cost more, reads don't.** Building a ribbon filter is about 7x
  the CPU of a Bloom filter (still around 0.1 µs per key), so fills run
  5% slower; a query reads `r` 64-bit words with one popcount each, about
  as fast as Bloom's probes. The `readrandom` gap is within run-to-run
  noise.

## FIFO with and without merging

500,000 random writes of 100-byte values into a FIFO column family with a
256 KiB write buffer (no size limit reached), then 100,000 random reads of
present and of absent keys.

| `fifo.allow_compaction` | tables after the fill | write amp | `readrandom` ops/s | `readmissing` ops/s |
|---|---:|---:|---:|---:|
| false | 453 | 0 | 20,200 | 13,700 |
| true | 14 | 1.46 | 114,600 | 388,400 |

A read in a FIFO family checks every table whose key range covers the key,
and random keys make every range cover everything: 453 filter probes (and
about 4 false-positive block reads) per lookup. Merging small tables keeps
that to 14, for 5.7x faster reads of present keys and 28x of absent ones,
at write amplification 1.46.

## Partitioned index and filters

3,000,000 random writes of 100-byte values (134 MB of tables), then
300,000 random reads of existing keys (`readrandom`) and of absent keys
(`readmissing`), each at two block cache sizes. `--index_partition_size=4096`
against the default single index block:

| index | pinned by open tables | `readrandom`, 8 MiB cache | `readrandom`, 64 MiB cache | `readmissing`, 8 MiB | `readmissing`, 64 MiB |
|---|---:|---:|---:|---:|---:|
| one block | 4,320 KB | 123,400 ops/s | 127,900 ops/s | 1,294,400 ops/s | 1,299,700 ops/s |
| partitioned | 22 KB | 91,900 ops/s | 113,600 ops/s | 506,400 ops/s | 427,300 ops/s |

("Pinned" is `kv.estimate-table-readers-mem`: index and filter bytes held
for as long as the tables are open.)

- **200x less memory per open table.** The whole index and filter, about
  3% of the data here, against a top-level index of one entry per 4 KB of
  index. At 1 TB of tables that is the difference between ~32 GB that must
  stay in memory and ~160 MB.
- **Point reads pay a block cache lookup per table probed.** A read of a
  present key goes 8-28% slower (less with a larger cache, since
  partitions then stay cached). A read of an absent key, which probes
  every level's filter, goes about 2.5-3x slower: each probe is now a
  top-level index seek plus a cache lookup instead of a probe of a filter
  already in memory. So partition when the metadata doesn't fit in memory
  next to the cache you want; keep one index block when it does.

## Two-phase commit

`TransactionDB` transactions that write two keys, with and without
`SetName` + `Prepare` before `Commit` (a throwaway program, not db_bench):

| `sync` | plain commit | prepare + commit |
|---|---:|---:|
| false | 3.0 µs | 4.3 µs |
| true | 77.8 µs | 101.2 µs |

A prepare appends one more WAL record (with the batch) and a commit of a
prepared transaction appends a commit record; with `sync` both are synced.
On this VM's disk the second sync costs less than the first, so the
overhead is 1.3x rather than 2x.

## DeleteFilesInRange

The 134 MB database above; delete the lower half of the key space
(1,500,000 keys), then `CompactRange` over it:

| call | right after the call | after `CompactRange` | total time |
|---|---:|---:|---:|
| `DeleteRange` | 134 MB (0 ms) | 66 MB | 0.90 s |
| `DeleteFilesInRange` | 69 MB (4 ms) | 66 MB | 0.36 s |

33 tables (65 MB) are dropped in one manifest edit; the compaction
afterwards only has the tables at the range's edges left to rewrite.

## High-priority cache space for partitions

The partitioned 3,000,000-key database from above (4.3 MB of index and
filter partitions) with a 4 MiB block cache, so partitions and data blocks
compete for it. Two rounds of 300,000 `readrandom` and `readmissing` each,
with `--cache_high_priority_ratio` 0 (a plain LRU) and 0.5 (the default):

| ratio | `readrandom` ops/s | `readmissing` ops/s |
|---:|---:|---:|
| 0 | 58,800 / 64,300 | 575,900 / 550,300 |
| 0.5 | 69,200 / 67,600 | within run-to-run noise of ratio 0 |

- **Reads of present keys go 5-15% faster** once data blocks can't evict
  the partitions every lookup needs.
- **Lookups of absent keys don't change.** They touch only filter
  partitions, which a plain LRU already keeps (they are the hottest
  blocks), so the remaining gap to an unpartitioned table (see above) is
  the cost of a cache lookup per probe, not of cache misses. Pinning level
  0's partitions in memory, the other way to close it, would not help
  either for the same reason, so it was left out.

## WAL compression

`fillrandom` of 16-byte keys, one key per write, values that compress to
about 50%:

| values | `wal_compression` | ops/s | WAL written |
|---|---|---:|---:|
| 1,000,000 × 100 bytes | none | 228,500 | 134.5 MB |
| | snappy | 224,900 | 97.0 MB (-28%) |
| | zstd | 117,300 | 101.9 MB (-24%) |
| 200,000 × 1,000 bytes | none | 76,400 | 198.6 MB |
| | snappy | 69,700 | 120.2 MB (-40%) |
| | zstd | 56,300 | 109.4 MB (-45%) |

Each record is compressed on its own on the write path (the writer keeps
one zstd context, without which zstd ran at 41,600 ops/s). Snappy is
nearly free and gets most of the saving; zstd squeezes a little more out
of large records at a real CPU cost. With small records the 6-byte record
header and the codec's own framing eat into the gain.

## Dynamic level sizing

`fillrandom` then `overwrite` of 3,000,000 keys with 100-byte values,
uncompressed, 4 MiB write buffer, default level budgets (10 MiB base,
multiplier 10):

| `--dynamic_level_bytes` | phase | ops/s | levels (files) | tables on disk | write amp |
|---|---|---:|---|---:|---:|
| false | fillrandom | 188,700 | L1 5, L2 55, L3 69 | 248.9 MB | 6.74 |
| | overwrite | 165,000 | L0 3, L1 4, L2 52, L3 105 | 328.3 MB | 7.71 |
| true | fillrandom | 221,000 | L4 1, L5 9, L6 110 | 224.9 MB | 7.12 |
| | overwrite | 189,100 | L4 1, L5 11, L6 107 | 240.3 MB | 7.94 |

The live data is about 230 MB. With static budgets, level 2 (budget
100 MiB) holds about as much as the last level, and every key overwritten
since that data moved down is stored twice: the database ends 40% larger
than its data. Sized from the bottom up, 90% of the data is in the last
level and the overhead is about 4%. Writes were 15% faster too, mostly from
fewer write stalls (level 0 compacts into a small base level instead of a
level 1 that overlaps everything). Write amplification is about the same.

When the data fits under one static level budget (a 1,200,000-key run,
90 MB), both settings end with the same shape and size: static budgets
only go wrong once the last level is small next to the one above it.

## Readahead

`readseq` over the 2,000,000-key database (snappy, 4 KiB blocks, 8 MiB
block cache), two runs each. "Cold" runs first evicted the table files from
the page cache with `posix_fadvise(POSIX_FADV_DONTNEED)`:

| setting | warm page cache, ops/s | cold, ops/s |
|---|---:|---:|
| `--max_auto_readahead_size=0` (off) | 2,767,000 / 2,859,000 | 2,252,000 / 2,110,000 |
| automatic (default, up to 256 KiB) | 2,787,000 / 2,886,000 | 2,049,000 / 2,213,000 |
| `--readahead_size=1048576` | 2,761,000 / 2,820,000 | 2,444,000 / 2,490,000 |

A whole-database `compact` from a cold page cache took 1.58-1.66 s with
automatic readahead and 1.58-1.93 s with `--compaction_readahead_size=1048576`.

- **The reads go away:** a scan of one table reads the file about 15 times
  instead of once per block (~800 times in the unit test).
- **Little gets faster on this machine.** The kernel already reads ahead
  of sequential `pread`s, so the saved system calls hardly show; only a
  fixed 1 MiB readahead on cold files gained 10-15%. The option is for
  storage where every read is a round trip (network block devices, some
  cloud volumes), which is why compaction readahead defaults to automatic
  rather than a fixed size: a fixed buffer per input table costs memory for
  no gain on local disks.

## Compression per level and zstd dictionaries

`fillrandom` then `readrandom` of 1,000,000 keys with 150-byte JSON-like
records (`--value_kind=json`: the same field names and formats in every
record, varying values), dynamic level sizing on, 4 KiB blocks. Size is the
whole database directory afterwards.

| codecs | fillrandom ops/s | readrandom ops/s | size |
|---|---:|---:|---:|
| Snappy | 231,600 | 129,600 | 48.4 MB |
| zstd | 177,800 | 118,600 | 33.6 MB |
| Snappy, zstd in the last level | 202,900 | 119,200 | 34.2 MB |
| zstd + 16 KiB dictionary | 184,700 | 119,600 | 27.7 MB |
| Snappy, zstd + 16 KiB dictionary in the last level | 172,600 | 120,900 | 28.5 MB |

- **The last level is where compression pays.** With dynamic level sizing
  about 90% of the data sits there, so zstd at the bottom gets almost all
  of zstd's saving, while flushes and the upper levels, which rewrite data
  most often, stay on the cheaper codec: 14% faster writes than zstd
  everywhere for 2% more space.
- **Dictionaries suit small, similar values.** A 4 KiB block holds ~25 of
  these records, too few for zstd to learn their shared structure; a
  dictionary trained on the table's first 160 KiB carries it into every
  block, cutting another 18%. On random values the gain was 4% (55.3 MB
  against 57.5 MB) while writes slowed by 25%, so leave it off for data
  that doesn't repeat. Training on more than 10x the dictionary size
  compressed no better and slowed writes (1.6 MB of samples: 84,000
  writes/s instead of 139,000). Each open table also pins its dictionary
  (here 1.9 MB of table-reader memory instead of 1.7 MB).
- **zstd used to be slower than it had to be.** Before this change every
  block created and freed a zstd context. Keeping one per table builder
  and one per reading thread took zstd `readrandom` from 54,700 to 111,800
  ops/s and `fillrandom` from 101,800 to 139,700 (same workload, static
  levels).

Whole-file checksums (`--file_checksums`) made no measurable difference to
`fillrandom` (209,900-227,000 ops/s against 212,100-212,900 without, two
runs each), since the CRC32C is computed over bytes already in memory.
`kv_tool verify` of the resulting 70 MB took 0.30 s instead of 0.27 s, from
the page cache: one extra pass over each file.

## Compaction priority

`fillrandom` then `overwrite` of 2,000,000 keys with 100-byte values,
uncompressed, default level budgets. Compaction bytes for `overwrite` are
the running total since the start of `fillrandom`:

| levels | `--compaction_pri` | phase | ops/s | compaction MB written | write amp | tables |
|---|---|---|---:|---:|---:|---:|
| static | `round_robin` | fillrandom | 212,400 | 1,404 | 6.35 | 149.7 MB |
| | | overwrite | 191,000 | 3,042 | 6.88 | 217.3 MB |
| static | `min_overlapping_ratio` | fillrandom | 246,700 | 1,047 | 4.73 | 156.7 MB |
| | | overwrite | 206,700 | 2,385 | 5.39 | 235.2 MB |
| dynamic | `round_robin` | fillrandom | 246,500 | 1,344 | 6.07 | 150.5 MB |
| | | overwrite | 219,400 | 3,091 | 6.99 | 157.3 MB |
| dynamic | `min_overlapping_ratio` | fillrandom | 267,800 | 1,183 | 5.35 | 150.9 MB |
| | | overwrite | 249,000 | 2,720 | 6.15 | 156.2 MB |

Round robin walks through a level's key space whatever each step costs;
some of its picks overlap ten tables below, others one. Taking the table
with the least overlap per byte moves the same data down with 12-25% less
rewriting, and the time saved shows up as fewer write stalls. With static
budgets the database ended 8% larger: a table that overlaps a lot waits
longer for its turn, and so do the overwritten versions in it. With dynamic
level sizing, where 90% of the data is in the last level anyway, the size
was the same.

## SingleDelete on a queue

`queue`: 300,000 pushes of 100-byte values under increasing keys. Each push
pops the key pushed 10,000 earlier, and every 64 pushes a fresh iterator
looks for the head. `--queue_background=2000000` first writes 2,000,000
other rows on both sides of the queue's key range and compacts them, so
every level below holds a table whose key range spans the queue:

| pops with | ops/s | head lookup |
|---|---:|---:|
| `Delete` | 4,370 | 12.6 ms |
| `SingleDelete` | 12,000 | 3.2 ms |

A Delete may only disappear once no level below can hold its key. Key
ranges are all a compaction can check, and here every level below seems to
hold the key, so the tombstones of popped entries pile up in the upper
levels and every head lookup steps over them. A SingleDelete disappears
together with its put in the first compaction that sees both. The remaining
3.2 ms are the tombstones still in the memtable and level 0, which are the
same either way. With no other data in the database (no
`--queue_background`), both took 3.2-3.4 ms, because Deletes are also
dropped once nothing lies below them.

### Deletion-triggered compaction

The same queue with plain `Delete`, without and with
`--deletion_trigger_ratio=0.5`:

| pops with | ops/s | head lookup | compaction MB written |
|---|---:|---:|---:|
| `Delete` | 3,990 | 13.9 ms | 580 |
| `Delete`, deletion-triggered compaction | 11,350 | 3.4 ms | 601 |
| `SingleDelete` (above) | 12,000 | 3.2 ms | 567 |

Tables that are mostly tombstones are compacted down even though no level
is over budget, until the tombstones reach the level where nothing lies
below them and are dropped. That costs rewriting the overlapping tables on
the way (4% more compaction writes here) but gets nearly all of
SingleDelete's gain for ordinary deletes, with no contract to keep.

## Auto-tuned rate limiter

`fillrandom` of 1,500,000 keys (100-byte values, uncompressed):

| limiter | ops/s | writers stalled | rate at the end |
|---|---:|---:|---:|
| none | 229,600 | 2.5 s | - |
| fixed, 20 MB/s | 20,200 | 69.4 s | 20 MB/s |
| auto-tuned, ceiling 200 MB/s | 166,300 | 5.2 s | 195 MB/s |

A fixed rate has to be guessed. At 20 MB/s compaction stays gentle, but it
cannot keep up with these writes, and level 0 stalls writers for over a
minute. The auto-tuned limiter started at half its ceiling and stepped up
four times as compaction kept draining it. Under a light load it walks down
to 1/20 of the ceiling instead (covered by a unit test), so a compaction
burst starts gently and gets only the bandwidth it turns out to need.

## Memtable Bloom filters

`db_bench --memtable_bloom_size_ratio=0.02` against `0` (release build,
100-byte values):

| workload | without | with |
|---|---:|---:|
| 400k keys, all in one 128 MiB memtable: `readmissing` | 3.68 us/op | 0.44 us/op |
| same: `readrandom` (63% found) | 3.20 us/op | 2.93 us/op |
| 1M keys, 64 MiB memtables, mostly in tables: `readrandom` | 10.07 us/op | 8.27 us/op |
| same: `overwrite` | 5.41 us/op | 4.93 us/op |

A lookup searches every memtable (the active one and those waiting to be
flushed) before the tables, and a skiplist search of a key it doesn't hold
costs about as much as one that finds it: some 20 dependent cache misses
in a big memtable. The filter answers most of those with one cache line
(it is blocked: all six probes of a key fall in one 64-byte block). Writes
pay one hash and six atomic ORs per key, which didn't show (`overwrite` was
within noise, here slightly faster). Iterators can't use it: a scan has to
merge every memtable anyway.

## Row cache

1M keys after a full compaction (release build, 100-byte values), 1M
`readhot` reads over a fixed random 1% of them:

| setup | us/op |
|---|---:|
| 8 MiB block cache | 5.71 |
| 72 MiB block cache (every block cached) | 1.33 |
| 8 MiB block cache + 64 MiB row cache | 0.58 |
| `readrandom` over all keys, 8 MiB block cache | 6.45 |
| same + 64 MiB row cache (mostly misses) | 6.58 |

Even with every block in memory, a lookup still probes the table's filter,
binary-searches the index and the block, and copies the value out of it;
a row cache hit is one hash lookup. Over uniformly random keys that don't
fit, it costs about 2% (the misses fill it and push each other out).

## Data block hash index

Same data, 256 MiB block cache (all cached), `readrandom`, warm runs:

| block size | without | with |
|---|---:|---:|
| 4 KiB | 1.87, 1.87 us/op | 1.81, 1.78 us/op |
| 16 KiB | 1.62 us/op | 1.59 us/op |

Tables grew by 2%. The index saves the binary search over a block's
restart points, which is a small part of a lookup once the block is
cached; the filter already answers most missing keys before any block is
read (`readmissing` did not change). The gain is real but small here.

## MultiGet block reuse

1M sequential keys, compacted, 256 MiB block cache (all cached), batches of
100 keys, warm runs:

| batch | without reuse | with reuse |
|---|---:|---:|
| `multireadclustered` (100 consecutive keys) | 1.12 us/key | 0.87 us/key |
| `multireadrandom` (100 random keys) | 3.05 us/key | 3.12 us/key (noise) |

MultiGet already looked keys up in sorted order; now each table remembers
the data block the previous key landed in and the block's index key, and a
key at or below that index key is searched in the same block, without the
index seek and the block cache lookup. Random keys rarely share a block, so
they gain nothing (and pay a small hash map per call).

## Compressed secondary cache

1M random keys (db_bench `fillrandom`, compacted, 43 MB of snappy tables),
1M uniform random reads, warm; the table files stay in the OS page cache,
so a block cache miss costs a pread from memory, a checksum and a snappy
decompression.

| block cache + secondary | hits (block cache + secondary) | us/read |
|---|---|---:|
| 1 MiB + none | 1% | 6.54 |
| 32 MiB + none | 46% | 4.99 |
| 32 MiB + 32 MiB | 46% + 43% | 4.54 |
| 64 MiB + none | 93% | 2.41 |
| 48 MiB + 16 MiB | 70% + 21% | 4.04 |
| 16 MiB + 16 MiB | 23% + 30% | 6.85 |

Added on top of a block cache, the second tier helps (-9%). But a secondary
hit costs about what a read from the page cache does (a decompression and a
block cache insert), so splitting a fixed budget between the tiers loses
here: 64 MiB of plain cache holds almost every block, and beats every split.
The tier is for setups where a miss really goes to the device. The first
version erased blocks from the tier on a hit and compressed them again on
the next eviction (32 + 32: 5.0 us); keeping the compressed copy made it
4.5 us.

## Compaction limits

db_bench `fillrandom`, 3M keys, 4 MiB write buffer, 2 MiB target file
size, defaults otherwise; each row one run.

| outputs cut at the level below (`max_grandparent_overlap_bytes`) | write amp | us/insert |
|---|---:|---:|
| off (`UINT64_MAX`) | 4.24, 4.59, 4.58, 4.65 | 5.27-5.79 |
| on (default, 20 MiB) | 3.89, 3.98, 3.97, 3.94 | 4.98-5.22 |

Without the cut, a level 1 output can span most of level 2, and its next
compaction rewrites all of it. Refusing a trivial move that would overlap
more than the limit matters too: such a table is rewritten (and cut) once
instead of moving down and dragging the whole range along later.

`max_compaction_bytes` (level 0 picks; the oldest tables that fit):

| cap | level 0 compactions | largest | write amp | us/insert |
|---|---:|---:|---:|---:|
| none | 25 | 19.6 MiB | 4.08 | 5.23 |
| default (50 MiB) | 25 | 19.6 MiB | 3.97 | 5.12 |
| 16 MiB | 33 | 15.9 MiB | 4.35 | 5.64 |
| 8 MiB | 163 | 18.7 MiB | 9.63 | 14.65 |

The default never triggers here: with the cuts above, level 0 compactions
stay small. A cap below what level 0 tables plus their overlaps normally
take bounds the largest compaction (16 MiB) at some write amplification;
far below it, level 0 goes in pieces that each rewrite level 1 (8 MiB: 2.4x
the write amplification), and a single oldest table with its overlaps can
still exceed the cap.


## Custom key order

db_bench `fillrandom,readrandom,seekrandom,readseq`, 400K keys, defaults
otherwise, release builds; microseconds per op, three runs each for main
before the comparator and the branch with it, alternating.

| build | fillrandom | readrandom | seekrandom | readseq |
|---|---:|---:|---:|---:|
| before (bytewise compare built in) | 2.55-2.63 | 6.24-6.48 | 11.18-11.60 | 0.355-0.368 |
| after, bytewise (default) | 2.44-2.52 | 6.16-6.33 | 11.08-11.36 | 0.359-0.399 |
| after, `--comparator=reverse` (two runs) | 2.50-2.57 | 6.12-6.24 | 11.01-11.08 | 0.362-0.363 |

No cost for the default: every key comparison checks `IsBytewise()` (a
plain bool) and compares inline, so the virtual call happens only for
other orders. The reverse order costs about 3% on `readseq`, the most
comparison-bound benchmark, and nothing measurable elsewhere.

## User-defined timestamps

A small release program, 400K random 100-byte puts, then 400K random gets
and a full scan after a compaction; µs per operation, two runs agreed within
3%.

| database | put | get | get at an old timestamp | scan, per key |
|---|---:|---:|---:|---:|
| no timestamps | 2.33-2.36 | 5.86-5.91 | | 0.31-0.32 |
| timestamps, one version per key | 2.53-2.55 | 6.96-6.98 | 6.93-6.97 | 0.57-0.62 |
| timestamps, four versions per key (100K keys) | 2.59-2.61 | 10.16-10.26 | 10.16-10.18 | 1.40 |

Timestamps cost 8% on writes and 18% on point reads: every comparison goes
through the comparator's virtual call, and a lookup key is built per read.
Scans pay most (about 2x), since each entry's key is rebuilt without its
timestamp and older versions are stepped over. Reading the past costs the
same as reading the present. Databases without timestamps run as before
(db_bench fillrandom, readrandom, seekrandom and readseq within noise of the
previous release).

### Timestamped transactions and range deletes

Same kind of release program, 100K keys: an optimistic transaction of two
`GetForUpdate` and two `Put`, and point reads after 2000 ten-key range
deletes were flushed; µs per operation, two runs agreed within 1%.

| database | transaction | get over range tombstones |
|---|---:|---:|
| no timestamps | 20.4-20.5 | 5.52-5.55 |
| timestamps | 27.3-27.4 | 8.16-8.23 |

A timestamped transaction pays 34% more: its commit check looks each
tracked key up twice (the newest version at all, and the newest at or
before the read timestamp) to find versions written after the read time.
Reads over range tombstones pay 48% more than without timestamps (18% of
that is the timestamp cost of any read): each tombstone's timestamp is
checked against the read time. db_bench without timestamps stays within
noise of the previous release.
