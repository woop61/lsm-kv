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
