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
