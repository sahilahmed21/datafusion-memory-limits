# DataFusion under small memory budgets

Main study on 56.0.0 (`7e7ae72`), then rechecked against `main` at `f906d79` (2026-12-28). WSL2 Ubuntu, 16 logical CPUs, 5.9 GB RAM, cgroup v2 caps through `systemd-run --scope` with swap off. 2 target partitions, `FairSpillPool` unless stated.

Labels: **M** measured here, **S** read in source, **E** estimated from source and not tested. Paths are under `datafusion/`.

## What changes on `main`

Read this first: the sort failure below is **fixed on `main`**. Same harness, same data, cgroup caps and disk spill (M; `results/main/`).

| Case | 56.0.0 | `main` |
|---|---|---|
| Sort, 12M rows, 100 and 300 MB, 2 partitions | fails, 3 of 3 | passes, 3 of 3 |
| Sort, 4M distinct keys, 100 MB | fails | passes |
| Sort, hot-key data, 100 and 300 MB | fails | passes |
| Sort, hot-key data, 16 MB | fails | fails |
| Concurrent sorts, 300 MB (1 run each) | all 6 settings fail | 3 of 6 pass; fair/8, greedy/4 and greedy/8 still fail |
| Hash join | fails | fails |
| Hot-key `string_agg` | fails | fails |
| Kernel cap = pool + 150 MB | OOM-killed or pool error | OOM-killed (`groupby`, `string_agg`, sort), pool error (join) |

I did not bisect. The likely fixes are [#28037](https://github.com/apache/datafusion/pull/28037) (keep sort run batches reserved until the merge takes them) and [#28298](https://github.com/apache/datafusion/pull/28298) (hand sorted runs' memory to the merge, and spill as the merge writes).

Speed: run back to back, 3 times each, the two versions were within noise on `string_agg` (`results/ab.jsonl`). The one-partition sort was about 10% slower on `main`. Times from different sessions on this machine varied by 2x or more with the virtual disk, so do not compare them across result files.

## Answers (56.0.0)

| Question | Answer |
|---|---|
| 1. What bypasses the pool? | Parquet decode, coalescing, projection, probe-side join work, the merge used to read spills, spill buffers, `String` spare capacity. Separately, glibc keeps freed pages, which was the largest part of excess RSS. |
| 2. Where is memory allocated before it is reserved? | At every operator input: join build batch, aggregation state, sort output. Each step is about one batch, except `EmitTo::All`, which can be a whole table. |
| 3. Why does spilling fail? | Sort: making a spill needs merge memory (fixed on `main`). Hash join: it does not spill. `string_agg` with a hot key: the final value must be in memory whole. |
| 4. Minimum to progress? | See the table below. |
| 5. Bounded memory without invasive changes? | A hard bound, no. A large improvement, yes: allocator settings, and partition-to-disk wrappers for aggregation and join. |

## Memory lifecycle

`MemoryConsumer::register` → `MemoryReservation` → `try_grow` (may refuse) or `grow` (never refuses) → `shrink`/drop. The pool never waits and never asks another operator to give memory back (`execution/src/memory_pool/mod.rs`, S).

- **Fair share** (`pool.rs:229-256`, S): a spillable reservation may hold at most `(pool - unspillable) / number_of_spillable_consumers`. Idle consumers count. An unspillable consumer takes whatever is free, first come.
- **Arrow buffers** (`memory_pool/arrow.rs`, S): a claim API exists behind a feature. I found no operator that uses it, so Arrow allocation is invisible unless the operator counts it.
- **Scheduling** (S): one Tokio task per partition; `RepartitionExec` registers a spillable consumer per output partition. No arbitration between queries beyond the pool arithmetic.

| Operator | Path | Reserves | Gaps |
|---|---|---|---|
| Hash aggregation | `aggregates/hash_stream.rs` (partial, then final) | after each batch is aggregated | argument arrays; output materialised before reservation; partial stage ignores a failed `try_resize` (`:489`); `string_agg::size` counts lengths, not capacity (`functions-aggregate/src/string_agg.rs:443`) |
| External sort | `sorts/sort.rs` → `merge.rs`, `builder.rs` | `ExternalSorter` (spillable) and `ExternalSorterMerge` (unspillable) | infallible `grow` past the limit (`sort.rs:589`); spill-read merge uses an unbounded pool (`multi_level_merge.rs:550`) |
| Hash join | `joins/hash_join/exec.rs` | `HashJoinInput` (unspillable), per build batch | batch exists before `try_grow` (`:3101`); no spill branch; probe side unreserved |

### Where heap actually sits (M, `dhat`, at global peak; `results/heap_profiles.txt`)

| Case | Heap | Largest named sites |
|---|---|---|
| `string_agg`, pool 16 MB | 83 MB | Parquet `decode_page` 7.6, string builder 7.6, `coalesce/byte_view.rs` 7.0; 45 MB unattributed |
| `string_agg`, pool 100 MB | 135 MB | string builder 17.9, group key map 22, `string_agg.rs:364` 8.3 |
| Sort, pool 300 MB | 193 MB | Parquet decode 60, string-view compaction 70 |
| Join, pool 100 MB | 168 MB | coalesce 43, Parquet decode 34 |

### Heap is not RSS (M, `string_agg`, 12M rows, pool 100 MB)

| Allocator | Live heap | Peak RSS | Time |
|---|---|---|---|
| glibc default | 139-145 MB | 495-520 MB | 22-23 s |
| `MALLOC_ARENA_MAX=1`, mmap and trim thresholds 128 KB | 136-138 MB | 181-184 MB | 33-35 s |

At pool 16 MB: RSS 251-300 MB default, 139-140 MB tuned, about 1.7x slower.

## Failures and root causes (M, 3 of 3 runs unless stated)

Data: `uniform` 12M rows / 3M keys, `skew` 4M rows with 90% on one key, `distinct` 4M rows. Strings are 24-byte keys and 64-byte values. Every successful run matched the unlimited run's row count and order-independent hash (`string_agg` is compared by length only).

| Experiment | Result | Root cause |
|---|---|---|
| `string_agg` at 16 MB | **Passes** in 35-160 s (8 s unlimited), 1,300+ spills, heap 83 MB | Not a failure. The excess is scan and coalesce buffers plus allocator retention. |
| Sort at 100 and 300 MB | **Fails** in under 1 s | See below. |
| Sort, 1 partition, 100 MB | Passes, 17-22 s | No second sorter competing for the pool. |
| Hash join, 16-300 MB | **Fails** | `HashJoinInput` holds the whole build side; no spill (unlimited peak 1.1 GB). |
| Sort-merge join, 100 MB | Passes, 2.4 s | `prefer_hash_join=false`. Fails at 16 and 50 MB inside its sorts. |
| Hot key `string_agg`, 16-300 MB | **Fails** | 90% of rows form one value. At 100 MB: "a single record batch of 51757089 bytes ... cannot be split". |
| Hot key `count`/`sum` | Passes at 16 MB | State per group is constant. |
| 1/4/8 concurrent group-bys, 300 MB | All pass; 8 queries take 176-180 s against 7 s for one | Slowdown, no hang. |
| 1/4/8 concurrent sorts, 300 MB | Fail, no hang | Errors, not deadlock. At fair/4, 0-1 of 4 queries succeeded. |
| Kernel cap = pool + 150 MB | `groupby`@100, `string_agg`@16 and @100 **OOM-killed** | Staying inside the pool does not keep the process inside its cgroup. |

### The sort failure

Stack of the fatal refusal (pool 300 MB):

```
sorts/sort.rs:389    insert_batch
sorts/sort.rs:1121   reservation refused -> spill what is buffered
sorts/sort.rs:578    merge the buffered sorted batches to produce the spill
sorts/merge.rs:196   read the next batch of one input
sorts/builder.rs:95  try_grow -> refused (ExternalSorterMerge[1] +1.25 MB)
```

The sorter fills the pool, then needs more memory to merge what it holds so it can spill it. The merge has only the 10 MB `sort_spill_reservation_bytes` set aside, its fan-in is the number of buffered batches, and it is unspillable. With two partitions the two merge reservations held 136 MB each and nothing was left.

`max_spill_merge_fan_in` (8, 4, 2) changed nothing, because it limits merging spill *files*, not this in-memory merge. Lowering `sort_spill_reservation_bytes`, smaller batches and disabling string views did not help either. I first guessed spill-file fan-in; the stack shows that was wrong.

## Minimum memory to make progress

| Operator | Observed (M) | Formula (E) |
|---|---|---|
| Hash aggregation, constant state | 16 MB works (skew, small data) | about `partitions x 8 x spill_batch_bytes` |
| Aggregation, `string_agg` | 16 MB works for small groups | at least the largest group's final value |
| External sort | 100 MB works with 1 partition; 300 MB fails with 2 | no reliable floor: depends on buffered batch count |
| Hash join | 1/8 data fails at 100 MB | whole build side + hash table + concatenated copy |
| Sort-merge join | 100 MB works, 50 MB fails | the two sorts' floors |

## Prototypes

No DataFusion source was patched. All three are in `harness/`.

### 1. Reservation before allocation: rejected

Strictest form: the allocator refuses any allocation above N MB (`hardlimit.sh`, `results/hardlimit.txt`).

`string_agg` aborts at 40 and 70 MB and passes at 130 MB; sort (1 partition) aborts at 100 MB and passes at 200 MB; join aborts at 100 MB. Below the real peak the process dies with `memory allocation failed` (exit 134) instead of returning an error. A hard bound would need fallible allocation through Arrow and DataFusion. Not tested: patching individual reservation sites. From the profiles, most untracked heap is outside the operators those patches would touch.

### 2. Partition-to-disk aggregation: works when no single group exceeds the budget

Hash-partition the input into 64 Arrow files, run DataFusion's aggregation on each (`harness/src/proto.rs`). 1/8-scale data (1.5M rows), both files and spill in RAM.

| Case | Stock | Prototype |
|---|---|---|
| `groupby` 16 MB | 1.9 s, heap 27 MB | 1.6 s, heap 29 MB |
| `groupby` 100 MB | 1.0 s | 1.4 s |
| `string_agg` 16 MB | 3.3 s, heap 66 MB, RSS 169 MB | 1.6 s, heap 29 MB, RSS 86 MB |
| `string_agg` 100 MB | 2.2 s | 1.7 s |
| Hot key `string_agg` 16 MB | fails | **fails** |

Cost: one extra full write and read of the input, single-threaded, and about 20-30 MB in the partitioner that the pool does not see.

### 3. Chunked, partitioned hash join: works, inner joins only

Partition both sides, then join the build side of each partition in chunks of `pool/4`. A hot key just makes more chunks.

| Case | Stock hash join | Prototype |
|---|---|---|
| uniform, 16 / 50 / 100 MB | fails all three | 0.6 s, heap 21 MB |
| hot key in build, 16 MB | fails | 0.2 s, heap 11 MB |
| hot key in build, 100 MB | 0.06 s | 0.16 s |

**Large probe side** (M, 1/8 scale: 375k build rows, 1.5M probe rows; `results/joinbig.jsonl`, same on `main`). Each chunk rescans its probe partition, so cost grows with `chunks x probe size`:

| Setting | Chunks | Time | Heap |
|---|---|---|---|
| Stock, unlimited | - | 0.3 s | 135 MB |
| Stock, 16 or 100 MB | - | fails | - |
| Prototype, 64 partitions, 16 MB | 64 | 1.4-2.0 s | 29 MB |
| Prototype, 4 partitions, 16 MB | 32 | 2.2-2.8 s | 43 MB |
| Prototype, 1 partition, 16 MB | 23 | 4.6-5.7 s | **160 MB** |

With one partition the prototype finishes, but its heap is ten times the pool. So it depends on partitioning well; chunking alone does not bound memory. Outer, semi and anti joins would also need matched-row tracking across chunks.

## What would have to change in DataFusion

| Change | Where | Size | Evidence |
|---|---|---|---|
| ~~Make the spill-producing merge fit~~ | `sorts/` | done upstream | sort passes on `main` |
| Grace or hybrid hash join with chunked fallback | `joins/hash_join/`, reusing `SpillManager` | large: dynamic filters and output order need rework | prototype 3 |
| Partition-based aggregation fallback | `aggregates/` | medium | prototype 2 |
| Streaming or chunked large aggregate values | accumulator API | invasive | hot-key failure |
| Document or set allocator limits | deployment | none | RSS table |

**Where to start now:** the hash join is the largest remaining gap. The concurrent-sort failures on `main` are the cheapest to investigate next; I have not traced them.

## Limits of this work

- One machine, synthetic data. Source traces, profiles, allocator tuning and the aggregation prototype were run on 56.0.0 only.
- On `main`, `string_agg`, concurrency and join results are partly 1 run per setting; `string_agg` at 16 MB hit the 300 s harness timeout once in 3 runs.
- Prototypes ran at 1/8 scale only. A full-scale run filled the disk (a bug wrote whole string buffers into every partition) and was abandoned.
- `memory.peak` includes spill page cache, so RSS is the better process figure.
- The tuned allocator was not tested under a tight kernel cap.
- Operator floors marked E are untested.
- Source claims not quoted in the failure traces were not all re-verified; I spot-checked sort, join and `string_agg`.

## Reproduce

See [README.md](README.md). Raw results are in `results/` (56.0.0) and `results/main/`. In `alloc.jsonl`, the `env` field shows which runs used the tuned allocator. In `enforce.jsonl`, 56.0.0 rows marked `crash` with exit 143 are OOM kills; the label was fixed afterwards.
