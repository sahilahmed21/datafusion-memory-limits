# Does a DataFusion memory limit hold?

[![ci](https://github.com/sahilahmed21/datafusion-memory-limits/actions/workflows/ci.yml/badge.svg)](https://github.com/sahilahmed21/datafusion-memory-limits/actions/workflows/ci.yml)

I ran [Apache DataFusion](https://github.com/apache/datafusion) queries under small memory pools and real cgroup caps, traced each failure to source, and prototyped two ways around them. Full write-up: **[REPORT.md](REPORT.md)**.

## Findings

| Finding | 56.0.0 | `main` (2026-12-28) |
|---|---|---|
| `ORDER BY` over 12M rows with a 300 MB pool | fails | **fixed** |
| Hash join whose build side exceeds the pool | fails (no spill) | still fails |
| `string_agg` where 90% of rows share a key | fails | still fails |
| Staying inside the pool keeps the process inside its cgroup | no | no |

On 56.0.0, much of the excess process memory was glibc keeping freed pages: allocator settings took one query from about 500 MB to 182 MB resident, about 1.5x slower.

Every successful run returned the same row count and order-independent hash as the unlimited run (`string_agg` values are compared by length only). `python3 check.py` rechecks the committed results, and CI runs it.

## Prototypes

Both are wrappers around DataFusion, not patches to it, and were run at 1/8 scale.

- **Partition-to-disk aggregation:** works at 16 MB unless a single group is larger than the budget.
- **Chunked, partitioned hash join:** works at 16 MB where the stock join fails. Inner joins only, and it needs enough partitions: with one partition its heap reached 160 MB.

A third idea, refusing allocations at the allocator, was rejected: the process aborts instead of returning an error.

## Run it

Linux or WSL2 with cgroup v2, a systemd user session, Rust and Python 3. The full-scale runs spill several GB to disk.

```bash
bash build.sh                          # 56.0.0 harness, heap-profiling variant, data sets
python3 run.py reference 1             # unlimited-memory answers
python3 run.py sort 3                  # also: stragg join skew concurrency enforce alloc sortfix
bash hardlimit.sh

bash build.sh f906d79668792631793e53a1255e3a73b6d7a1a9   # same harness against main
DFMEM_BIN=~/dfmem/dfmem-main DFMEM_OUT=main python3 run.py sort 3
python3 compare.py                     # speed of both, interleaved

# prototypes, on a 1/8-scale copy of the data
mkdir -p /tmp/small/uniform /tmp/small/skew /tmp/small/distinct
~/dfmem/dfmem gen /tmp/small/uniform uniform 1500000
~/dfmem/dfmem gen /tmp/small/skew skew 500000
~/dfmem/dfmem gen /tmp/small/distinct distinct 500000
DFMEM_DATA=/tmp/small python3 run.py small_ref 1 && DFMEM_DATA=/tmp/small python3 run.py small 3

# stack of every refused reservation
DFMEM_BT=1 ~/dfmem/dfmem run ~/dfmem/data/uniform sort 300
```

## Layout

| Path | Contents |
|---|---|
| `harness/` | `dfmem`: data generator, instrumented query runner, the two prototypes |
| `run.py` | experiment matrix, each run in its own capped cgroup |
| `results/` | raw results, heap profiles (56.0.0); `results/main/` for the recheck |
| `check.py` | correctness check over the results |

MIT licensed.
