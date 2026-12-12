# Spark Performance Lab

Seven Spark tuning questions that come up on every data engineering team, each answered with a **measured
experiment** instead of a rule of thumb:

| # | Experiment | Compares |
|---|---|---|
| 1 | Skewed join | No AQE · AQE skew-join splitting · manual salting |
| 2 | Broadcast join | Sort-merge join vs broadcast hash join |
| 3 | File layout | CSV vs Parquet vs Parquet partitioned by month |
| 4 | Small files | 2,000 small files vs 8 compacted files |
| 5 | UDFs | Python UDF vs pandas UDF vs built-in expressions |
| 6 | Shuffle partitions | 200 fixed vs AQE coalescing vs 8 hand-tuned |
| 7 | Caching | Recompute vs cache, for a cheap and an expensive intermediate result |

The data is synthetic claim lines generated inside Spark (`src/sparklab/data.py`). 30% of lines belong to one
provider, the way a large hospital system dominates a regional claims book.

## How each experiment is measured

- Every variant gets one warm-up run, then the timed runs. The median is reported.
- Wall time is measured around an action that runs the whole query (a `noop` write or a small collect).
- After each run, the harness reads **what Spark itself recorded** from the Spark UI REST API, under that run's job
  group:
  - tasks, input bytes, shuffle bytes and spill
  - per-stage task-time and shuffle-bytes quantiles; max/median is the skew ratio
  - the **final physical plan after AQE**, used to confirm what actually happened (`BroadcastHashJoin`,
    `AQEShuffleRead ... skewed`, `PartitionFilters`, `ArrowEvalPython`, `InMemoryTableScan`)

The tests assert those plan and metric properties, never timings, so CI can't flake on a slow runner.

## Findings

Measured on a GitHub Actions `ubuntu-latest` runner (4 vCPU, 15 GB), Spark 3.5.10, Java 17, 10 million claim lines,
median of 3 runs after a warm-up. Full tables are in **[results/RESULTS.md](results/RESULTS.md)**.

| Experiment | Result | Takeaway |
|---|---|---|
| Skewed join | AQE skew handling **2.08 s vs 3.12 s**; the largest task's shuffle input dropped from 66× the median to 1.0× | Turn on AQE skew handling first. **Salting fixed the skew (66× → 4×) but was slower (3.72 s)**, because it shuffled 34% more data. Salting earns its keep only when AQE can't split the partition |
| Broadcast join | **0.80 s vs 2.14 s**, and 76 MB of shuffle avoided | Broadcast small dimensions. With AQE off, Spark won't decide this for you once the auto-broadcast threshold is disabled |
| File layout | CSV 3.04 s · Parquet 0.36 s · partitioned Parquet **0.10 s**; read 513 MB → 30 MB → **2.9 MB** | Columnar format first (8.5×), then partition on the column queries filter by (another 3.6×) |
| Small files | 2,000 files **4.66 s** vs 8 compacted files **0.27 s** (2,002 tasks vs 58) | Per-file and per-task overhead dominates. Compact small files on write |
| UDFs | Python UDF 6.53 s · pandas UDF 2.26 s · built-ins **0.36 s** | Built-in expressions were 18× faster than a row-at-a-time Python UDF. If Python is unavoidable, use a pandas UDF (2.9×) |
| Shuffle partitions | 200 fixed 1.15 s · AQE coalescing 0.93 s · 8 fixed 0.90 s | AQE coalescing gets close to a hand-tuned number without anyone tuning it |
| Caching | Cheap base: cache **2.73 s vs 1.25 s** recompute. Expensive base: cache **8.57 s vs 14.60 s** | Caching isn't free: it materialises every column, while recomputing a Parquet scan reads only what each report needs. Cache when recomputing means a shuffle or sort, and cache only the columns you reuse |

Absolute times depend on the machine. The comparisons and the Spark metrics behind them (bytes read, shuffle
size, task counts, skew ratios, plan nodes) are what carry over.

## Run it

Needs Python 3.11+ and Java 17. On Spark 3.5, pandas UDFs need Arrow, which does not run on Java 21; the harness
detects this and marks that variant as skipped.

```bash
pip install -e ".[dev]"
sparklab run --scale small --repeat 3 --out results   # tiny | small | medium
pytest                                               # every experiment at tiny scale
```

The `benchmark` workflow runs the medium scale on a GitHub-hosted runner and uploads the results.

## Layout

```
src/sparklab/
├── data.py         # synthetic claim lines, providers, payers; scale presets
├── experiments.py  # the seven experiments and their plan checks
├── harness.py      # per-variant Spark settings, warm-up, timed repeats
├── metrics.py      # Spark REST API: stage metrics, skew ratios, final plan, AQE decisions
├── report.py       # results.json -> RESULTS.md + charts
└── cli.py
```

## Tech

Apache Spark 3.5 (PySpark) · Adaptive Query Execution · Parquet · pandas UDFs / Arrow · Spark REST API ·
matplotlib · pytest · GitHub Actions
