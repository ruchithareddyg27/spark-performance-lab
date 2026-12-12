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

## Results

See **[results/RESULTS.md](results/RESULTS.md)**.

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
