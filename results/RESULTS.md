# Results

Measured on GitHub Actions ubuntu-latest, 4 vCPU, 15 GB RAM · Spark 3.5.10 · Java 17.0.21.1 · Python 3.12.16 · scale `medium` (10,000,000 claim lines) · median of 3 runs after a warm-up.

## Skewed join

30% of claim lines belong to one provider. How do the options for a skewed sort-merge join compare?

| Variant | Median time | Speed-up | Tasks | Shuffle MB | Input MB | Skew: task time max/median | Skew: task bytes max/median | aqe split skewed partitions |
|---|---|---|---|---|---|---|---|---|
| AQE off (baseline) | 3.12 s | 1.0x | 410 | 93.1 | 40.0 | 44.4 | 66.2 | no |
| AQE skew-join handling | 2.08 s | 1.5x | 19 | 93.0 | 40.0 | 1.2 | 1.0 | yes |
| Salting x16 (AQE off) | 3.72 s | 0.8x | 410 | 124.3 | 39.9 | 4.8 | 4.2 | no |

![Skewed join](charts/skew_join.png)

## Broadcast vs sort-merge join

Joining 6 payers onto every claim line: shuffle both sides, or ship the small table to every task?

| Variant | Median time | Speed-up | Tasks | Shuffle MB | Input MB | Skew: task time max/median | Skew: task bytes max/median | sort merge join | broadcast hash join |
|---|---|---|---|---|---|---|---|---|---|
| Sort-merge join | 2.14 s | 1.0x | 409 | 76.0 | 24.2 | 291.5 | – | yes | no |
| Broadcast hash join | 0.80 s | 2.7x | 209 | 0.0 | 24.2 | – | – | no | yes |

![Broadcast vs sort-merge join](charts/broadcast_join.png)

## File format and partitioning

One month, one payer: how much data does Spark have to read under each storage layout?

| Variant | Median time | Speed-up | Tasks | Shuffle MB | Input MB | Skew: task time max/median | Skew: task bytes max/median | files read | partition filters | pushed filters |
|---|---|---|---|---|---|---|---|---|---|---|
| CSV | 3.04 s | 1.0x | 6 | 0.0 | 512.7 | – | 1.0 | 4 | no | yes |
| Parquet | 0.36 s | 8.5x | 6 | 0.0 | 29.6 | – | 1.0 | 4 | no | yes |
| Parquet partitioned by month | 0.10 s | 29.0x | 6 | 0.0 | 2.9 | – | 1.0 | 4 | yes | yes |

![File format and partitioning](charts/file_layout.png)

## Small files

The same data as thousands of small files vs a handful of compacted ones.

| Variant | Median time | Speed-up | Tasks | Shuffle MB | Input MB | Skew: task time max/median | Skew: task bytes max/median | files read |
|---|---|---|---|---|---|---|---|---|
| Many small files | 4.66 s | 1.0x | 2,002 | 0.8 | 168.2 | 1.0 | 1.0 | 2,000 |
| Compacted (8 files) | 0.27 s | 17.4x | 58 | 0.0 | 25.3 | 1.0 | 1.0 | 8 |

![Small files](charts/small_files.png)

## Python UDF vs pandas UDF vs built-in functions

Classifying every line by allowed/billed ratio: where should the logic run?

| Variant | Median time | Speed-up | Tasks | Shuffle MB | Input MB | Skew: task time max/median | Skew: task bytes max/median | python eval | arrow eval |
|---|---|---|---|---|---|---|---|---|---|
| Python UDF (row at a time) | 6.53 s | 1.0x | 6 | 0.0 | 42.1 | 1.0 | 1.0 | yes | no |
| pandas UDF (Arrow batches) | 2.26 s | 2.9x | 6 | 0.0 | 42.1 | 1.0 | 1.0 | no | yes |
| Built-in expressions | 0.36 s | 17.9x | 6 | 0.0 | 42.1 | 1.0 | 1.0 | no | no |

![Python UDF vs pandas UDF vs built-in functions](charts/udf.png)

## Shuffle partition count

Aggregating per member: the default 200 shuffle partitions, AQE coalescing, or a hand-tuned number?

| Variant | Median time | Speed-up | Tasks | Shuffle MB | Input MB | Skew: task time max/median | Skew: task bytes max/median | coalesced by aqe |
|---|---|---|---|---|---|---|---|---|
| 200 partitions (AQE off) | 1.15 s | 1.0x | 205 | 20.0 | 65.8 | 5.0 | 1.1 | no |
| 200 + AQE coalescing | 0.93 s | 1.2x | 9 | 20.0 | 65.8 | 1.2 | 1.0 | yes |
| 8 partitions (AQE off) | 0.90 s | 1.3x | 13 | 19.8 | 65.8 | 1.0 | 1.0 | no |

![Shuffle partition count](charts/shuffle_partitions.png)

## Caching a reused DataFrame

Three reports from the same intermediate result: when does caching it pay off?

| Variant | Median time | Speed-up | Tasks | Shuffle MB | Input MB | Skew: task time max/median | Skew: task bytes max/median | in memory scan |
|---|---|---|---|---|---|---|---|---|
| Cheap base: recompute 3x | 1.25 s | 1.0x | 29 | 0.0 | 132.5 | 1.0 | 1.0 | no |
| Cheap base: cache, reuse 3x | 2.73 s | 0.5x | 25 | 0.0 | 557.2 | 1.0 | 1.0 | yes |
| Expensive base: recompute 3x | 14.60 s | 1.0x | 29 | 413.3 | 230.2 | 1.0 | 1.0 | no |
| Expensive base: cache, reuse 3x | 8.57 s | 1.7x | 808 | 202.8 | 531.5 | 1.9 | 1.1 | yes |

![Caching a reused DataFrame](charts/caching.png)

