"""The seven experiments. Each compares ways of running the same query and records what Spark did."""

from __future__ import annotations

import re

import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf, udf
from pyspark.sql.types import StringType  # a type object, not a DDL string: no SparkContext needed at import

from .data import claim_lines, payers, providers
from .harness import Context, Experiment, Variant, noop

FACTS = "claim_lines_parquet"
SALT_BUCKETS = 16
NO_BROADCAST = {"spark.sql.autoBroadcastJoinThreshold": "-1"}


def facts(ctx: Context):
    return ctx.spark.read.parquet(ctx.path(FACTS))


def prov(ctx: Context):
    return ctx.spark.read.parquet(ctx.path("providers_parquet"))


def write_base_tables(ctx: Context) -> None:
    """Materialise the synthetic tables once, so every experiment reads the same files."""
    claim_lines(ctx.spark, ctx.scale).write.mode("overwrite").parquet(ctx.path(FACTS))
    providers(ctx.spark, ctx.scale).write.mode("overwrite").parquet(ctx.path("providers_parquet"))


def _metric_sum(values: list[str]) -> int:
    total = 0
    for v in values:
        nums = re.findall(r"[\d,]+", v.split("(")[0])
        total += int(nums[0].replace(",", "")) if nums else 0
    return total


# ----------------------------------------------------------------------------------------- 1. skewed join


def _skew_query(ctx: Context):
    joined = facts(ctx).join(prov(ctx), "provider_id")
    return joined.groupBy("specialty").agg(F.sum("paid_amount").alias("paid"))


def _salted_query(ctx: Context):
    salted_facts = facts(ctx).withColumn("salt", (F.rand(3) * SALT_BUCKETS).cast("int"))
    salted_prov = prov(ctx).withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(SALT_BUCKETS - 1))))
    joined = salted_facts.join(salted_prov, ["provider_id", "salt"])
    return joined.groupBy("specialty").agg(F.sum("paid_amount").alias("paid"))


SKEW = Experiment(
    key="skew_join",
    title="Skewed join",
    question="30% of claim lines belong to one provider. How do the options for a skewed sort-merge join compare?",
    variants=[
        Variant(
            "AQE off (baseline)",
            lambda c: lambda: noop(_skew_query(c)),
            {**NO_BROADCAST, "spark.sql.adaptive.enabled": "false"},
        ),
        # The stock skew threshold is 256MB; it is lowered in proportion to the lab's data size.
        Variant(
            "AQE skew-join handling",
            lambda c: lambda: noop(_skew_query(c)),
            lambda c: {
                **NO_BROADCAST,
                "spark.sql.adaptive.enabled": "true",
                "spark.sql.adaptive.skewJoin.enabled": "true",
                "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": c.scale.aqe_partition_size,
                "spark.sql.adaptive.advisoryPartitionSizeInBytes": c.scale.aqe_partition_size,
            },
        ),
        Variant(
            f"Salting x{SALT_BUCKETS} (AQE off)",
            lambda c: lambda: noop(_salted_query(c)),
            {**NO_BROADCAST, "spark.sql.adaptive.enabled": "false"},
        ),
    ],
    checks={"aqe_split_skewed_partitions": lambda m: any("skewed" in a for a in m.aqe_arguments())},
)

# -------------------------------------------------------------------------------------- 2. broadcast join


def _payer_query(ctx: Context, hint: bool):
    p = payers(ctx.spark)
    joined = facts(ctx).join(F.broadcast(p) if hint else p, "payer_id")
    return joined.groupBy("payer_name").agg(F.sum("paid_amount").alias("paid"))


BROADCAST = Experiment(
    key="broadcast_join",
    title="Broadcast vs sort-merge join",
    question="Joining 6 payers onto every claim line: shuffle both sides, or ship the small table to every task?",
    variants=[
        Variant(
            "Sort-merge join",
            lambda c: lambda: noop(_payer_query(c, hint=False)),
            {**NO_BROADCAST, "spark.sql.adaptive.enabled": "false"},
        ),
        Variant(
            "Broadcast hash join",
            lambda c: lambda: noop(_payer_query(c, hint=True)),
            {"spark.sql.adaptive.enabled": "false"},
        ),
    ],
    checks={
        "sort_merge_join": lambda m: "SortMergeJoin" in m.plan,
        "broadcast_hash_join": lambda m: "BroadcastHashJoin" in m.plan,
    },
)

# ----------------------------------------------------------------------------------------- 3. file layout


def _layout_setup(ctx: Context) -> None:
    f = facts(ctx)
    f.write.mode("overwrite").option("header", True).csv(ctx.path("layout_csv"))
    f.write.mode("overwrite").parquet(ctx.path("layout_parquet"))
    f.write.mode("overwrite").partitionBy("service_month").parquet(ctx.path("layout_parquet_by_month"))


def _layout_query(ctx: Context, fmt: str):
    spark = ctx.spark
    if fmt == "csv":
        df = spark.read.option("header", True).schema(facts(ctx).schema).csv(ctx.path("layout_csv"))
    elif fmt == "parquet":
        df = spark.read.parquet(ctx.path("layout_parquet"))
    else:
        df = spark.read.parquet(ctx.path("layout_parquet_by_month"))
    return df.where((F.col("service_month") == "2026-06") & (F.col("payer_id") == 3)).agg(
        F.sum("paid_amount").alias("paid"), F.count("*").alias("lines")
    )


LAYOUT = Experiment(
    key="file_layout",
    title="File format and partitioning",
    question="One month, one payer: how much data does Spark have to read under each storage layout?",
    setup=_layout_setup,
    variants=[
        Variant("CSV", lambda c: lambda: _layout_query(c, "csv").collect()),
        Variant("Parquet", lambda c: lambda: _layout_query(c, "parquet").collect()),
        Variant("Parquet partitioned by month", lambda c: lambda: _layout_query(c, "partitioned").collect()),
    ],
    checks={
        "files_read": lambda m: _metric_sum(m.node_metric("number of files read")),
        "partition_filters": lambda m: bool(re.search(r"PartitionFilters: \[[^\]]+\]", m.plan)),
        "pushed_filters": lambda m: bool(re.search(r"PushedFilters: \[[^\]]+\]", m.plan)),
    },
)

# ----------------------------------------------------------------------------------------- 4. small files


def _small_files_setup(ctx: Context) -> None:
    f = facts(ctx)
    f.repartition(ctx.scale.small_file_count).write.mode("overwrite").parquet(ctx.path("many_small_files"))
    f.repartition(8).write.mode("overwrite").parquet(ctx.path("compacted_files"))


def _small_files_query(ctx: Context, folder: str):
    return ctx.spark.read.parquet(ctx.path(folder)).groupBy("payer_id").agg(F.sum("paid_amount"), F.count("*"))


SMALL_FILES = Experiment(
    key="small_files",
    title="Small files",
    question="The same data as thousands of small files vs a handful of compacted ones.",
    setup=_small_files_setup,
    variants=[
        Variant(
            "Many small files",
            lambda c: lambda: _small_files_query(c, "many_small_files").collect(),
            {"spark.sql.files.maxPartitionBytes": "4MB"},
        ),
        Variant(
            "Compacted (8 files)",
            lambda c: lambda: _small_files_query(c, "compacted_files").collect(),
            {"spark.sql.files.maxPartitionBytes": "4MB"},
        ),
    ],
    checks={"files_read": lambda m: _metric_sum(m.node_metric("number of files read"))},
)

# ------------------------------------------------------------------------------------------------- 5. UDFs


@udf(StringType())
def band_python(billed, allowed):
    if billed is None or billed == 0 or allowed is None:
        return "unknown"
    r = allowed / billed
    return "low" if r < 0.45 else "mid" if r < 0.60 else "high"


@pandas_udf(StringType())
def band_pandas(billed: pd.Series, allowed: pd.Series) -> pd.Series:
    r = allowed / billed.where(billed != 0)
    out = pd.Series("high", index=r.index)
    out[r < 0.60] = "mid"
    out[r < 0.45] = "low"
    out[r.isna()] = "unknown"
    return out


def band_native(billed, allowed):
    r = allowed / F.when(billed != 0, billed)
    return F.when(r.isNull(), "unknown").when(r < 0.45, "low").when(r < 0.60, "mid").otherwise("high")


def _band_query(ctx: Context, how: str):
    f = facts(ctx)
    fn = {"python": band_python, "pandas": band_pandas, "native": band_native}[how]
    return f.withColumn("band", fn(F.col("billed_amount"), F.col("allowed_amount"))).groupBy("band").count()


UDF = Experiment(
    key="udf",
    title="Python UDF vs pandas UDF vs built-in functions",
    question="Classifying every line by allowed/billed ratio: where should the logic run?",
    variants=[
        Variant("Python UDF (row at a time)", lambda c: lambda: _band_query(c, "python").collect()),
        Variant("pandas UDF (Arrow batches)", lambda c: lambda: _band_query(c, "pandas").collect(), needs_arrow=True),
        Variant("Built-in expressions", lambda c: lambda: _band_query(c, "native").collect()),
    ],
    checks={
        "python_eval": lambda m: "BatchEvalPython" in m.plan,
        "arrow_eval": lambda m: "ArrowEvalPython" in m.plan,
    },
)

# -------------------------------------------------------------------------------------- 6. shuffle partitions


def _member_query(ctx: Context):
    return facts(ctx).groupBy("member_id").agg(F.sum("paid_amount").alias("paid"), F.count("*").alias("lines"))


SHUFFLE = Experiment(
    key="shuffle_partitions",
    title="Shuffle partition count",
    question="Aggregating per member: the default 200 shuffle partitions, AQE coalescing, or a hand-tuned number?",
    variants=[
        Variant(
            "200 partitions (AQE off)",
            lambda c: lambda: noop(_member_query(c)),
            {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "200"},
        ),
        Variant(
            "200 + AQE coalescing",
            lambda c: lambda: noop(_member_query(c)),
            {
                "spark.sql.adaptive.enabled": "true",
                "spark.sql.shuffle.partitions": "200",
                "spark.sql.adaptive.coalescePartitions.enabled": "true",
            },
        ),
        Variant(
            "8 partitions (AQE off)",
            lambda c: lambda: noop(_member_query(c)),
            {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "8"},
        ),
    ],
    checks={"coalesced_by_aqe": lambda m: any("coalesced" in a for a in m.aqe_arguments())},
)

# ---------------------------------------------------------------------------------------------- 7. caching


def _cheap_base(ctx: Context):
    """A broadcast join and a filter over Parquet: cheap to recompute, and each report reads only its columns."""
    return facts(ctx).join(F.broadcast(prov(ctx)), "provider_id").where(F.col("network_status") == "IN")


def _expensive_base(ctx: Context):
    """Each member's 20 most expensive lines: a shuffle and a sort every time it is recomputed."""
    w = Window.partitionBy("member_id").orderBy(F.col("paid_amount").desc())
    return (
        facts(ctx)
        .withColumn("rank", F.row_number().over(w))
        .where("rank <= 20")
        .select("member_id", "payer_id", "service_month", "paid_amount", "allowed_amount")
    )


def _three_reports(ctx: Context, base_fn, cache: bool):
    def run():
        base = base_fn(ctx)
        if cache:
            base = base.select("payer_id", "service_month", "paid_amount", "allowed_amount").cache()
        base.groupBy("payer_id").agg(F.sum("paid_amount")).collect()
        base.groupBy("service_month").agg(F.sum("paid_amount")).collect()
        base.groupBy("payer_id").agg(F.avg("allowed_amount")).collect()
        if cache:
            base.unpersist()

    return run


# By default AQE may not change a cached plan's partitioning, so the cache would be built with all 200 shuffle
# partitions. Allowing it lets AQE coalesce them like it does for the uncached query.
CACHE_AQE = {"spark.sql.optimizer.canChangeCachedPlanOutputPartitioning": "true"}

CACHE = Experiment(
    key="caching",
    title="Caching a reused DataFrame",
    question="Three reports from the same intermediate result: when does caching it pay off?",
    variants=[
        Variant("Cheap base: recompute 3x", lambda c: _three_reports(c, _cheap_base, cache=False)),
        Variant("Cheap base: cache, reuse 3x", lambda c: _three_reports(c, _cheap_base, cache=True), CACHE_AQE),
        Variant("Expensive base: recompute 3x", lambda c: _three_reports(c, _expensive_base, cache=False)),
        Variant("Expensive base: cache, reuse 3x", lambda c: _three_reports(c, _expensive_base, cache=True), CACHE_AQE),
    ],
    checks={"in_memory_scan": lambda m: "InMemoryTableScan" in m.plan},
)

ALL = [SKEW, BROADCAST, LAYOUT, SMALL_FILES, UDF, SHUFFLE, CACHE]
