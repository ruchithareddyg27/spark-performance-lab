"""Runs experiments: per-variant Spark settings, a warm-up run, timed repeats, and Spark's own metrics."""

from __future__ import annotations

import statistics
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path

import pandas as pd  # module level: pandas_udf resolves the 'pd.Series' type hints against module globals
from pyspark.sql import DataFrame, SparkSession

from .data import Scale
from .metrics import RunMetrics, SparkRest


@dataclass
class Context:
    spark: SparkSession
    scale: Scale
    work: Path
    arrow_ok: bool = True

    def path(self, name: str) -> str:
        return str(self.work / name)


@dataclass
class Variant:
    name: str
    build: Callable[[Context], Callable[[], object]]  # returns the action to time
    conf: dict[str, str] | Callable[[Context], dict[str, str]] = field(default_factory=dict)
    needs_arrow: bool = False


@dataclass
class Experiment:
    key: str
    title: str
    question: str
    variants: list[Variant]
    checks: dict[str, Callable[[RunMetrics], object]] = field(default_factory=dict)
    setup: Callable[[Context], None] | None = None


@dataclass
class VariantResult:
    experiment: str
    variant: str
    median_s: float | None
    runs_s: list[float]
    tasks: int = 0
    shuffle_mb: float = 0.0
    input_mb: float = 0.0
    spill_mb: float = 0.0
    skew_ratio: float | None = None
    bytes_skew_ratio: float | None = None
    heaviest_stage_tasks: int | None = None
    checks: dict[str, object] = field(default_factory=dict)
    skipped: str | None = None

    def as_dict(self) -> dict:
        return asdict(self)


def noop(df: DataFrame) -> None:
    """Run the full query and discard the output, so timing measures the work and not a sink."""
    df.write.format("noop").mode("overwrite").save()


ARROW_ERROR: list[str] = []


def arrow_available(spark: SparkSession) -> bool:
    """Pandas UDFs need Arrow in the JVM; Spark 3.5's Arrow does not run on Java 21+. The reason is kept."""
    try:
        from pyspark.sql.functions import pandas_udf
        from pyspark.sql.types import LongType

        @pandas_udf(LongType())
        def plus_one(s: pd.Series) -> pd.Series:
            return s + 1

        spark.range(3).select(plus_one("id")).collect()
        return True
    except Exception as e:
        ARROW_ERROR.append(f"{type(e).__name__}: {str(e).strip().splitlines()[0][:300]}")
        return False


class _Conf:
    def __init__(self, spark: SparkSession, conf: dict[str, str]):
        self.spark, self.conf, self.saved = spark, conf, {}

    def __enter__(self):
        for k, v in self.conf.items():
            self.saved[k] = self.spark.conf.get(k, None)
            self.spark.conf.set(k, v)

    def __exit__(self, *exc):
        for k, v in self.saved.items():
            if v is None:
                self.spark.conf.unset(k)
            else:
                self.spark.conf.set(k, v)


def run_experiment(ctx: Context, exp: Experiment, repeat: int = 3, log=print) -> list[VariantResult]:
    spark, sc = ctx.spark, ctx.spark.sparkContext
    rest = SparkRest(spark)
    if exp.setup:
        sc.setJobGroup(f"{exp.key}:setup", "setup")
        exp.setup(ctx)
    results = []
    for v in exp.variants:
        if v.needs_arrow and not ctx.arrow_ok:
            results.append(VariantResult(exp.key, v.name, None, [], skipped="Arrow unavailable on this JVM"))
            log(f"  {v.name:<34} skipped (Arrow unavailable on this JVM)")
            continue
        with _Conf(spark, v.conf(ctx) if callable(v.conf) else v.conf):
            spark.catalog.clearCache()
            action = v.build(ctx)
            sc.setJobGroup(f"{exp.key}:{v.name}:warmup", "warm-up")
            action()
            runs = []
            for i in range(repeat):
                group = f"{exp.key}:{v.name}:{i}"
                sc.setJobGroup(group, f"{exp.title} - {v.name}")
                spark.catalog.clearCache()
                t0 = time.perf_counter()
                action()
                runs.append(round(time.perf_counter() - t0, 3))
            m = rest.collect(group)
        heavy = m.heaviest_stage
        r = VariantResult(
            experiment=exp.key,
            variant=v.name,
            median_s=round(statistics.median(runs), 3),
            runs_s=runs,
            tasks=m.tasks,
            shuffle_mb=round(m.shuffle_bytes / 2**20, 1),
            input_mb=round(m.input_bytes / 2**20, 1),
            spill_mb=round(m.spill_bytes / 2**20, 1),
            skew_ratio=m.skew_ratio,
            bytes_skew_ratio=m.bytes_skew_ratio,
            heaviest_stage_tasks=heavy.tasks if heavy else None,
            checks={name: fn(m) for name, fn in exp.checks.items()},
        )
        results.append(r)
        log(
            f"  {v.name:<34} {r.median_s:>7.2f}s  tasks={r.tasks:<5} shuffle={r.shuffle_mb:>7.1f}MB "
            f"skew={r.skew_ratio}/{r.bytes_skew_ratio}  {r.checks}"
        )
    spark.catalog.clearCache()
    return results
