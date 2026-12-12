"""Synthetic claim-line data generated inside Spark (no Python loops), sized by a scale preset.

``claim_lines`` has a deliberately skewed ``provider_id``: a share of all lines belongs to one hot provider, the
way a large hospital system dominates a regional claims book.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Scale:
    name: str
    lines: int
    members: int
    providers: int
    hot_provider_share: float = 0.30
    months: int = 12
    small_file_count: int = 2000
    aqe_partition_size: str = "16MB"  # AQE skew threshold and advisory size, scaled to the data size


SCALES = {
    "tiny": Scale(
        "tiny", lines=200_000, members=20_000, providers=5_000, small_file_count=200, aqe_partition_size="128KB"
    ),
    "small": Scale(
        "small", lines=2_000_000, members=100_000, providers=20_000, small_file_count=1000, aqe_partition_size="2MB"
    ),
    "medium": Scale("medium", lines=10_000_000, members=400_000, providers=50_000),
}

PAYERS = [
    (1, "Keystone Health HMO", "Commercial"),
    (2, "Brandywine PPO", "Commercial"),
    (3, "Atlantic Medicare Advantage", "Medicare"),
    (4, "Delmarva EPO", "Commercial"),
    (5, "First State Medicaid", "Medicaid"),
    (6, "Coastal PPO Gold", "Commercial"),
]
SPECIALTIES = [
    "Family Medicine",
    "Internal Medicine",
    "Cardiology",
    "Orthopedics",
    "Radiology",
    "Hospital",
    "Behavioral Health",
    "Pediatrics",
]
STATES = ["DE", "PA", "NJ", "MD"]


def claim_lines(spark: SparkSession, scale: Scale, seed: int = 7) -> DataFrame:
    hot = F.rand(seed) < scale.hot_provider_share
    billed = F.round(F.exp(F.randn(seed + 1) * 0.7 + 5.0), 2)
    allowed = F.round(billed * (F.rand(seed + 2) * 0.4 + 0.35), 2)
    return (
        spark.range(scale.lines)
        .withColumnRenamed("id", "line_id")
        .withColumn("member_id", (F.col("line_id") * 7919) % scale.members)
        .withColumn(
            "provider_id", F.when(hot, F.lit(0)).otherwise((F.rand(seed + 3) * (scale.providers - 1)).cast("long") + 1)
        )
        .withColumn("payer_id", (F.rand(seed + 4) * len(PAYERS)).cast("int") + 1)
        .withColumn("service_month", F.format_string("2026-%02d", (F.rand(seed + 5) * scale.months).cast("int") + 1))
        .withColumn(
            "procedure_code", F.concat(F.lit("P"), F.lpad(((F.rand(seed + 6) * 50).cast("int")).cast("string"), 3, "0"))
        )
        .withColumn("billed_amount", billed)
        .withColumn("allowed_amount", allowed)
        .withColumn("paid_amount", F.round(allowed * (F.rand(seed + 7) * 0.2 + 0.75), 2))
    )


def providers(spark: SparkSession, scale: Scale, seed: int = 11) -> DataFrame:
    spec = F.element_at(F.array(*map(F.lit, SPECIALTIES)), (F.rand(seed) * len(SPECIALTIES)).cast("int") + 1)
    state = F.element_at(F.array(*map(F.lit, STATES)), (F.rand(seed + 1) * len(STATES)).cast("int") + 1)
    return (
        spark.range(scale.providers)
        .withColumnRenamed("id", "provider_id")
        .withColumn("specialty", spec)
        .withColumn("state", state)
        .withColumn("network_status", F.when(F.rand(seed + 2) < 0.85, "IN").otherwise("OUT"))
    )


def payers(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(PAYERS, "payer_id int, payer_name string, line_of_business string")
