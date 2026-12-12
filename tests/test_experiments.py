import pytest


def get(results, key, prefix):
    return next(r for (k, v), r in results.items() if k == key and v.startswith(prefix))


def test_skewed_join_baseline_is_skewed(lab):
    _, res = lab
    base = get(res, "skew_join", "AQE off")
    assert base.bytes_skew_ratio > 10  # one reducer gets the hot provider's 30% of lines


def test_aqe_splits_the_skewed_partition(lab):
    _, res = lab
    aqe = get(res, "skew_join", "AQE skew")
    assert aqe.checks["aqe_split_skewed_partitions"] is True
    assert get(res, "skew_join", "AQE off").checks["aqe_split_skewed_partitions"] is False


def test_salting_spreads_the_hot_key(lab):
    _, res = lab
    base, salted = get(res, "skew_join", "AQE off"), get(res, "skew_join", "Salting")
    assert salted.bytes_skew_ratio < base.bytes_skew_ratio / 5
    assert salted.shuffle_mb > base.shuffle_mb  # the price: the provider table is copied once per salt value


def test_broadcast_join_avoids_the_shuffle(lab):
    _, res = lab
    smj, bhj = get(res, "broadcast_join", "Sort-merge"), get(res, "broadcast_join", "Broadcast")
    assert smj.checks["sort_merge_join"] and not smj.checks["broadcast_hash_join"]
    assert bhj.checks["broadcast_hash_join"] and not bhj.checks["sort_merge_join"]
    assert bhj.shuffle_mb < smj.shuffle_mb / 10


def test_partitioning_prunes_and_parquet_reads_less(lab):
    _, res = lab
    csv, pq, part = (get(res, "file_layout", p) for p in ("CSV", "Parquet", "Parquet partitioned"))
    assert part.checks["partition_filters"] and not pq.checks["partition_filters"]
    assert pq.checks["pushed_filters"]
    assert part.input_mb < pq.input_mb < csv.input_mb


def test_small_files_mean_one_task_per_file(lab):
    ctx, res = lab
    many, compact = get(res, "small_files", "Many"), get(res, "small_files", "Compacted")
    assert many.checks["files_read"] == ctx.scale.small_file_count
    assert compact.checks["files_read"] == 8
    assert many.tasks > 5 * compact.tasks


def test_udf_plans(lab):
    ctx, res = lab
    py, native = get(res, "udf", "Python UDF"), get(res, "udf", "Built-in")
    assert py.checks["python_eval"] and not py.checks["arrow_eval"]
    assert not native.checks["python_eval"] and not native.checks["arrow_eval"]
    pandas = get(res, "udf", "pandas UDF")
    if ctx.arrow_ok:
        assert pandas.checks["arrow_eval"] and not pandas.checks["python_eval"]
    else:
        assert pandas.skipped


def test_aqe_coalesces_shuffle_partitions(lab):
    _, res = lab
    fixed, aqe, eight = (get(res, "shuffle_partitions", p) for p in ("200 partitions", "200 + AQE", "8 partitions"))
    assert fixed.heaviest_stage_tasks == 200 and eight.heaviest_stage_tasks == 8
    assert aqe.checks["coalesced_by_aqe"] and aqe.heaviest_stage_tasks < 200


def test_cached_variants_read_from_memory(lab):
    _, res = lab
    for base in ("Cheap", "Expensive"):
        assert get(res, "caching", f"{base} base: cache").checks["in_memory_scan"]
        assert not get(res, "caching", f"{base} base: recompute").checks["in_memory_scan"]


def test_recomputing_the_expensive_base_shuffles_three_times(lab):
    _, res = lab
    recompute, cached = get(res, "caching", "Expensive base: recompute"), get(res, "caching", "Expensive base: cache")
    assert recompute.shuffle_mb > 1.5 * cached.shuffle_mb


@pytest.mark.parametrize(
    "key", ["skew_join", "broadcast_join", "file_layout", "small_files", "udf", "shuffle_partitions", "caching"]
)
def test_every_variant_ran_or_says_why_not(lab, key):
    _, res = lab
    rows = [r for (k, _), r in res.items() if k == key]
    assert rows and all((r.median_s and r.median_s > 0) or r.skipped for r in rows)
