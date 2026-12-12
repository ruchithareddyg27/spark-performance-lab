import json

from sparklab.metrics import RunMetrics, StageStats
from sparklab.report import write_report

PLAN = """== Physical Plan ==
AdaptiveSparkPlan (20)
+- == Final Plan ==
   SortMergeJoin Inner (12)
   :- AQEShuffleRead (8)

(8) AQEShuffleRead
Input [3]: [a#1, b#2, c#3]
Arguments: coalesced and skewed

(9) AQEShuffleRead
Input [2]: [d#4, e#5]
Arguments: coalesced
"""


def test_aqe_arguments_are_parsed_from_the_formatted_plan():
    assert RunMetrics(plan=PLAN).aqe_arguments() == ["coalesced and skewed", "coalesced"]


def test_skew_ratios_use_the_heaviest_shuffle_stage():
    m = RunMetrics(
        stages=[
            StageStats(1, 4, 100, 0, 50, 0, 10, 12),
            StageStats(2, 200, 0, 5000, 0, 0, 20, 400, read_bytes_median=10, read_bytes_max=900),
            StageStats(3, 8, 0, 100, 0, 0, 5, 6, read_bytes_median=10, read_bytes_max=12),
        ]
    )
    assert m.heaviest_stage.stage_id == 2
    assert (m.skew_ratio, m.bytes_skew_ratio) == (20.0, 90.0)
    assert m.tasks == 212


def test_report_writes_markdown_and_charts(tmp_path):
    results = {
        "environment": {
            "machine": "test box",
            "spark": "3.5.3",
            "java": "17",
            "python": "3.12",
            "scale": "tiny",
            "lines": 1000,
            "repeat": 3,
            "arrow": True,
        },
        "variants": [
            {
                "experiment": "broadcast_join",
                "variant": "Sort-merge join",
                "median_s": 2.0,
                "runs_s": [2.0],
                "tasks": 10,
                "shuffle_mb": 5.0,
                "input_mb": 1.0,
                "spill_mb": 0.0,
                "skew_ratio": 1.0,
                "bytes_skew_ratio": 1.0,
                "heaviest_stage_tasks": 4,
                "checks": {"sort_merge_join": True, "broadcast_hash_join": False},
                "skipped": None,
            },
            {
                "experiment": "broadcast_join",
                "variant": "Broadcast hash join",
                "median_s": 0.5,
                "runs_s": [0.5],
                "tasks": 2,
                "shuffle_mb": 0.0,
                "input_mb": 1.0,
                "spill_mb": 0.0,
                "skew_ratio": None,
                "bytes_skew_ratio": None,
                "heaviest_stage_tasks": None,
                "checks": {"sort_merge_join": False, "broadcast_hash_join": True},
                "skipped": None,
            },
        ],
    }
    path = tmp_path / "results.json"
    path.write_text(json.dumps(results))
    write_report(path)
    md = (tmp_path / "RESULTS.md").read_text()
    assert "| Broadcast hash join | 0.50 s | 4.0x |" in md
    assert (tmp_path / "charts" / "broadcast_join.png").stat().st_size > 1000
