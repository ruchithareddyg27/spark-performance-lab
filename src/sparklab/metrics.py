"""Read what Spark itself recorded about a run, from the Spark UI's REST API.

Every measured run executes under its own job group. Afterwards we collect, for that group:

* stage metrics: tasks, input bytes, shuffle read/write bytes, spill, and per-stage task-time median and max
  (the max/median ratio is how skew shows up)
* the SQL execution's final physical plan (after AQE re-planning) and its node metrics, e.g. files read
"""

from __future__ import annotations

import json
import re
import urllib.request
from dataclasses import dataclass, field


@dataclass
class StageStats:
    stage_id: int
    tasks: int
    input_bytes: int
    shuffle_read_bytes: int
    shuffle_write_bytes: int
    spill_bytes: int
    task_ms_median: float
    task_ms_max: float
    read_bytes_median: float = 0.0
    read_bytes_max: float = 0.0


@dataclass
class RunMetrics:
    stages: list[StageStats] = field(default_factory=list)
    plan: str = ""
    node_metrics: dict[str, list[str]] = field(default_factory=dict)

    @property
    def tasks(self) -> int:
        return sum(s.tasks for s in self.stages)

    @property
    def shuffle_bytes(self) -> int:
        return sum(s.shuffle_write_bytes for s in self.stages)

    @property
    def input_bytes(self) -> int:
        return sum(s.input_bytes for s in self.stages)

    @property
    def spill_bytes(self) -> int:
        return sum(s.spill_bytes for s in self.stages)

    @property
    def heaviest_stage(self) -> StageStats | None:
        """The stage that read the most shuffle data: the join or aggregation side of the query."""
        reading = [s for s in self.stages if s.shuffle_read_bytes > 0]
        return max(reading, key=lambda s: s.shuffle_read_bytes) if reading else None

    @property
    def skew_ratio(self) -> float | None:
        """Slowest task / median task in the heaviest shuffle stage. Around 1-3 is balanced; skew drives it up."""
        s = self.heaviest_stage
        if not s or s.task_ms_median <= 0:
            return None
        return round(s.task_ms_max / s.task_ms_median, 1)

    @property
    def bytes_skew_ratio(self) -> float | None:
        """Largest / median shuffle bytes read per task in the heaviest stage: skew without timing noise."""
        s = self.heaviest_stage
        if not s or s.read_bytes_median <= 0:
            return None
        return round(s.read_bytes_max / s.read_bytes_median, 1)

    def aqe_arguments(self) -> list[str]:
        """``Arguments:`` of each AQEShuffleRead in the final plan, e.g. 'coalesced' or 'coalesced and skewed'."""
        return re.findall(r"\(\d+\) AQEShuffleRead[^\n]*\n(?:[^\n]+\n)*?Arguments: ([^\n]+)", self.plan)

    def node_metric(self, name: str) -> list[str]:
        return self.node_metrics.get(name, [])


class SparkRest:
    def __init__(self, spark):
        sc = spark.sparkContext
        if not sc.uiWebUrl:
            raise RuntimeError("the Spark UI must be enabled for metrics (spark.ui.enabled=true)")
        self.base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"

    def _get(self, path: str):
        with urllib.request.urlopen(f"{self.base}{path}", timeout=30) as r:
            return json.loads(r.read())

    def collect(self, job_group: str) -> RunMetrics:
        jobs = [j for j in self._get("/jobs") if j.get("jobGroup") == job_group]
        job_ids = {j["jobId"] for j in jobs}
        stage_ids = sorted({s for j in jobs for s in j["stageIds"]})
        m = RunMetrics()
        for sid in stage_ids:
            for attempt in self._get(f"/stages/{sid}"):
                if attempt["status"] != "COMPLETE":
                    continue  # skipped stages (reused shuffle output) did no work
                q = self._get(f"/stages/{sid}/{attempt['attemptId']}/taskSummary?quantiles=0.5,1.0")
                run_ms = q.get("executorRunTime", [0, 0])
                read = q.get("shuffleReadMetrics", {}).get("readBytes", [0, 0])
                m.stages.append(
                    StageStats(
                        stage_id=sid,
                        tasks=attempt["numCompleteTasks"],
                        input_bytes=attempt["inputBytes"],
                        shuffle_read_bytes=attempt["shuffleReadBytes"],
                        shuffle_write_bytes=attempt["shuffleWriteBytes"],
                        spill_bytes=attempt["memoryBytesSpilled"] + attempt["diskBytesSpilled"],
                        task_ms_median=run_ms[0],
                        task_ms_max=run_ms[1],
                        read_bytes_median=read[0],
                        read_bytes_max=read[1],
                    )
                )
        for ex in self._get("/sql?details=true&planDescription=true&length=100000"):
            if job_ids & set(ex.get("successJobIds", []) + ex.get("failedJobIds", []) + ex.get("runningJobIds", [])):
                m.plan += ex.get("planDescription", "") + "\n"
                for node in ex.get("nodes", []):
                    for metric in node.get("metrics", []):
                        m.node_metrics.setdefault(metric["name"], []).append(metric["value"])
        return m
