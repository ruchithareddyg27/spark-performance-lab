import os

import pytest

os.environ["TZ"] = "UTC"


@pytest.fixture(scope="session")
def lab(tmp_path_factory):
    """Every experiment once at tiny scale. Tests check what Spark did (plans, tasks, bytes), never timings."""
    from sparklab.data import SCALES
    from sparklab.experiments import ALL, write_base_tables
    from sparklab.harness import Context, arrow_available, run_experiment
    from sparklab.spark import lab_session

    spark = lab_session(driver_memory="2g")
    ctx = Context(spark=spark, scale=SCALES["tiny"], work=tmp_path_factory.mktemp("lab"))
    ctx.arrow_ok = arrow_available(spark)
    write_base_tables(ctx)
    results = {}
    for exp in ALL:
        for r in run_experiment(ctx, exp, repeat=1, log=lambda *_: None):
            results[(exp.key, r.variant)] = r
    yield ctx, results
    spark.stop()
