"""sparklab run --scale small --repeat 3 --out results/"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import tempfile
from pathlib import Path


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="sparklab")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run experiments and write results.json, RESULTS.md and charts")
    r.add_argument("--scale", default="small", choices=["tiny", "small", "medium"])
    r.add_argument("--repeat", type=int, default=3)
    r.add_argument("--only", default="", help="comma-separated experiment keys")
    r.add_argument("--out", default="results")
    r.add_argument("--work", default="", help="scratch folder for generated data (default: a temp folder)")
    rep = sub.add_parser("report", help="rebuild RESULTS.md and charts from results.json")
    rep.add_argument("--out", default="results")
    args = p.parse_args(argv)

    from .report import write_report

    if args.cmd == "report":
        write_report(Path(args.out) / "results.json")
        return

    import pyspark

    from .data import SCALES
    from .experiments import ALL, write_base_tables
    from .harness import ARROW_ERROR, Context, arrow_available, run_experiment
    from .spark import lab_session

    os.environ.setdefault("TZ", "UTC")
    work = Path(args.work or tempfile.mkdtemp(prefix="sparklab-"))
    spark = lab_session()
    scale = SCALES[args.scale]
    ctx = Context(spark=spark, scale=scale, work=work, arrow_ok=arrow_available(spark))
    jvm = spark.sparkContext._jvm.System
    env = {
        "machine": os.environ.get(
            "SPARKLAB_MACHINE", f"{platform.system()} {platform.machine()}, {os.cpu_count()} cores"
        ),
        "spark": pyspark.__version__,
        "java": jvm.getProperty("java.version"),
        "python": platform.python_version(),
        "scale": scale.name,
        "lines": scale.lines,
        "repeat": args.repeat,
        "arrow": ctx.arrow_ok,
    }
    if ARROW_ERROR:
        env["arrow_error"] = ARROW_ERROR[0]
    print(f"environment: {env}")
    print(f"writing base tables to {work} ...")
    write_base_tables(ctx)

    wanted = {k for k in args.only.split(",") if k}
    variants = []
    for exp in ALL:
        if wanted and exp.key not in wanted:
            continue
        print(f"\n{exp.title}")
        variants += [v.as_dict() for v in run_experiment(ctx, exp, repeat=args.repeat)]

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "results.json").write_text(json.dumps({"environment": env, "variants": variants}, indent=2) + "\n")
    write_report(out / "results.json")
    spark.stop()
    if not args.work:
        shutil.rmtree(work, ignore_errors=True)
    print(f"\nwrote {out / 'results.json'}, {out / 'RESULTS.md'} and charts")


if __name__ == "__main__":
    main()
