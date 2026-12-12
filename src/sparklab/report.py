"""Turn results.json into RESULTS.md and one chart per experiment."""

from __future__ import annotations

import json
from pathlib import Path

from .experiments import ALL

EXPERIMENTS = {e.key: e for e in ALL}


def _fmt(v):
    if v is None:
        return "–"
    if isinstance(v, bool):
        return "yes" if v else "no"
    if isinstance(v, float):
        return f"{v:,.1f}"
    if isinstance(v, int):
        return f"{v:,}"
    return str(v)


def markdown(results: dict) -> str:
    env = results["environment"]
    out = [
        "# Results",
        "",
        f"Measured on {env['machine']} · Spark {env['spark']} · Java {env['java']} · Python {env['python']} · "
        f"scale `{env['scale']}` ({env['lines']:,} claim lines) · median of {env['repeat']} runs after a warm-up.",
        "",
    ]
    by_exp: dict[str, list[dict]] = {}
    for r in results["variants"]:
        by_exp.setdefault(r["experiment"], []).append(r)
    for key, rows in by_exp.items():
        exp = EXPERIMENTS[key]
        out += [f"## {exp.title}", "", exp.question, ""]
        # Speed-up is within a group: variants named "Group: option" are compared to that group's first row.
        group_base: dict[str, float] = {}
        for r in rows:
            if not r["skipped"]:
                group_base.setdefault(r["variant"].split(":")[0] if ":" in r["variant"] else "", r["median_s"])
        check_names = list(rows[0]["checks"])
        header = [
            "Variant",
            "Median time",
            "Speed-up",
            "Tasks",
            "Shuffle MB",
            "Input MB",
            "Skew: task time max/median",
            "Skew: task bytes max/median",
            *[c.replace("_", " ") for c in check_names],
        ]
        out.append("| " + " | ".join(header) + " |")
        out.append("|" + "---|" * len(header))
        for r in rows:
            if r["skipped"]:
                out.append(f"| {r['variant']} | skipped: {r['skipped']} |" + " |" * (len(header) - 2))
                continue
            base = group_base[r["variant"].split(":")[0] if ":" in r["variant"] else ""]
            speed = f"{base / r['median_s']:.1f}x" if base and r["median_s"] else "–"
            cells = [
                r["variant"],
                f"{r['median_s']:.2f} s",
                speed,
                _fmt(r["tasks"]),
                _fmt(r["shuffle_mb"]),
                _fmt(r["input_mb"]),
                _fmt(r["skew_ratio"]),
                _fmt(r["bytes_skew_ratio"]),
                *[_fmt(r["checks"][c]) for c in check_names],
            ]
            out.append("| " + " | ".join(cells) + " |")
        out += ["", f"![{exp.title}](charts/{key}.png)", ""]
    return "\n".join(out)


def charts(results: dict, out_dir: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    out_dir.mkdir(parents=True, exist_ok=True)
    by_exp: dict[str, list[dict]] = {}
    for r in results["variants"]:
        if not r["skipped"]:
            by_exp.setdefault(r["experiment"], []).append(r)
    for key, rows in by_exp.items():
        fig, ax = plt.subplots(figsize=(6.4, 0.6 + 0.55 * len(rows)))
        names = [r["variant"] for r in rows][::-1]
        vals = [r["median_s"] for r in rows][::-1]
        best = min(vals)
        ax.barh(names, vals, color=["#1d4ed8" if v == best else "#94a3b8" for v in vals])
        for i, v in enumerate(vals):
            ax.text(v, i, f" {v:.2f}s", va="center", fontsize=9)
        ax.set_xlim(0, max(vals) * 1.22)
        ax.set_xlabel("median wall time (s)")
        ax.set_title(EXPERIMENTS[key].title, loc="left", fontsize=11)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        fig.tight_layout()
        fig.savefig(out_dir / f"{key}.png", dpi=110)
        plt.close(fig)


def write_report(results_path: Path) -> None:
    results = json.loads(results_path.read_text())
    (results_path.parent / "RESULTS.md").write_text(markdown(results) + "\n")
    charts(results, results_path.parent / "charts")
