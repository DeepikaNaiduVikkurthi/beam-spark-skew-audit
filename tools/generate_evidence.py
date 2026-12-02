"""Generate SVG banners, matplotlib charts, social preview PNG, and static HTML dashboard."""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib
from PIL import Image, ImageDraw, ImageFont

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
TPL_DIR = ROOT / "tools" / "templates"
DOCS_DIR = ROOT / "docs"
DOCS_ASSETS = DOCS_DIR / "assets"
ROOT_ASSETS = ROOT / "assets"
RESULTS_DIR = ROOT / "experiments" / "results"


def _render_template(src: Path, dst: Path, mapping: dict[str, str]) -> None:
    text = src.read_text(encoding="utf-8")
    for k, v in mapping.items():
        text = text.replace("{{" + k + "}}", v)
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_text(text, encoding="utf-8")


def _plot_strategy_comparison(exp1: dict, out_path: Path) -> None:
    names = list(exp1["strategy_order"])
    labels = [n.replace("_", "\n") for n in names]
    walls = [exp1["strategies"][n]["wall_clock_sec"] for n in names]
    whrs = [exp1["strategies"][n]["worker_hours"] for n in names]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(8.8, 4.4), dpi=160)
    fig.patch.set_facecolor("#0f172a")
    colors = ["#f97316", "#ef4444", "#22c55e", "#eab308"]

    for ax in (ax1, ax2):
        ax.set_facecolor("#1e293b")
        ax.tick_params(colors="#cbd5e1", labelsize=8)
        ax.grid(axis="y", color="#334155", linestyle="--", alpha=0.6)
        for sp in ax.spines.values():
            sp.set_color("#334155")

    ax1.bar(labels, walls, color=colors)
    ax1.set_title("Wall-Clock Makespan (s)", color="#f8fafc", fontsize=11)
    ax1.set_ylabel("Seconds", color="#cbd5e1")

    ax2.bar(labels, whrs, color=colors)
    ax2.set_title("Billed Cloud Worker-Hours", color="#f8fafc", fontsize=11)
    ax2.set_ylabel("Worker-Hours", color="#cbd5e1")

    fig.tight_layout()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, facecolor=fig.get_facecolor())
    plt.close(fig)


def _plot_salt_u_curve(exp2: dict, out_path: Path) -> None:
    ks = [r["salt_factor"] for r in exp2["sweep"]]
    walls = [r["wall_clock_sec"] for r in exp2["sweep"]]
    shuffles = [r["shuffle_gb"] for r in exp2["sweep"]]

    fig, ax1 = plt.subplots(figsize=(8.6, 4.4), dpi=160)
    fig.patch.set_facecolor("#0f172a")
    ax1.set_facecolor("#1e293b")

    ax1.plot(ks, walls, marker="o", linewidth=2.4, color="#38bdf8", label="Wall-Clock (s)")
    ax1.set_xlabel("Salt Factor (k)", color="#cbd5e1")
    ax1.set_ylabel("Wall-Clock Seconds", color="#38bdf8")
    ax1.tick_params(colors="#cbd5e1")
    ax1.grid(color="#334155", linestyle="--", alpha=0.6)
    for sp in ax1.spines.values():
        sp.set_color("#334155")

    ax2 = ax1.twinx()
    ax2.plot(
        ks, shuffles, marker="s", linestyle="--", linewidth=2.0, color="#f97316", label="Shuffle GB"
    )
    ax2.set_ylabel("Shuffle Volume (GB)", color="#f97316")
    ax2.tick_params(axis="y", colors="#f97316")
    for sp in ax2.spines.values():
        sp.set_color("#334155")

    ax1.set_title("Salt Factor U-Curve: Skew Relief vs. Shuffle Fan-Out", color="#f8fafc")
    fig.tight_layout()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, facecolor=fig.get_facecolor())
    plt.close(fig)


def _render_social_preview(metrics: dict, out_path: Path) -> None:
    img = Image.new("RGB", (1280, 640), (15, 23, 42))
    draw = ImageDraw.Draw(img)
    try:
        font_lg = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", 52)
        font_md = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 26)
        font_sm = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", 30)
        font_xs = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 19)
    except OSError:
        font_lg = font_md = font_sm = font_xs = ImageFont.load_default()

    draw.rectangle([64, 60, 220, 68], fill=(249, 115, 22))
    draw.text((64, 92), "beam-spark-skew-audit", fill=(248, 250, 252), font=font_lg)
    draw.text(
        (64, 166),
        "Hot-Key Skew vs. Sink-Throttling Diagnostics for 5M-Row Daily Pipelines",
        fill=(203, 213, 225),
        font=font_md,
    )

    cards = [
        ("2X WORKERS ON SKEW", f"{metrics['s2x_cost_mult']:.2f}x Spend", (249, 115, 22)),
        ("SALTED SPEEDUP", f"-{metrics['salt_speedup_pct']:.2f}% Wall", (34, 197, 94)),
        ("ROOT-CAUSE ACC", f"{metrics['stage_auditor_acc_pct']:.2f}%", (56, 189, 248)),
    ]
    for idx, (label, val, color) in enumerate(cards):
        x0 = 64 + idx * 392
        draw.rounded_rectangle(
            [x0, 270, x0 + 360, 440], radius=14, fill=(30, 41, 59), outline=(51, 65, 85), width=2
        )
        draw.text((x0 + 24, 300), label, fill=(148, 163, 184), font=font_xs)
        draw.text((x0 + 24, 348), val, fill=color, font=font_sm)

    draw.text(
        (64, 520),
        (
            f"{metrics['tests_passed']} Tests Passing  |  "
            f"{metrics['line_coverage_pct']:.2f}% Coverage  |  "
            "PySpark & Apache Beam Adapters + SQLite Views"
        ),
        fill=(148, 163, 184),
        font=font_xs,
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    img.save(out_path)


def main() -> int:
    metrics = json.loads((DOCS_DIR / "metrics.json").read_text(encoding="utf-8"))
    exp1 = json.loads((RESULTS_DIR / "exp1_strategy_comparison.json").read_text(encoding="utf-8"))
    exp2 = json.loads((RESULTS_DIR / "exp2_salt_factor_sweep.json").read_text(encoding="utf-8"))

    mapping = {
        "commit": str(metrics["commit"]),
        "tests_passed": str(metrics["tests_passed"]),
        "line_coverage_pct": f"{metrics['line_coverage_pct']:.2f}",
        "raw_wall_sec": f"{metrics['raw_wall_sec']:.2f}",
        "raw_straggler_x": f"{metrics['raw_straggler_x']:.2f}",
        "raw_gini": f"{metrics['raw_gini']:.4f}",
        "raw_worker_hrs": f"{metrics['raw_worker_hrs']:.4f}",
        "raw_idle_pct": f"{metrics['raw_idle_pct']:.2f}",
        "s2x_wall_sec": f"{metrics['s2x_wall_sec']:.2f}",
        "s2x_worker_hrs": f"{metrics['s2x_worker_hrs']:.4f}",
        "s2x_idle_pct": f"{metrics['s2x_idle_pct']:.2f}",
        "s2x_cost_mult": f"{metrics['s2x_cost_mult']:.2f}",
        "salt_wall_sec": f"{metrics['salt_wall_sec']:.2f}",
        "salt_straggler_x": f"{metrics['salt_straggler_x']:.2f}",
        "salt_gini": f"{metrics['salt_gini']:.4f}",
        "salt_worker_hrs": f"{metrics['salt_worker_hrs']:.4f}",
        "salt_idle_pct": f"{metrics['salt_idle_pct']:.2f}",
        "salt_speedup_pct": f"{metrics['salt_speedup_pct']:.2f}",
        "th_wall_sec": f"{metrics['th_wall_sec']:.2f}",
        "th_worker_hrs": f"{metrics['th_worker_hrs']:.4f}",
        "stage_auditor_acc_pct": f"{metrics['stage_auditor_acc_pct']:.2f}",
        "naive_wall_acc_pct": f"{metrics['naive_wall_acc_pct']:.2f}",
    }

    _render_template(TPL_DIR / "hero.svg", DOCS_ASSETS / "hero.svg", mapping)
    _render_template(TPL_DIR / "architecture.svg", DOCS_ASSETS / "architecture.svg", mapping)
    _render_template(TPL_DIR / "index.html", DOCS_DIR / "index.html", mapping)
    _plot_strategy_comparison(exp1, DOCS_ASSETS / "strategy_comparison.png")
    _plot_salt_u_curve(exp2, DOCS_ASSETS / "salt_u_curve.png")
    _render_social_preview(metrics, ROOT_ASSETS / "social-preview.png")
    print("Generated SVGs, charts, social preview, and static HTML dashboard.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
