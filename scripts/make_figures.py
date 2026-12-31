"""Draw the README figure from the committed results: python scripts/make_figures.py (needs matplotlib)."""

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
BLUE, ORANGE, INK, MUTED = "#257de0", "#f47230", "#191919", "#666666"


def main():
    first = json.loads((ROOT / "results" / "reconciliation.json").read_text())
    replay = json.loads((ROOT / "results" / "after_replay.json").read_text())
    if first["differences"]:
        raise SystemExit("the first run did not reconcile")
    expected = first["total_cents"]
    runs = [("crash and resume", first), ("whole feed sent twice", replay)]
    series = [("pipeline", "total_cents", BLUE),
              ("plain sum (positive amounts)", "total_cents_without_dedup_or_validation", ORANGE)]
    plt.rcParams.update({"font.size": 11, "text.color": INK, "xtick.color": INK,
                         "ytick.color": MUTED})
    fig, ax = plt.subplots(figsize=(8.5, 4))
    for i, (label, key, colour) in enumerate(series):
        over = [(run[key] / expected - 1) * 100 for _, run in runs]
        x = [j + (i - 0.5) * 0.36 for j in range(len(runs))]
        ax.bar(x, over, width=0.34, color=colour, label=label)
        for xi, value in zip(x, over, strict=True):
            text = "exact" if value == 0 else f"+{value:.1f}%"
            ax.text(xi, value + 2, text, ha="center", fontsize=10)
    ax.set_xticks(range(len(runs)), [name for name, _ in runs])
    ax.set_ylabel("overstatement of the total amount (%)")
    ax.set_ylim(0, 125)
    ax.set_title("Totals stay exact; a plain sum does not", loc="left", fontsize=12,
                 fontweight="bold")
    ax.legend(frameon=False, loc="upper left")
    ax.spines[["top", "right"]].set_visible(False)
    ax.tick_params(length=0)
    fig.tight_layout()
    out = ROOT / "docs" / "reconciliation.png"
    out.parent.mkdir(exist_ok=True)
    fig.savefig(out, dpi=160, facecolor="white")


if __name__ == "__main__":
    main()
