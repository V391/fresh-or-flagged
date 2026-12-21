"""Draw results/overview.png from the result files, so the picture and the numbers cannot drift apart."""
import json
import os
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

RESULTS = Path(os.environ.get("RESULTS_DIR", "results"))
INK, MUTED, BLUE, RED, GREEN = "#14213d", "#5b6478", "#0500ff", "#c1121f", "#0b7a4b"


def load(name):
    return json.loads((RESULTS / name).read_text())


def box(ax, x, y, w, h, title, body, color, title_size, body_size=16):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0,rounding_size=0.12", linewidth=2.2,
                                edgecolor=color, facecolor=color + "0d"))
    ax.text(x + w / 2, y + h - 0.28, title, ha="center", va="top", fontsize=title_size, fontweight="bold", color=color)
    ax.text(x + w / 2, y + 0.24, body, ha="center", va="bottom", fontsize=body_size, color=INK, linespacing=1.35)


def main():
    lag, sim = load("price_lag.json"), load("steep_move_simulation.json")
    failures, speed = load("failure_tests.json"), load("load_test.json")
    age = {r["provider"]: r for r in lag["age_by_provider"]}
    slow, fast = age["cmcdex"], age["coinmarketcap"]
    steep = sim["steady_15pct_hour"]["cmcdex"]["delays_divided_by_1"]
    silent = sum(f["silent_stale_prices"] for f in failures.values())
    flagged = max(f["all_flagged_after_s"] for f in failures.values())
    ratio = round(slow["median_age_s"] / fast["median_age_s"])

    fig, ax = plt.subplots(figsize=(16, 9.4), dpi=130)
    ax.set_xlim(0, 16)
    ax.set_ylim(0, 9.4)
    ax.axis("off")
    ax.text(0.3, 9.1, "How old are Trust Wallet's live token prices?", fontsize=28, fontweight="bold", color=INK, va="top")
    ax.text(0.3, 8.05, "WHAT I DID", fontsize=16, fontweight="bold", color=MUTED, va="center")
    ax.text(0.3, 4.0, "WHAT I FOUND", fontsize=16, fontweight="bold", color=MUTED, va="center")

    width, gap = 3.55, 0.4
    steps = [("1  Track", "50 tokens on their\nprice API, every\n10 seconds"),
             ("2  Compare", "with live exchange\nprices for the same\ntokens"),
             ("3  Stress", "replay the delays\nthrough an hour with\na 15% price move"),
             ("4  Build", "a price service that\nshows each price's age\nand flags old ones")]
    found = [(f"{slow['tokens']} of {slow['tokens'] + fast['tokens']}", "tokens come from the\nslower of their two\nprice sources", RED),
             (f"{ratio}x older", f"{slow['median_age_s'] / 60:.1f} minutes typical\nage, against {fast['median_age_s']:.0f} seconds\non the other source", RED),
             (f"{steep['share_of_time_over_1pct']:.0f}% of the time", "more than 1% wrong\non that source, in the\n15% simulation", RED),
             (f"{silent} unflagged", f"old prices from my\nservice in {len(failures)} forced\noutages, {speed['latency_ms']['p50']:.0f} ms replies", GREEN)]
    for i in range(4):
        x = 0.3 + i * (width + gap)
        box(ax, x, 5.0, width, 2.65, *steps[i], BLUE, 23)
        box(ax, x, 0.95, width, 2.65, found[i][0], found[i][1], found[i][2], 19)
        if i < 3:
            ax.add_patch(FancyArrowPatch((x + width + 0.04, 6.32), (x + width + gap - 0.04, 6.32), arrowstyle="-|>",
                                         mutation_scale=24, linewidth=2.4, color=BLUE))
    w = lag["window"]
    ax.text(0.3, 0.45, f"Tracked {w['start_utc']} to {w['end_utc'][-5:]} UTC. Every old price in the outages was flagged "
                      f"within {flagged:.1f} seconds.", fontsize=14, color=MUTED, va="center")
    fig.savefig(RESULTS / "overview.png", bbox_inches="tight", facecolor="white", pad_inches=0.15)


if __name__ == "__main__":
    main()
