"""Ad-hoc: compare two score panels under ~dead filter.

Reads current tmp/score_panel.parquet vs a baseline copy, computes
overall H=60/20/5 full+bull+bear spreads + per-cell Δ for the cell of
interest, plus group ablation. Used after experimental weight changes.
Every mean uses only the days both panels can score at that horizon.

Usage:
    python -m analysis._score_compare_panels <baseline_path> <label> [<cells_csv>]
    e.g. python -m analysis._score_compare_panels tmp/score_panel.base_turn15.parquet "扣抵_long ±5 vs ±15"
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from analysis._score_ablation import EXCLUDE_COLS, regime_from_breadth

CURRENT = Path("tmp/score_panel.parquet")
DEAD = Path("tmp/dead_fish_panel.parquet")
HORIZONS = (5, 20, 60)
MIN_DAILY_N = 30


def daily_spread_series(df: pd.DataFrame, score_col: str, fwd_col: str) -> pd.Series:
    sub = df.dropna(subset=[score_col, fwd_col])
    rank_pct = sub.groupby("date")[score_col].rank(method="first", pct=True)
    decile = (rank_pct * 10).clip(upper=9.9999).astype(int) + 1
    g = sub.assign(decile=decile).groupby(["date", "decile"])[fwd_col].mean()
    per_day = g.unstack().dropna(subset=[1, 10])
    return per_day[10] - per_day[1]


def regime_mean(s: pd.Series, dates: set) -> float:
    return s[s.index.isin(dates)].mean()


def compute_daily(df: pd.DataFrame, cells_of_interest: list[str]) -> dict:
    """Daily D10-D1 spreads: whole board, and with each cell removed."""
    date_n = df.groupby("date").size()
    df = df[df["date"].isin(date_n[date_n >= MIN_DAILY_N].index)].copy()

    out = {"base": {}, "cells": {}}
    for h in HORIZONS:
        out["base"][h] = daily_spread_series(df, "total_long", f"fwd_{h}")
    for cell in cells_of_interest:
        # The builder writes an all-zero column for a cell score.py does not have.
        if cell not in df.columns or not df[cell].any():
            continue
        df["no_cell"] = df["total_long"] - df[cell]
        for h in HORIZONS:
            out["cells"][(cell, h)] = daily_spread_series(df, "no_cell", f"fwd_{h}")
    return out


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")

    if len(sys.argv) < 3:
        print("usage: _score_compare_panels <baseline_path> <label> [<cells_csv>]",
              file=sys.stderr)
        sys.exit(1)
    base_path = Path(sys.argv[1])
    label = sys.argv[2]
    cells = sys.argv[3].split(",") if len(sys.argv) > 3 else [
        "扣抵_long", "扣抵_medium", "排列_long", "排列_medium",
        "洪量_short", "洪量_medium", "洪量_long",
    ]

    panels = [("baseline", base_path), ("current", CURRENT)]
    columns = {name: pq.read_schema(path).names for name, path in panels}
    known = {c for names in columns.values() for c in names if not c.startswith("fwd_")}
    unknown = [c for c in cells if c not in known - EXCLUDE_COLS]
    if unknown:
        sys.exit(f"not a score cell in either panel: {unknown}")

    dead = pd.read_parquet(DEAD)
    dead["date"] = pd.to_datetime(dead["date"])

    # Load only what is used: two full panels need more memory than this machine has free.
    needed = {"date", "stock_id", "total_long", *(f"fwd_{h}" for h in HORIZONS), *cells}
    daily = {}
    for name, path in panels:
        panel = pd.read_parquet(path, columns=[c for c in columns[name] if c in needed])
        panel["date"] = pd.to_datetime(panel["date"])
        merged = panel.merge(dead, on=["date", "stock_id"], how="left")
        merged["is_dead_fish"] = merged["is_dead_fish"].fillna(False)
        alive = merged[~merged["is_dead_fish"]]
        print(f"[{name}] {len(alive):,} alive rows", file=sys.stderr)
        daily[name] = compute_daily(alive, cells)

    computed = {cell for d in daily.values() for cell, _ in d["cells"]}
    empty = [c for c in cells if c not in computed]
    if empty:
        sys.exit(f"all zero in both panels, score.py has no such cell: {empty}")

    print(f"\n===  {label}  (~dead universe)  ===")

    print("\n[DAYS USED]  only days both panels can score")
    common = {}
    for h in HORIZONS:
        b_days = set(daily["baseline"]["base"][h].index)
        c_days = set(daily["current"]["base"][h].index)
        common[h] = b_days & c_days
        if not common[h]:
            sys.exit(f"H{h}: the two panels share no usable day")
        print(f"  H{h:<2d}  {min(common[h]):%Y-%m-%d} ~ {max(common[h]):%Y-%m-%d}  {len(common[h])} days"
              f"  (dropped: baseline only {len(b_days - c_days)}, current only {len(c_days - b_days)})")

    regimes = {"full": set().union(*common.values())}
    regimes.update(regime_from_breadth(sorted(regimes["full"])))
    regime_order = ("full", "bull_L", "bear_L", "neutral_L", "bull_M", "bear_M", "neutral_M")

    base = {
        (name, h, r): regime_mean(daily[name]["base"][h], regimes[r] & common[h]) * 100
        for name, _ in panels for h in HORIZONS for r in regime_order
    }

    print("\n[OVERALL spread H × regime]  baseline → current  Δ pp")
    print(f"{'H':>3s}  {'regime':>9s}  {'baseline':>10s}  {'current':>10s}  {'Δ pp':>10s}")
    for h in HORIZONS:
        for r in regime_order:
            b, c = base["baseline", h, r], base["current", h, r]
            print(f"{h:>3d}  {r:>9s}  {b:>+9.4f}%  {c:>+9.4f}%  {c-b:>+9.4f}pp")

    print("\n[PER-YEAR OVERALL Δ]  current − baseline (pp; dates aligned by intersection)")
    diff_by_h = {
        h: (daily["current"]["base"][h] - daily["baseline"]["base"][h]).dropna() * 100
        for h in HORIZONS
    }
    all_years = sorted({d.year for s in diff_by_h.values() for d in s.index})
    print(f"{'year':>4s}  {'n_days':>6s}" + "".join(f"  {'H' + str(h) + 'Δ':>9s}" for h in HORIZONS))
    for yr in all_years:
        n_yr = int((diff_by_h[HORIZONS[0]].index.year == yr).sum())
        vals = ""
        for h in HORIZONS:
            s_yr = diff_by_h[h][diff_by_h[h].index.year == yr]
            vals += f"  {s_yr.mean():>+8.4f}" if len(s_yr) else f"  {'n/a':>8s}"
        print(f"{yr:>4d}  {n_yr:>6d}{vals}")

    print("\n[PER-CELL Δ]  baseline → current  ΔΔ pp")
    for cell in cells:
        present = [name for name, _ in panels if (cell, HORIZONS[0]) in daily[name]["cells"]]
        print(f"\n  {cell}" + ("" if len(present) == 2 else f"  (only in {present[0]})"))
        print(f"  {'H':>3s}  {'regime':>9s}  {'baseline':>10s}  {'current':>10s}  {'ΔΔ pp':>10s}")
        for h in HORIZONS:
            for r in regime_order:
                d = {
                    name: base[name, h, r]
                    - regime_mean(daily[name]["cells"][cell, h], regimes[r] & common[h]) * 100
                    for name in present
                }
                b, c = (f"{d[n]:>+9.4f}pp" if n in d else f"{'n/a':>11s}" for n, _ in panels)
                dd = f"{d['current'] - d['baseline']:>+9.4f}pp" if len(d) == 2 else f"{'n/a':>11s}"
                print(f"  {h:>3d}  {r:>9s}  {b}  {c}  {dd}")


if __name__ == "__main__":
    main()
