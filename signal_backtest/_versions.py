"""Signal-factory version history — git-like tracking via SQLite.

Each adjustment to the six condition factories should be recorded as a
new version row, so we can diff PF / win-rate / max drawdown across
iterations without bloating the markdown memory.

Storage: data/signal_versions.db
Schema:
    versions(version_id, date, summary, snapshot_path, cost_pct,
             pool_n, pool_win_pct, pool_pf_net, pool_payoff, data_cutoff, commit_id)
    metrics(version_id, signal, side, n_trades, win_pct, avg_raw,
            avg_net, median, cum, max_win, max_loss, win_avg, loss_avg,
            pf_raw, pf_net, mdd_raw, mdd_net, avg_hold)

Usage:
    python -m signal_backtest._versions add v1 "加洪量 DefenseRule"
    python -m signal_backtest._versions list
    python -m signal_backtest._versions show v1
    python -m signal_backtest._versions diff v0 v1
    python -m signal_backtest._versions tdiff v0 v1 --signal pick
    python -m signal_backtest._versions tdiff tmp/run_a tmp/run_b --all-signals
"""

from __future__ import annotations

import argparse
import io
import sqlite3
import sys
from datetime import date as date_t
from pathlib import Path

import pandas as pd

from signal_backtest._compare import compute_pool, compute_stats, SIGNALS, COST_PCT
from signal_backtest.batch import (ADJUSTED_PRICES_MARKER, HOLDOUT_MARKER, RAW_RETURN_MARKER,
                                   SHORT_CONSTRAINTS_MARKER)

# UTF-8 on Windows console
if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding="utf-8", errors="replace")


DB_PATH = Path("data/signal_versions.db")
DEFAULT_SCAN_DIR = Path("tmp/sb_compare")

SCHEMA = """
CREATE TABLE IF NOT EXISTS versions (
    version_id    TEXT PRIMARY KEY,
    date          TEXT NOT NULL,
    summary       TEXT,
    snapshot_path TEXT,
    cost_pct      REAL DEFAULT 0.004
);

CREATE TABLE IF NOT EXISTS metrics (
    version_id  TEXT NOT NULL,
    signal      TEXT NOT NULL,
    side        TEXT NOT NULL,
    n_trades    INTEGER,
    win_pct     REAL,
    avg_raw     REAL,
    avg_net     REAL,
    median      REAL,
    cum         REAL,
    max_win     REAL,
    max_loss    REAL,
    win_avg     REAL,
    loss_avg    REAL,
    pf_raw      REAL,
    pf_net      REAL,
    mdd_raw     REAL,
    mdd_net     REAL,
    avg_hold    REAL,
    PRIMARY KEY (version_id, signal),
    FOREIGN KEY (version_id) REFERENCES versions(version_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS sweeps (
    sweep_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    date             TEXT NOT NULL,
    signal           TEXT NOT NULL,
    name             TEXT NOT NULL,
    param_desc       TEXT NOT NULL,
    baseline_version TEXT,
    conclusion       TEXT,
    detail_path      TEXT
);

CREATE TABLE IF NOT EXISTS sweep_points (
    sweep_id     INTEGER NOT NULL,
    grid_idx     INTEGER NOT NULL,
    params       TEXT NOT NULL,
    n_trades     INTEGER,
    win_pct      REAL,
    pf_net       REAL,
    max_loss     REAL,
    avg_net      REAL,
    pf_net_h1    REAL,
    pf_net_h2    REAL,
    uneven_flag  INTEGER,
    PRIMARY KEY (sweep_id, grid_idx),
    FOREIGN KEY (sweep_id) REFERENCES sweeps(sweep_id) ON DELETE CASCADE
);
"""


# Added to versions later: the six signals' pooled stats (the adoption
# measure) and what the version was run on.
VERSION_COLUMNS_ADDED = [
    ("pool_n", "INTEGER"),
    ("pool_win_pct", "REAL"),
    ("pool_pf_net", "REAL"),
    ("pool_payoff", "REAL"),
    ("data_cutoff", "TEXT"),   # last exit date among the trades
    ("commit_id", "TEXT"),     # the tree's commit at add time, see _commit_id
]


def _connect() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    have = {r["name"] for r in conn.execute("PRAGMA table_info(versions)")}
    for name, kind in VERSION_COLUMNS_ADDED:
        if name not in have:
            conn.execute(f"ALTER TABLE versions ADD COLUMN {name} {kind}")
    return conn


def _commit_id() -> str | None:
    """The tree's commit, as tw.snapshot_runs records a build's: "+dirty" when
    uncommitted .py/.spec files are in it (data files do not count)."""
    from analysis.snapshot_runs import build_commit
    commit = build_commit()
    return None if commit == "unknown" else commit


def _holdout_marked(scan_dir: Path) -> bool:
    """A run that kept the holdout marks its output dir (--signals) or the
    signal's own dir (--signal)."""
    return any((d / HOLDOUT_MARKER).exists()
               for d in [scan_dir] + [scan_dir / key for key, _, _ in SIGNALS])


# ── Commands ─────────────────────────────────────────────────────────────────


def cmd_add(args: argparse.Namespace) -> None:
    """Read trades.parquet from each signal's dir and insert one version."""
    scan_dir = Path(args.scan_dir or DEFAULT_SCAN_DIR)
    if not scan_dir.exists():
        print(f"目錄不存在：{scan_dir}", file=sys.stderr)
        sys.exit(1)
    if _holdout_marked(scan_dir):
        print(f"{scan_dir} 含 holdout 交易（--include-holdout），不可登錄為版本", file=sys.stderr)
        sys.exit(1)
    # A version is a baseline run: total-return accounting and the baseline's
    # short constraints (CLI defaults, v370); anything else is marked.
    if (scan_dir / SHORT_CONSTRAINTS_MARKER).exists():
        print(f"{scan_dir} 的做空限制不是 baseline（--short-constraints），不可登錄為版本", file=sys.stderr)
        sys.exit(1)
    if (scan_dir / RAW_RETURN_MARKER).exists():
        print(f"{scan_dir} 是原始價報酬（--raw-return 或 --signal），不可登錄為版本", file=sys.stderr)
        sys.exit(1)
    if (scan_dir / ADJUSTED_PRICES_MARKER).exists():
        print(f"{scan_dir} 是還原價的實驗臂（--adjusted-prices），不可登錄為版本", file=sys.stderr)
        sys.exit(1)

    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute("SELECT 1 FROM versions WHERE version_id = ?", (args.version_id,))
        if cur.fetchone():
            print(f"版本 {args.version_id} 已存在，請先 delete 或換 id", file=sys.stderr)
            sys.exit(1)

        pool = compute_pool(scan_dir)
        if pool is None:
            print("  六訊號不齊，合池欄位留空", file=sys.stderr)
            pool = {}
        cur.execute(
            "INSERT INTO versions (version_id, date, summary, snapshot_path, cost_pct, "
            "pool_n, pool_win_pct, pool_pf_net, pool_payoff, data_cutoff, commit_id) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (args.version_id, str(date_t.today()), args.summary,
             args.snapshot or str(scan_dir), COST_PCT,
             pool.get("n"), pool.get("win_pct"), pool.get("pf_net"), pool.get("payoff"),
             pool.get("data_cutoff"), _commit_id()),
        )

        rows_inserted = 0
        for key, label, side in SIGNALS:
            path = scan_dir / key / "trades.parquet"
            if not path.exists():
                print(f"  缺檔，跳過：{path}", file=sys.stderr)
                continue
            df = pd.read_parquet(path)
            s = compute_stats(df)
            if s is None:
                print(f"  {label}：no trades，跳過", file=sys.stderr)
                continue
            cur.execute(
                """
                INSERT INTO metrics
                  (version_id, signal, side, n_trades, win_pct, avg_raw,
                   avg_net, median, cum, max_win, max_loss, win_avg, loss_avg,
                   pf_raw, pf_net, mdd_raw, mdd_net, avg_hold)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (args.version_id, key, side, s["n"], s["win_pct"], s["avg_raw"],
                 s["avg_net"], s["median"], s["cum"], s["max_win"], s["max_loss"],
                 s["win_avg"], s["loss_avg"], s["pf_raw"], s["pf_net"],
                 s["mdd"], s["mdd_net"], s["avg_hold"]),
            )
            rows_inserted += 1
        conn.commit()
        print(f"已新增版本 {args.version_id}：{rows_inserted} 個訊號")
    finally:
        conn.close()


def cmd_list(args: argparse.Namespace) -> None:
    """Chronological list with the pooled six-signal stats and the pooled
    PF_net delta from the previous version that has one."""
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT version_id, date, summary, pool_pf_net, pool_payoff,
                   pool_win_pct, pool_n, data_cutoff
            FROM versions
            ORDER BY date, version_id
        """)
        rows = cur.fetchall()
        if not rows:
            print("尚無任何版本")
            return

        print(f"合池＝六訊號 trades 串接；PF 扣來回 {COST_PCT * 100:.1f}% 成本，"
              f"賺賠比與勝率同單訊號口徑")
        print("Δ 後的 * ＝與上一版資料截止日不同（資料窗不同，Δ 混入資料差異）；"
              "截止日相同也不保證資料相同")
        print(f"{'版本':<8}{'日期':<12}{'截止日':<12}{'合池PF淨':>9}{'賺賠比':>7}{'勝率%':>7}"
              f"{'交易':>8}{'Δ PF':>9}  說明")
        print("-" * 108)
        prev_pf = prev_cutoff = None
        for r in rows:
            pf = r["pool_pf_net"]
            delta = ""
            if prev_pf is not None and pf is not None:
                delta = f"{pf - prev_pf:+.4f}" + ("*" if r["data_cutoff"] != prev_cutoff else " ")
            pf_s = f"{pf:.4f}" if pf is not None else "—"
            pay_s = f"{r['pool_payoff']:.2f}" if r["pool_payoff"] is not None else "—"
            win_s = f"{r['pool_win_pct']:.1f}" if r["pool_win_pct"] is not None else "—"
            n_s = f"{r['pool_n']:,}" if r["pool_n"] else "—"
            print(f"{r['version_id']:<8}{r['date']:<12}{r['data_cutoff'] or '—':<12}{pf_s:>9}"
                  f"{pay_s:>7}{win_s:>7}{n_s:>8}{delta:>9}  {r['summary'] or ''}")
            if pf is not None:
                prev_pf, prev_cutoff = pf, r["data_cutoff"]
    finally:
        conn.close()


def cmd_show(args: argparse.Namespace) -> None:
    """Full metric table for one version."""
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute("SELECT * FROM versions WHERE version_id = ?", (args.version_id,))
        v = cur.fetchone()
        if v is None:
            print(f"版本 {args.version_id} 不存在", file=sys.stderr)
            sys.exit(1)

        print(f"版本：{v['version_id']}  日期：{v['date']}  成本假設：{v['cost_pct']*100:.1f}%")
        print(f"說明：{v['summary'] or ''}")
        print(f"快照：{v['snapshot_path'] or ''}\n")

        cur.execute("SELECT * FROM metrics WHERE version_id = ? ORDER BY signal",
                    (args.version_id,))
        rows = cur.fetchall()
        if not rows:
            print("無指標資料")
            return

        labels = {k: lab for k, lab, _ in SIGNALS}

        print("【目標 1+3】勝率 + 交易質量")
        print(f"{'訊號':<8}{'方向':<5}{'交易':>7}{'勝率%':>7}{'毛均%':>7}{'淨均%':>7}"
              f"{'PF毛':>6}{'PF淨':>6}{'持倉':>5}")
        print("-" * 65)
        for r in rows:
            mk = "(!)" if r["pf_net"] < 1.0 else "   "
            print(f"{labels[r['signal']]:<8}{r['side']:<5}{r['n_trades']:>7}"
                  f"{r['win_pct']:>7.1f}{r['avg_raw']:>+7.2f}{r['avg_net']:>+7.2f}"
                  f"{r['pf_raw']:>6.2f}{r['pf_net']:>6.2f} {mk}{r['avg_hold']:>5.0f}")

        print("\n【目標 2】左尾右尾 + 連續回撤")
        print(f"{'訊號':<8}{'最大獲利%':>10}{'最大虧損%':>10}{'贏均%':>7}{'輸均%':>7}"
              f"{'回撤毛':>10}{'回撤淨':>10}")
        print("-" * 70)
        for r in rows:
            print(f"{labels[r['signal']]:<8}{r['max_win']:>+10.1f}{r['max_loss']:>+10.1f}"
                  f"{r['win_avg']:>+7.2f}{r['loss_avg']:>+7.2f}"
                  f"{r['mdd_raw']:>10.1f}{r['mdd_net']:>10.1f}")
    finally:
        conn.close()


def cmd_diff(args: argparse.Namespace) -> None:
    """Side-by-side metric diff between two versions."""
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT a.signal, a.side,
                   a.win_pct AS a_win, b.win_pct AS b_win,
                   a.avg_net AS a_avg, b.avg_net AS b_avg,
                   a.pf_net  AS a_pf,  b.pf_net  AS b_pf,
                   a.max_loss AS a_ml, b.max_loss AS b_ml,
                   a.mdd_net AS a_mdd, b.mdd_net AS b_mdd,
                   a.n_trades AS a_n, b.n_trades AS b_n
            FROM metrics a
            JOIN metrics b ON a.signal = b.signal
            WHERE a.version_id = ? AND b.version_id = ?
            ORDER BY a.signal
        """, (args.version_a, args.version_b))
        rows = cur.fetchall()
        if not rows:
            print(f"找不到 {args.version_a} 或 {args.version_b} 的共同訊號", file=sys.stderr)
            sys.exit(1)

        labels = {k: lab for k, lab, _ in SIGNALS}
        a, b = args.version_a, args.version_b
        print(f"diff {a} → {b}  (Δ = b - a)\n")
        print(f"{'訊號':<8}{'方向':<5}{'交易Δ':>8}{'勝率Δ':>8}{'淨均Δ':>8}"
              f"{'PF淨Δ':>8}{'最大虧Δ':>10}{'回撤淨Δ':>10}")
        print("-" * 70)
        for r in rows:
            d_n = r["b_n"] - r["a_n"]
            d_win = r["b_win"] - r["a_win"]
            d_avg = r["b_avg"] - r["a_avg"]
            d_pf = r["b_pf"] - r["a_pf"]
            d_ml = r["b_ml"] - r["a_ml"]
            d_mdd = r["b_mdd"] - r["a_mdd"]
            print(f"{labels[r['signal']]:<8}{r['side']:<5}{d_n:>+8d}{d_win:>+8.1f}"
                  f"{d_avg:>+8.2f}{d_pf:>+8.2f}{d_ml:>+10.1f}{d_mdd:>+10.1f}")
    finally:
        conn.close()


def cmd_tdiff(args: argparse.Namespace) -> None:
    """Per-trade diff between two versions or output folders (see _trade_diff)."""
    from signal_backtest._trade_diff import run_tdiff

    conn = _connect()
    try:
        cur = conn.cursor()
        rows = {}
        for vid in (args.version_a, args.version_b):
            if Path(vid).is_dir():  # a run that was not archived
                pool = compute_pool(Path(vid)) or {}
                rows[vid] = dict(snapshot_path=vid, cost_pct=COST_PCT,
                                 data_cutoff=pool.get("data_cutoff"))
                continue
            cur.execute("SELECT snapshot_path, cost_pct, data_cutoff FROM versions "
                        "WHERE version_id = ?", (vid,))
            r = cur.fetchone()
            if r is None:
                print(f"{vid} 不是已歸檔的版本，也不是既有資料夾", file=sys.stderr)
                sys.exit(1)
            if not r["snapshot_path"]:
                print(f"版本 {vid} 無 snapshot_path，無法讀 trades.parquet",
                      file=sys.stderr)
                sys.exit(1)
            rows[vid] = r
    finally:
        conn.close()

    ra, rb = rows[args.version_a], rows[args.version_b]
    run_tdiff(Path(ra["snapshot_path"]), Path(rb["snapshot_path"]),
              args.version_a, args.version_b,
              ra["cost_pct"], rb["cost_pct"],
              signal=args.signal, all_signals=args.all_signals)

    # Printed last: with a different data window, trades still open at its end
    # differ even for a signal nobody touched.
    cut_a, cut_b = ra["data_cutoff"], rb["data_cutoff"]
    warning = ""
    if not (cut_a and cut_b) or cut_a != cut_b:
        reason = "兩版不同" if cut_a and cut_b else "無法確認兩版相同"
        warning = f"  ⚠ {reason}，未平倉交易會讓沒改的訊號也判「否」"
    print(f"\n資料截止：{args.version_a} {cut_a or '未記錄'}"
          f"｜{args.version_b} {cut_b or '未記錄'}{warning}")


def cmd_delete(args: argparse.Namespace) -> None:
    """Remove a version (cascades to its metrics)."""
    conn = _connect()
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        cur = conn.cursor()
        cur.execute("DELETE FROM metrics WHERE version_id = ?", (args.version_id,))
        cur.execute("DELETE FROM versions WHERE version_id = ?", (args.version_id,))
        conn.commit()
        print(f"已刪除 {args.version_id}")
    finally:
        conn.close()


# ── Sweeps sub-commands ───────────────────────────────────────────────────────


def cmd_sweeps_list(args: argparse.Namespace) -> None:
    """List recorded sweep runs, optionally filtered by signal."""
    conn = _connect()
    try:
        cur = conn.cursor()
        if getattr(args, "signal", None):
            cur.execute(
                "SELECT * FROM sweeps WHERE signal = ? ORDER BY sweep_id",
                (args.signal,),
            )
        else:
            cur.execute("SELECT * FROM sweeps ORDER BY sweep_id")
        rows = cur.fetchall()
        if not rows:
            print("尚無任何 sweep 紀錄")
            return
        print(f"{'ID':>4}  {'日期':<12}{'訊號':<10}{'名稱':<28}{'params 描述':<24}  結論")
        print("-" * 100)
        for r in rows:
            conclusion = r["conclusion"] if r["conclusion"] else "⚠未結論"
            print(
                f"{r['sweep_id']:>4}  {r['date']:<12}{r['signal']:<10}"
                f"{r['name']:<28}{r['param_desc']:<24}  {conclusion}"
            )
    finally:
        conn.close()


def cmd_sweeps_show(args: argparse.Namespace) -> None:
    """Show all grid points for one sweep run."""
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute("SELECT * FROM sweeps WHERE sweep_id = ?", (args.sweep_id,))
        s = cur.fetchone()
        if s is None:
            print(f"sweep_id {args.sweep_id} 不存在", file=sys.stderr)
            sys.exit(1)
        print(
            f"sweep_id={s['sweep_id']}  date={s['date']}  signal={s['signal']}"
            f"  name={s['name']}"
        )
        print(f"param_desc: {s['param_desc']}")
        print(f"baseline_version: {s['baseline_version'] or '(none)'}")
        print(f"detail_path: {s['detail_path'] or '(none)'}")
        print(f"conclusion: {s['conclusion'] or '(未結論)'}\n")

        cur.execute(
            "SELECT * FROM sweep_points WHERE sweep_id = ? ORDER BY grid_idx",
            (args.sweep_id,),
        )
        pts = cur.fetchall()
        if not pts:
            print("無 grid 點資料")
            return
        pw = max(len(r["params"]) for r in pts) + 1
        print(
            f"{'#':>3} {'params':<{pw}} {'交易':>6} {'勝率%':>6} {'PF淨':>8}"
            f" {'前半PF':>8} {'後半PF':>8} {'淨均%':>7} {'最大虧%':>8}  flag"
        )
        for r in pts:
            if r["n_trades"] == 0 or r["n_trades"] is None:
                print(f"{r['grid_idx']:>3} {r['params']:<{pw}} {0:>6}  (no trades)")
                continue
            flag = "⚠時間不均" if r["uneven_flag"] else ""
            pf_s = "inf" if r["pf_net"] is None or r["pf_net"] == float("inf") else f"{r['pf_net']:.4f}"
            h1_s = "inf" if r["pf_net_h1"] is None or r["pf_net_h1"] == float("inf") else (f"{r['pf_net_h1']:.4f}" if r["pf_net_h1"] is not None else "—")
            h2_s = "inf" if r["pf_net_h2"] is None or r["pf_net_h2"] == float("inf") else (f"{r['pf_net_h2']:.4f}" if r["pf_net_h2"] is not None else "—")
            ml_s = f"{r['max_loss']:.1f}" if r["max_loss"] is not None else "—"
            avg_s = f"{r['avg_net']:.3f}" if r["avg_net"] is not None else "—"
            print(
                f"{r['grid_idx']:>3} {r['params']:<{pw}} {r['n_trades']:>6}"
                f" {r['win_pct']:>6.1f} {pf_s:>8}"
                f" {h1_s:>8} {h2_s:>8} {avg_s:>7} {ml_s:>8}  {flag}"
            )
    finally:
        conn.close()


def cmd_sweeps_conclude(args: argparse.Namespace) -> None:
    """Fill in the conclusion field for a sweep run."""
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute("SELECT sweep_id FROM sweeps WHERE sweep_id = ?", (args.sweep_id,))
        if cur.fetchone() is None:
            print(f"sweep_id {args.sweep_id} 不存在", file=sys.stderr)
            sys.exit(1)
        cur.execute(
            "UPDATE sweeps SET conclusion = ? WHERE sweep_id = ?",
            (args.text, args.sweep_id),
        )
        conn.commit()
        print(f"sweep {args.sweep_id} 結論已更新：{args.text}")
    finally:
        conn.close()


def cmd_sweeps_delete(args: argparse.Namespace) -> None:
    """Delete a sweep run and all its grid points (manual double-delete, no CASCADE)."""
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute("SELECT sweep_id FROM sweeps WHERE sweep_id = ?", (args.sweep_id,))
        if cur.fetchone() is None:
            print(f"sweep_id {args.sweep_id} 不存在", file=sys.stderr)
            sys.exit(1)
        cur.execute("DELETE FROM sweep_points WHERE sweep_id = ?", (args.sweep_id,))
        pts_deleted = cur.rowcount
        cur.execute("DELETE FROM sweeps WHERE sweep_id = ?", (args.sweep_id,))
        conn.commit()
        print(f"已刪除 sweep {args.sweep_id}（sweep_points {pts_deleted} 列）")
    finally:
        conn.close()


# ── Entry point ──────────────────────────────────────────────────────────────


def main() -> None:
    p = argparse.ArgumentParser(description="Signal-factory version history")
    sub = p.add_subparsers(dest="cmd", required=True)

    p_add = sub.add_parser("add", help="新增一版（從 scan_dir 讀 trades.parquet）")
    p_add.add_argument("version_id", help="版本識別 (e.g. v1)")
    p_add.add_argument("summary", help="一句話描述這版改了什麼")
    p_add.add_argument("--scan-dir", help=f"trades.parquet 來源 (default: {DEFAULT_SCAN_DIR})")
    p_add.add_argument("--snapshot", help="歸檔 snapshot 路徑 (預設用 scan_dir)")
    p_add.set_defaults(func=cmd_add)

    p_list = sub.add_parser("list", help="列出所有版本")
    p_list.set_defaults(func=cmd_list)

    p_show = sub.add_parser("show", help="顯示單一版本完整指標")
    p_show.add_argument("version_id")
    p_show.set_defaults(func=cmd_show)

    p_diff = sub.add_parser("diff", help="比對兩版差異")
    p_diff.add_argument("version_a")
    p_diff.add_argument("version_b")
    p_diff.set_defaults(func=cmd_diff)

    p_tdiff = sub.add_parser("tdiff", help="逐筆交易 diff + 受害股報告")
    p_tdiff.add_argument("version_a", help="版本號，或還沒歸檔的輸出資料夾")
    p_tdiff.add_argument("version_b", help="同上")
    g = p_tdiff.add_mutually_exclusive_group(required=True)
    g.add_argument("--signal", help="單一訊號 (e.g. pick)")
    g.add_argument("--all-signals", action="store_true",
                   help="兩版皆有 trades.parquet 的訊號逐一輸出")
    p_tdiff.set_defaults(func=cmd_tdiff)

    p_del = sub.add_parser("delete", help="刪除一版")
    p_del.add_argument("version_id")
    p_del.set_defaults(func=cmd_delete)

    # ── sweeps sub-commands ───────────────────────────────────────────────────
    p_sw = sub.add_parser("sweeps", help="sweep 封存管理（list/show/conclude/delete）")
    sw_sub = p_sw.add_subparsers(dest="sw_cmd", required=True)

    p_sw_list = sw_sub.add_parser("list", help="列出所有 sweep 紀錄")
    p_sw_list.add_argument("--signal", help="只顯示此訊號的 sweep")
    p_sw_list.set_defaults(func=cmd_sweeps_list)

    p_sw_show = sw_sub.add_parser("show", help="顯示單筆 sweep 所有 grid 點")
    p_sw_show.add_argument("sweep_id", type=int)
    p_sw_show.set_defaults(func=cmd_sweeps_show)

    p_sw_conclude = sw_sub.add_parser("conclude", help="為 sweep 填寫結論")
    p_sw_conclude.add_argument("sweep_id", type=int)
    p_sw_conclude.add_argument("text", help="結論文字")
    p_sw_conclude.set_defaults(func=cmd_sweeps_conclude)

    p_sw_del = sw_sub.add_parser("delete", help="刪除 sweep（含所有 grid 點）")
    p_sw_del.add_argument("sweep_id", type=int)
    p_sw_del.set_defaults(func=cmd_sweeps_delete)

    args = p.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
