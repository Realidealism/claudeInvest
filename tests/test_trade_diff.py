"""`tdiff` must say whether two trades files hold exactly the same trades.

The pnl tolerance of the changed/unchanged counts (0.01 pp) and the columns it
ignores (exit date, prices, defense history) must not leak into that verdict.
"""
from argparse import Namespace
from datetime import date

import numpy as np
import pandas as pd
import pytest

from signal_backtest import _trade_diff as td
from signal_backtest import _versions as ver

COST = 0.00471


def _trades():
    d1, d2, d3 = date(2024, 3, 1), date(2024, 3, 4), date(2024, 3, 5)
    return pd.DataFrame({
        "股票代號": ["1101", "1102", "2330"],
        "股票名稱": ["甲", "乙", "丙"],
        "方向": ["做多"] * 3,
        "進場日期": [d1, d1, d2],
        "進場價": [10.0, 20.0, 700.0],
        "出場日期": [d2, d3, d3],
        "出場價": [11.0, 19.0, 710.0],
        "出場原因": ["防守價觸發", None, "防守價觸發"],
        "持倉天數": [1, 2, 1],
        "報酬率": [0.1, -0.05, 710.0 / 700.0 - 1],
        "防守價變化": [[{"原因": "進場初始", "日期": d1, "防守價": 9.5}], [],
                  [{"原因": "進場初始", "日期": d2, "防守價": 690.0}]],
    })


def _save(root, df, signal="pick"):
    (root / signal).mkdir(parents=True, exist_ok=True)
    df.to_parquet(root / signal / "trades.parquet", index=False)
    return root


def _verdict(tmp_path, capsys, new):
    a, b = _save(tmp_path / "a", _trades()), _save(tmp_path / "b", new)
    td.run_tdiff(a, b, "v1", "v2", COST, COST, signal="pick")
    lines = [ln for ln in capsys.readouterr().out.splitlines() if "逐筆完全相同" in ln]
    assert len(lines) == 1
    return lines[0]


def test_row_order_does_not_matter(tmp_path, capsys):
    line = _verdict(tmp_path, capsys, _trades().iloc[[2, 0, 1]])
    assert "逐筆完全相同：是（3 筆）" in line


def test_byte_identical_files_are_flagged(tmp_path, capsys):
    """A rerun writes rows in another order; the same bytes suggest a leftover file."""
    line = _verdict(tmp_path, capsys, _trades())
    assert "逐筆完全相同：是（3 筆；⚠ 兩檔位元組相同，可能是沒重跑的舊檔）" in line


def _one_ulp(df):
    df.loc[1, "報酬率"] = np.nextafter(df.loc[1, "報酬率"], 1.0)


def _exit_date(df):
    df.loc[0, "出場日期"] = date(2024, 3, 6)


def _entry_price(df):
    df.loc[2, "進場價"] = 700.5


def _defense_history(df):
    df.at[2, "防守價變化"] = [{"原因": "進場初始", "日期": date(2024, 3, 4), "防守價": 690.5}]


@pytest.mark.parametrize("change", [_one_ulp, _exit_date, _entry_price, _defense_history])
def test_a_difference_the_counts_ignore_is_still_a_difference(tmp_path, capsys, change):
    new = _trades()
    change(new)
    line = _verdict(tmp_path, capsys, new)
    assert "逐筆完全相同：否（僅 v1 有 1 列，僅 v2 有 1 列）" in line


def test_a_repeated_trade_is_a_difference(tmp_path, capsys):
    new = pd.concat([_trades(), _trades().iloc[[0]]])
    assert "逐筆完全相同：否（僅 v1 有 0 列，僅 v2 有 1 列）" in _verdict(tmp_path, capsys, new)


def test_a_different_column_set_is_named(tmp_path, capsys):
    line = _verdict(tmp_path, capsys, _trades().drop(columns="防守價變化"))
    assert "逐筆完全相同：否（欄位不同：防守價變化）" in line


def test_all_signals_ends_with_one_summary_line(tmp_path, capsys):
    a, b = tmp_path / "a", tmp_path / "b"
    changed = _trades()
    _exit_date(changed)
    for sig in ("pick", "buy", "sell"):
        _save(a, _trades(), sig)
    _save(b, _trades().iloc[::-1], "pick")
    _save(b, changed, "buy")
    _save(b, _trades(), "sell")
    td.run_tdiff(a, b, "v1", "v2", COST, COST, all_signals=True)
    last = capsys.readouterr().out.rstrip().splitlines()[-1]
    assert last == ("【逐筆完全相同】（只比內容，不證明重跑過）是：pick｜⚠ 位元組相同，可能沒重跑：sell｜否：buy"
                    "｜未比：touch, buy_flee, sell_flee, unified_long, unified_short")


@pytest.mark.parametrize("cutoffs, expected", [
    (("2026-10-21", "2026-10-21"), "資料截止：v1 2026-10-21｜v2 2026-10-21"),
    (("2026-10-20", "2026-10-21"), "資料截止：v1 2026-10-20｜v2 2026-10-21"
     "  ⚠ 兩版不同，未平倉交易會讓沒改的訊號也判「否」"),
    ((None, "2026-10-21"), "資料截止：v1 未記錄｜v2 2026-10-21"
     "  ⚠ 無法確認兩版相同，未平倉交易會讓沒改的訊號也判「否」"),
], ids=["same", "different", "unknown"])
def test_the_command_ends_with_both_data_cutoffs(tmp_path, capsys, monkeypatch, cutoffs, expected):
    monkeypatch.setattr(ver, "DB_PATH", tmp_path / "versions.db")
    conn = ver._connect()
    with conn:
        for vid, cutoff in zip(("v1", "v2"), cutoffs):
            conn.execute("INSERT INTO versions (version_id, date, snapshot_path, cost_pct, data_cutoff) "
                         "VALUES (?, '2026-10-22', ?, ?, ?)",
                         (vid, str(_save(tmp_path / vid, _trades())), COST, cutoff))
    conn.close()
    ver.cmd_tdiff(Namespace(version_a="v1", version_b="v2", signal="pick", all_signals=False))
    assert capsys.readouterr().out.rstrip().splitlines()[-1] == expected


def _output_folder(root, last_exit=date(2024, 3, 5)):
    trades = _trades().iloc[::-1]
    trades.loc[2, "出場日期"] = last_exit
    for sig in td.ALL_SIGNALS:
        _save(root, trades, sig)
    return str(root)


def test_the_command_takes_two_output_folders(tmp_path, capsys, monkeypatch):
    """A controlled comparison is two runs that were never archived."""
    monkeypatch.setattr(ver, "DB_PATH", tmp_path / "versions.db")
    a = _output_folder(tmp_path / "a")
    b = _output_folder(tmp_path / "b", date(2024, 3, 6))
    ver.cmd_tdiff(Namespace(version_a=a, version_b=b, signal=None, all_signals=True))
    *_, summary, cutoffs = [ln for ln in capsys.readouterr().out.splitlines() if ln]
    assert summary.endswith(f"否：{', '.join(td.ALL_SIGNALS)}｜未比：（無）")
    assert cutoffs.startswith(f"資料截止：{a} 2024-03-05｜{b} 2024-03-06  ⚠ 兩版不同")


def test_the_command_takes_a_version_and_a_folder(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(ver, "DB_PATH", tmp_path / "versions.db")
    conn = ver._connect()
    with conn:
        conn.execute("INSERT INTO versions (version_id, date, snapshot_path, cost_pct, data_cutoff) "
                     "VALUES ('v1', '2026-10-22', ?, ?, '2024-03-05')",
                     (str(_save(tmp_path / "v1", _trades())), COST))
    conn.close()
    folder = _output_folder(tmp_path / "new")
    ver.cmd_tdiff(Namespace(version_a="v1", version_b=folder, signal="pick", all_signals=False))
    out = capsys.readouterr().out
    assert "逐筆完全相同：是（3 筆）" in out
    assert f"v1={COST * 100:.2f}% vs {folder}={ver.COST_PCT * 100:.2f}%" in out
    assert out.rstrip().splitlines()[-1] == f"資料截止：v1 2024-03-05｜{folder} 2024-03-05"


def test_a_name_that_is_neither_a_version_nor_a_folder(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(ver, "DB_PATH", tmp_path / "versions.db")
    missing = str(tmp_path / "missing")
    with pytest.raises(SystemExit):
        ver.cmd_tdiff(Namespace(version_a=missing, version_b=missing, signal="pick", all_signals=False))
    assert capsys.readouterr().err.strip() == f"{missing} 不是已歸檔的版本，也不是既有資料夾"
