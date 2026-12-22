"""Tests for the daily check that scheduled tasks and services still have files behind them.

backup_monthly.bat and backup_monthly.py were lost on 2026-07-02 while the
monthly task kept its slot, and nothing reported it for three months. This
check follows each task and service to the file it starts, and through a batch
file to the Python it runs. A query that found nothing must read as a broken
check, never as a healthy machine.

Configuration is faked and files live in a temporary folder. No Task Scheduler,
no database, no Telegram.
"""
import base64
import json
import subprocess
from datetime import date, datetime
from pathlib import Path

import pytest

import telegram_bot.health_check as hc

REPO = Path(__file__).resolve().parent.parent
PYTHON = "python.exe"


def task(execute, arguments="", directory="", *, name="\\Invest\\Job", enabled=True, next_run=True):
    return {"kind": "task", "name": name, "enabled": enabled, "next": next_run,
            "host": "", "execute": str(execute), "arguments": arguments, "directory": str(directory)}


def service(execute, arguments="", directory="", *, host="", name="InvestThing", enabled=True):
    return {"kind": "service", "name": name, "enabled": enabled, "next": True,
            "host": str(host), "execute": str(execute), "arguments": arguments, "directory": str(directory)}


@pytest.fixture
def problems(monkeypatch):
    def check(*rows):
        monkeypatch.setattr(hc, "_launch_config", lambda: list(rows))
        return hc._launch_problems()
    return check


def bat(folder, *lines, name="job.bat"):
    path = folder / name
    path.write_text("\r\n".join(["@echo off", f"cd /d {folder}", *lines]), encoding="ascii", newline="")
    return path


def touch(folder, *names):
    for name in names:
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"")


# ── files named directly ─────────────────────────────

def test_everything_in_place_is_silent(tmp_path, problems):
    touch(tmp_path, "nssm.exe", "daemon.exe", "job.py")
    assert problems(
        task(bat(tmp_path, f"{PYTHON} job.py")),
        service(tmp_path / "daemon.exe", host=tmp_path / "nssm.exe"),
    ) == []


def test_missing_batch_file_is_reported(tmp_path, problems):
    gone = tmp_path / "backup_monthly.bat"
    assert problems(task(gone, name="\\Invest\\BackupMonthly")) == [f"排程 \\Invest\\BackupMonthly：{gone} 不存在"]


@pytest.mark.parametrize("quote", ["", '"'])
def test_a_path_with_a_space_works_with_and_without_quotes(tmp_path, problems, quote):
    folder = tmp_path / "Program Files"
    touch(folder, PYTHON)
    assert problems(task(f"{quote}{folder / PYTHON}{quote}", "gone.py", tmp_path)) == [
        f"排程 \\Invest\\Job：{tmp_path / 'gone.py'} 不存在"]


def test_missing_service_files_are_reported(tmp_path, problems):
    exe, host = tmp_path / "daemon.exe", tmp_path / "nssm.exe"
    assert problems(service(exe, host=host)) == [
        f"服務 InvestThing：{host} 不存在", f"服務 InvestThing：{exe} 不存在"]


def test_service_running_python_is_followed_to_its_script(tmp_path, problems):
    python = tmp_path / PYTHON
    touch(tmp_path, PYTHON)
    script = tmp_path / "run_live.py"
    row = service(python, f"{script} --paper", tmp_path)
    assert problems(row) == [f"服務 InvestThing：{script} 不存在"]
    touch(tmp_path, "run_live.py")
    assert problems(row) == []


def test_service_running_a_package_needs_its_main(tmp_path, problems):
    touch(tmp_path, PYTHON, "bot/__init__.py")
    row = service(tmp_path / PYTHON, "-m bot", tmp_path)
    assert problems(row) == [f"服務 InvestThing：{tmp_path / 'bot' / '__main__.py'} 不存在"]
    touch(tmp_path, "bot/__main__.py")
    assert problems(row) == []


# ── python started from inside a batch file ────────────────

@pytest.mark.parametrize("line, target", [
    ("python.exe backup_monthly.py >> logs\\x.log 2>&1", "backup_monthly.py"),
    ("python.exe -m scrapers.financials --quarterly", "scrapers/financials.py"),
    ("python.exe -u -m scrapers.financials", "scrapers/financials.py"),
    ("python.exe -X utf8 daily_report.py %1", "daily_report.py"),
])
def test_python_inside_a_batch_file_is_followed(tmp_path, problems, line, target):
    job = task(bat(tmp_path, line))
    assert problems(job) == [f"排程 \\Invest\\Job：{tmp_path / target} 不存在"]
    touch(tmp_path, target)
    assert problems(job) == []


def test_variables_and_a_later_cd_are_followed(tmp_path, problems):
    other = tmp_path / "other"
    other.mkdir()
    job = task(bat(tmp_path, "set PY=C:\\Python\\python.exe", f"set DIR={other}", '"%PY%" first.py',
                   "cd /d %DIR%", '"%PY%" second.py'))
    assert problems(job) == [f"排程 \\Invest\\Job：{tmp_path / 'first.py'} 不存在",
                             f"排程 \\Invest\\Job：{other / 'second.py'} 不存在"]


@pytest.mark.parametrize("lines", [
    ('cd /d "%~dp0"', "python.exe job.py"),
    ('python.exe "%~dp0job.py"',),
    ("cd /d {folder} || exit /b 1", "python.exe job.py"),
    ("cd /d {folder} >nul", "python.exe job.py"),
    ("cd /d %JOB_FOLDER%", "python.exe job.py"),
    ("cd /d {folder}", "cd", "python.exe job.py"),
    ("cd /d {folder} && python.exe job.py",),
])
def test_common_ways_to_change_folder(tmp_path, problems, monkeypatch, lines):
    monkeypatch.setenv("JOB_FOLDER", str(tmp_path))
    job = task(bat(tmp_path, "cd /d C:\\elsewhere", *(l.replace("{folder}", str(tmp_path)) for l in lines)))
    assert problems(job) == [f"排程 \\Invest\\Job：{tmp_path / 'job.py'} 不存在"]
    touch(tmp_path, "job.py")
    assert problems(job) == []


def test_lines_that_start_nothing_are_ignored(tmp_path, problems):
    assert problems(task(bat(
        tmp_path, "REM python.exe old.py", ":: python.exe older.py", "echo python.exe printed.py",
        "@REM python.exe oldest.py", "if not exist python.exe goto :failed", "exit /b 0"))) == []


def test_same_file_is_named_once_per_task(tmp_path, problems):
    assert len(problems(task(bat(tmp_path, "python.exe a.py one", "python.exe a.py two")))) == 1


# ── what is left out on purpose ────────────────────────

@pytest.mark.parametrize("row", [
    task("C:\\nowhere\\once.bat", next_run=False),
    task("C:\\nowhere\\off.bat", enabled=False),
    service("C:\\nowhere\\off.exe", enabled=False),
])
def test_disabled_or_never_due_again_is_left_out(problems, row):
    assert problems(row) == []


# ── the query itself ───────────────────────────────

def _powershell(monkeypatch, rows=None, code=0, stderr=b""):
    out = base64.b64encode(json.dumps(rows, ensure_ascii=False).encode("utf-8")) if rows is not None else b""
    monkeypatch.setattr(hc.subprocess, "run",
                        lambda cmd, **kw: subprocess.CompletedProcess(cmd, code, stdout=out, stderr=stderr))


def test_configuration_survives_the_console_encoding(monkeypatch):
    rows = [task("a.bat", name="\\盤後更新"), service("b.exe")]
    _powershell(monkeypatch, rows)
    assert hc._launch_config() == rows


@pytest.mark.parametrize("rows, missing", [
    ([], "排程"),
    ([task("a.bat")], "服務"),
    ([service("b.exe")], "排程"),
    ([task("a.bat", next_run=False), service("b.exe")], "排程"),
    ([task("a.bat"), service("b.exe", enabled=False)], "服務"),
])
def test_nothing_left_to_check_is_a_failure_not_a_pass(monkeypatch, rows, missing):
    _powershell(monkeypatch, rows)
    with pytest.raises(RuntimeError, match=missing):
        hc._launch_config()


def test_failed_query_is_reported_in_the_section(monkeypatch):
    _powershell(monkeypatch, code=1, stderr=b"Access is denied")
    section = hc._launch_section()
    assert section.startswith("排程與服務的啟動檔異常：\n- 檢查本身失敗：RuntimeError")
    assert "Access is denied" in section


def test_hanging_query_is_reported_in_the_section(monkeypatch):
    def hang(cmd, **kw):
        raise subprocess.TimeoutExpired(cmd, kw["timeout"])
    monkeypatch.setattr(hc.subprocess, "run", hang)
    assert hc._launch_section() == "排程與服務的啟動檔異常：\n- 檢查本身失敗：RuntimeError: 查詢超過 60 秒"


# ── the daily message ────────────────────────────────

@pytest.fixture
def daily(monkeypatch):
    sent = []
    monkeypatch.setattr(hc, "_latest_trading_day", lambda: date(2026, 10, 5))
    monkeypatch.setattr(hc, "_scalar", lambda sql, params=(): date(2026, 10, 5) if "MAX(" in sql and "updated_at" not in sql
                        else datetime.now(hc.timezone.utc) if "updated_at" in sql else 0)
    monkeypatch.setattr(hc, "_dead_column_groups", lambda latest: [])
    monkeypatch.setattr(hc, "_stale_exes", lambda: [])
    monkeypatch.setattr(hc, "_calendar_gap", lambda today, latest: ([], latest))
    monkeypatch.setattr(hc, "_nightly_run_problems", lambda today: [])
    monkeypatch.setattr(hc, "_corporate_actions", lambda latest: [])
    monkeypatch.setattr(hc, "_backup_section", lambda now: None)
    monkeypatch.setattr(hc, "send_sync", lambda text, **kw: sent.append((text, kw)) or True)
    return sent


def test_files_in_place_leave_the_day_a_silent_ok(daily, monkeypatch, tmp_path):
    monkeypatch.setattr(hc, "_launch_config", lambda: [task(bat(tmp_path))])
    assert hc.run_daily() == 0
    assert len(daily) == 1 and "系統正常" in daily[0][0] and daily[0][1] == {"silent": True}


def test_a_lost_file_makes_the_day_unhealthy(daily, monkeypatch, tmp_path):
    gone = tmp_path / "lost.bat"
    monkeypatch.setattr(hc, "_launch_config", lambda: [task(gone)])
    assert hc.run_daily() == 1
    assert daily == [(f"[健康檢查] 排程與服務的啟動檔異常：\n- 排程 \\Invest\\Job：{gone} 不存在", {})]


def test_a_broken_check_does_not_cost_the_other_paragraphs(daily, monkeypatch):
    def boom():
        raise OSError("no powershell")
    monkeypatch.setattr(hc, "_stale_exes", lambda: ["a.exe 落後"])
    monkeypatch.setattr(hc, "_launch_config", boom)
    assert hc.run_daily() == 1
    assert "a.exe 落後" in daily[0][0] and "檢查本身失敗：OSError: no powershell" in daily[0][0]


# ── the real batch files ─────────────────────────────

@pytest.mark.parametrize("name, count", [
    ("backup_monthly.bat", 1),
    ("ftse_txf_update.bat", 1),
    ("health_check.bat", 1),
    ("intraday_publish.bat", 6),
    ("live_reconcile.bat", 2),
    ("run_affiliation_sweep.bat", 1),
    ("run_annual_report_sweep.bat", 1),
    ("run_conference_decks.bat", 2),
    ("run_financials_sweep.bat", 2),
    ("microtaiex-daytrade/ops/daily_report.bat", 2),
])
def test_the_scheduled_batch_files_are_understood(name, count):
    """A parser that recognised nothing would report nothing missing."""
    entries = hc._batch_entries(REPO / name, REPO)
    assert len(entries) == count
    assert [e for e in entries if not e.exists()] == []
