"""A health check that cannot finish is reported, once, and never blocks the next.

Without a database both checks used to end as a line in logs/health_check.log
and nothing else: on 2026-10-23 seven intraday runs in a row crashed unnoticed.
A database that accepts connections and then goes silent was worse, because
Task Scheduler starts no run while the previous one is alive.

No database, no Telegram, no file under logs/: the checks are replaced or fail
at their first query, and the sentinel files live in tmp_path.
"""
import threading
from datetime import date, datetime

import psycopg2
import pytest

import telegram_bot.health_check as hc

FRIDAY, MONDAY = date(2026, 9, 4), date(2026, 9, 7)
DB_DOWN = psycopg2.OperationalError("connection refused")
BUG = psycopg2.errors.UndefinedColumn('column "source" does not exist')

UNREACHABLE = "資料庫連不上或出錯（OperationalError）"
CRASHED = "程式出錯（UndefinedColumn）"
STUCK = "超過 5 分鐘沒有做完，多半是資料庫沒有回應"

ALERT = {
    "intraday": "[健康檢查] 盤中健檢沒有做完：{}。目前無法確認盤中報價和評分有沒有在更新",
    "daily": "[健康檢查] 每日健檢沒有做完：{}。今天的檢查都還沒有結果，"
             "恢復後請手動執行 C:\\Claude\\Invest\\health_check.bat daily",
}
NAME = {"intraday": "盤中健檢", "daily": "每日健檢"}
MODES = pytest.mark.parametrize("mode", ["intraday", "daily"])


@pytest.fixture
def run(monkeypatch, tmp_path):
    """run(mode, hh, mm) starts one health check; the messages delivered so far
    are in run.sent. run.state holds what the check does (an exit code to
    return, an exception to raise) and whether Telegram is reachable."""
    sent, clock = [], {}
    state = {"check": 0, "online": True}
    files = {"intraday": tmp_path / "intraday", "daily": tmp_path / "daily"}

    def check():
        if isinstance(state["check"], Exception):
            raise state["check"]
        return state["check"]

    for name in ("_SENTINEL", "_SENTINEL_SNAPSHOT"):
        monkeypatch.setattr(hc, name, str(tmp_path / name))
    monkeypatch.setattr(hc, "_SENTINEL_INTRADAY_RUN", str(files["intraday"]))
    monkeypatch.setattr(hc, "_SENTINEL_DAILY_RUN", str(files["daily"]))
    monkeypatch.setattr(hc, "run_intraday", check)
    monkeypatch.setattr(hc, "run_daily", check)
    monkeypatch.setattr(hc, "now_tpe", lambda: clock["now"])
    monkeypatch.setattr(hc, "send_sync",
                        lambda text, **kw: state["online"] and (sent.append(text) or True))

    def start(mode, hh, mm, day=FRIDAY):
        clock["now"] = datetime(day.year, day.month, day.day, hh, mm, tzinfo=hc.TPE_TZ)
        return hc.main([mode])

    start.sent, start.state, start.files = sent, state, files
    return start


@pytest.fixture
def out_of_time(monkeypatch):
    """The check never gets to run before its time is up; the limits that were
    asked for are in the returned list."""
    limits = []

    class Stuck:
        def __init__(self, target, daemon):
            assert daemon, "a stuck thread would keep the process alive"

        def start(self):
            pass

        def join(self, limit):
            limits.append(limit)

    monkeypatch.setattr(hc.threading, "Thread", Stuck)
    return limits


# ── finished: nothing changes ─────────────────────────

@MODES
@pytest.mark.parametrize("code", [0, 1])       # 1: the check found something and said so itself
def test_a_finished_check_keeps_its_exit_code_and_adds_no_message(run, mode, code):
    run.state["check"] = code
    assert run(mode, 9, 10) == code
    assert run.sent == []
    assert not run.files[mode].exists()


# ── not finished ──────────────────────────────

@MODES
@pytest.mark.parametrize("failure, cause", [
    (DB_DOWN, UNREACHABLE),
    (psycopg2.InterfaceError("connection already closed"), "資料庫連不上或出錯（InterfaceError）"),
    (BUG, CRASHED),
    (KeyError("x"), "程式出錯（KeyError）"),
])
def test_a_check_that_crashes_is_reported_once(run, mode, failure, cause, capfd):
    run.state["check"] = failure
    assert run(mode, 9, 10) == 1
    assert run.sent == [ALERT[mode].format(cause)]
    assert type(failure).__name__ in capfd.readouterr().err    # the traceback still reaches the log
    assert run(mode, 9, 20) == 1
    assert len(run.sent) == 1


@MODES
def test_a_check_that_runs_out_of_time_is_reported_once(run, mode, out_of_time):
    assert run(mode, 9, 10) == 1
    assert run(mode, 9, 20) == 1
    assert run.sent == [ALERT[mode].format(STUCK)]
    assert out_of_time == [300, 300]


@MODES
def test_a_blocked_check_does_not_block_the_report(run, mode, monkeypatch, capfd):
    release = threading.Event()
    monkeypatch.setattr(hc, "run_" + mode, lambda: release.wait(5))
    monkeypatch.setattr(hc, "_CHECK_LIMIT_S", 0.2)
    try:
        assert run(mode, 9, 10) == 1
        assert not release.is_set()
        assert len(run.sent) == 1
        assert "most recent call first" in capfd.readouterr().err    # where it was stuck
    finally:
        release.set()


def test_the_process_is_gone_before_the_next_run():
    # Every ten minutes; what is left after the check is for sending the alert.
    assert hc._CHECK_LIMIT_S == 300
    assert hc._PROCESS_LIMIT_S == 480


# ── delivery ────────────────────────────────

@MODES
def test_an_undelivered_report_is_tried_again(run, mode):
    run.state.update(check=DB_DOWN, online=False)
    assert run(mode, 9, 10) == 1
    run.state["online"] = True
    assert run(mode, 9, 20) == 1
    run.state["check"] = 0
    assert run(mode, 9, 30) == 0
    assert run.sent == [ALERT[mode].format(UNREACHABLE)]


@MODES
@pytest.mark.parametrize("code", [0, 1])
def test_a_failure_nobody_heard_about_is_reported_after_recovery(run, mode, code):
    run.state.update(check=DB_DOWN, online=False)
    assert run(mode, 9, 10) == 1
    assert run(mode, 9, 20) == 1
    run.state.update(check=code, online=True)
    assert run(mode, 9, 40) == code
    assert run(mode, 9, 50) == code
    assert run.sent == [f"[健康檢查] 補報：{NAME[mode]} 在 09-04 09:10 檢查時沒有做完，"
                        f"告警當時可能沒送達；09:40 檢查時已恢復"]


@MODES
def test_a_failure_after_a_recovery_is_reported_again(run, mode):
    run.state["check"] = DB_DOWN
    run(mode, 9, 10)
    run.state["check"] = 0
    run(mode, 9, 20)
    run.state["check"] = BUG
    run(mode, 9, 30)
    assert run.sent == [ALERT[mode].format(UNREACHABLE), ALERT[mode].format(CRASHED)]


@MODES
def test_the_next_day_is_reported_again(run, mode):
    run.state["check"] = DB_DOWN
    run(mode, 9, 10)
    run(mode, 9, 10, MONDAY)
    assert run.sent == [ALERT[mode].format(UNREACHABLE)] * 2


def test_the_two_checks_are_reported_separately(run):
    run.state["check"] = DB_DOWN
    assert run("daily", 8, 30) == 1
    assert run("intraday", 9, 0) == 1
    assert run.sent == [ALERT["daily"].format(UNREACHABLE), ALERT["intraday"].format(UNREACHABLE)]


@pytest.mark.parametrize("hh, mm", [(8, 50), (14, 0)])
def test_a_run_outside_the_session_is_no_recovery(run, hh, mm):
    run.state.update(check=DB_DOWN, online=False)
    assert run("intraday", 9, 10) == 1
    note = run.files["intraday"].read_text()
    run.state["online"] = True
    assert run("intraday", hh, mm) == 0        # would raise if the check ran
    assert run.sent == []
    assert run.files["intraday"].read_text() == note


# ── the real checks let a database failure through ─────────────────

@pytest.fixture
def no_database(run, monkeypatch):
    def down(*args, **kwargs):
        raise DB_DOWN
    real = {name: getattr(REAL, name) for name in ("run_intraday", "run_daily")}
    for name, function in real.items():
        monkeypatch.setattr(hc, name, function)
    monkeypatch.setattr(hc, "get_cursor", down)
    monkeypatch.setattr(hc, "is_market_closed", down)
    return run


class REAL:
    run_intraday = staticmethod(hc.run_intraday)
    run_daily = staticmethod(hc.run_daily)


@MODES
def test_the_real_check_without_a_database(no_database, mode):
    assert no_database(mode, 9, 10) == 1
    assert no_database.sent == [ALERT[mode].format(UNREACHABLE)]


def test_the_database_going_away_after_the_closure_lookup(no_database, monkeypatch):
    monkeypatch.setattr(hc, "is_market_closed", lambda d: False)
    assert no_database("intraday", 9, 10) == 1
    assert no_database.sent == [ALERT["intraday"].format(UNREACHABLE)]
