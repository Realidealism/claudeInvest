"""The intraday probe on a day the sweeper has written nothing.

It used to take "no rows for today" for a holiday or a slow first tick and
stay silent. On 2026-09-04 every E.Sun sweep failed from the open and the
first quote landed at 11:34; fifteen probes from 09:10 to 11:30 said ok.

No database, no Telegram, no file under logs/: the query helper answers from
`state` and the once-a-day marker lives in tmp_path.
"""
from datetime import date, datetime, timedelta
from functools import partial

import pytest

import telegram_bot.health_check as hc
from intraday import sweeper

TODAY = date(2026, 9, 4)
NEVER_STARTED = ("[健康檢查] 盤中 sweeper 停擺：開盤至今 intraday_quotes 沒有今天的資料"
                 "（若今天臨時休市可忽略）")


@pytest.fixture
def probe(monkeypatch, tmp_path):
    """probe(hh, mm) runs the intraday probe at that time; the messages sent
    so far are in probe.sent, what the quotes table holds in probe.state."""
    sent = []
    state = {"traded": date(2026, 9, 3), "updated": None, "closed": False, "online": True}
    clock = {}

    def scalar(sql, params=()):
        assert "tw.intraday_quotes" in sql, sql
        return state["traded"] if "MAX(trade_date)" in sql else state["updated"]

    marker = str(tmp_path / "alerted")
    for name in ("_already_alerted", "_mark_alerted", "_clear_alerted"):
        monkeypatch.setattr(hc, name, partial(getattr(hc, name), sentinel=marker))
    monkeypatch.setattr(hc, "_scalar", scalar)
    monkeypatch.setattr(hc, "now_tpe", lambda: clock["now"])
    monkeypatch.setattr(hc, "is_market_closed", lambda d: state["closed"])
    monkeypatch.setattr(hc, "_check_snapshot", lambda now, today: 0)
    monkeypatch.setattr(hc, "send_sync",
                        lambda text, **kw: state["online"] and (sent.append(text) or True))

    def run(hh, mm):
        clock["now"] = datetime(2026, 9, 4, hh, mm, tzinfo=hc.TPE_TZ)
        return hc.run_intraday()

    run.sent, run.state = sent, state
    return run


def _quotes_at(hh, mm):
    return {"traded": TODAY, "updated": datetime(2026, 9, 4, hh, mm, tzinfo=hc.TPE_TZ)}


def test_no_quotes_yet_at_the_open_is_not_a_failure(probe):
    assert probe(9, 0) == 0
    assert probe(9, 9) == 0
    assert probe.sent == []


@pytest.mark.parametrize("traded", [date(2026, 9, 3), None])   # yesterday's rows, empty table
def test_no_quotes_by_the_due_time_alerts_once(probe, traded):
    probe.state["traded"] = traded
    assert probe(9, 10) == 1
    assert probe.sent == [NEVER_STARTED]
    # still down: the run keeps failing, the message is not repeated
    assert probe(9, 20) == 1
    assert probe(11, 30) == 1
    assert probe.sent == [NEVER_STARTED]


def test_an_alert_that_could_not_be_sent_is_tried_again(probe):
    # On 2026-09-04 Telegram could not be reached at 08:30 and 11:50 either.
    probe.state["online"] = False
    assert probe(9, 10) == 1
    assert probe.sent == []
    probe.state["online"] = True
    assert probe(9, 20) == 1
    assert probe(9, 30) == 1
    assert probe.sent == [NEVER_STARTED]


def test_a_feed_that_starts_late_re_arms_the_alert(probe):
    probe(9, 10)
    probe.state.update(_quotes_at(9, 30))
    assert probe(9, 30) == 0
    assert probe(9, 40) == 1                       # then stops mid-session
    assert probe.sent == [
        NEVER_STARTED,
        "[健康檢查] 盤中 sweeper 停擺：intraday_quotes 已 10 分鐘未更新",
    ]


def test_quotes_that_arrive_on_time_say_nothing(probe):
    probe.state.update(_quotes_at(9, 10))
    assert probe(9, 10) == 0
    assert probe.sent == []


def test_a_closed_day_without_quotes_says_nothing(probe):
    probe.state["closed"] = True
    assert probe(9, 10) == 0
    assert probe.sent == []


def test_the_sweeper_has_time_to_record_a_closure_first():
    # On an unscheduled closure nothing is written either; what tells the two
    # apart is the row the sweeper adds at its own decision time.
    def at(t):
        return datetime.combine(TODAY, t)
    assert at(hc._FIRST_QUOTES_DUE) - at(sweeper._CLOSURE_DECISION_TIME) >= timedelta(minutes=5)
