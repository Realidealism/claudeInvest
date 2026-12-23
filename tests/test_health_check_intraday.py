"""Outage alerts of the intraday probe: when they fire and whether they arrive.

It used to take "no rows for today" for a holiday or a slow first tick and
stay silent. On 2026-09-04 every E.Sun sweep failed from the open and the
first quote landed at 11:34; fifteen probes from 09:10 to 11:30 said ok. The
same day Telegram could not be reached at 08:30 and 11:50, and an alert that
was not delivered counted as given for the rest of the day.

No database, no Telegram, no file under logs/: the query helper answers from
`state` and the sentinel files live in tmp_path.
"""
from datetime import date, datetime, timedelta

import pytest

import telegram_bot.health_check as hc
from intraday import sweeper

TODAY = date(2026, 9, 4)
NEVER_STARTED = ("[健康檢查] 盤中 sweeper 停擺：開盤至今 intraday_quotes 沒有今天的資料"
                 "（若今天臨時休市可忽略）")


def _at(hh, mm, day=TODAY):
    return datetime(day.year, day.month, day.day, hh, mm, tzinfo=hc.TPE_TZ)


@pytest.fixture
def probe(monkeypatch, tmp_path):
    """probe(hh, mm) runs the intraday probe at that time; the messages
    delivered so far are in probe.sent. probe.state holds what the two tables
    contain (last write, None: nothing), the days recorded as closed and
    whether Telegram is reachable."""
    sent = []
    state = {"quotes": None, "snapshot": None, "closed": set(), "online": True}
    clock = {}

    def scalar(sql, params=()):
        last = state["quotes" if "tw.intraday_quotes" in sql else "snapshot"]
        assert "tw.intraday_quotes" in sql or "tw.score_snapshot_intraday" in sql, sql
        if "MAX(trade_date)" in sql or "MAX(snapshot_date)" in sql:
            return last and last.date()
        return last

    monkeypatch.setattr(hc, "_SENTINEL", str(tmp_path / "quotes"))
    monkeypatch.setattr(hc, "_SENTINEL_SNAPSHOT", str(tmp_path / "snapshot"))
    monkeypatch.setattr(hc, "_scalar", scalar)
    monkeypatch.setattr(hc, "now_tpe", lambda: clock["now"])
    monkeypatch.setattr(hc, "is_market_closed", lambda d: d in state["closed"])
    monkeypatch.setattr(hc, "send_sync",
                        lambda text, **kw: state["online"] and (sent.append(text) or True))

    def run(hh, mm, day=TODAY):
        clock["now"] = _at(hh, mm, day)
        return hc.run_intraday()

    run.sent, run.state = sent, state
    return run


# ── nothing written since the open ─────────────────────

def test_no_quotes_yet_at_the_open_is_not_a_failure(probe):
    assert probe(9, 0) == 0
    assert probe(9, 9) == 0
    assert probe.sent == []


@pytest.mark.parametrize("last", [_at(13, 49, date(2026, 9, 3)), None])   # yesterday's rows, empty table
def test_no_quotes_by_the_due_time_alerts_once(probe, last):
    probe.state["quotes"] = last
    assert probe(9, 10) == 1
    assert probe.sent == [NEVER_STARTED]
    # still down: the run keeps failing, the message is not repeated
    assert probe(9, 20) == 1
    assert probe(11, 30) == 1
    assert probe.sent == [NEVER_STARTED]


def test_quotes_that_arrive_on_time_say_nothing(probe):
    probe.state["quotes"] = _at(9, 10)
    assert probe(9, 10) == 0
    assert probe.sent == []


def test_a_closed_day_without_quotes_says_nothing(probe):
    probe.state["closed"].add(TODAY)
    assert probe(9, 10) == 0
    assert probe.sent == []


def test_the_sweeper_has_time_to_record_a_closure_first():
    # On an unscheduled closure nothing is written either; what tells the two
    # apart is the row the sweeper adds at its own decision time.
    def at(t):
        return datetime.combine(TODAY, t)
    assert at(hc._FIRST_QUOTES_DUE) - at(sweeper._CLOSURE_DECISION_TIME) >= timedelta(minutes=5)


# ── delivery, the same for every outage alert ─────────────────

def _never_started(state, day):
    state["quotes"] = None


def _quotes_stopped(state, day):
    state["quotes"] = _at(9, 40, day)


def _snapshot_stopped(state, day):
    state["snapshot"] = _at(9, 40, day)


def _healthy(state, hh, mm, day=TODAY):
    state.update(quotes=_at(hh, mm, day), snapshot=_at(hh, mm, day))


# (what breaks, name used in the catch-up, alert text at 10:00, alert text at 10:10)
OUTAGES = [
    pytest.param(_never_started, "盤中 sweeper", NEVER_STARTED, NEVER_STARTED, id="never_started"),
    pytest.param(_quotes_stopped, "盤中 sweeper",
                 "[健康檢查] 盤中 sweeper 停擺：intraday_quotes 已 20 分鐘未更新",
                 "[健康檢查] 盤中 sweeper 停擺：intraday_quotes 已 30 分鐘未更新", id="quotes_stopped"),
    pytest.param(_snapshot_stopped, "盤中 snapshot daemon",
                 "[健康檢查] 盤中 snapshot daemon 停擺：score_snapshot_intraday 已 20 分鐘未更新",
                 "[健康檢查] 盤中 snapshot daemon 停擺：score_snapshot_intraday 已 30 分鐘未更新",
                 id="snapshot_stopped"),
]


def _break(probe, breaks, hh, mm, day=TODAY):
    """One component broken, the other one healthy."""
    _healthy(probe.state, hh, mm, day)
    breaks(probe.state, day)


@pytest.mark.parametrize("breaks, what, at_1000, at_1010", OUTAGES)
def test_a_delivered_alert_is_not_repeated_nor_followed_up(probe, breaks, what, at_1000, at_1010):
    _break(probe, breaks, 10, 0)
    assert probe(10, 0) == 1
    _break(probe, breaks, 10, 10)
    assert probe(10, 10) == 1
    _healthy(probe.state, 10, 20)
    assert probe(10, 20) == 0
    assert probe.sent == [at_1000]


@pytest.mark.parametrize("breaks, what, at_1000, at_1010", OUTAGES)
def test_an_undelivered_alert_is_tried_again(probe, breaks, what, at_1000, at_1010):
    probe.state["online"] = False
    _break(probe, breaks, 10, 0)
    assert probe(10, 0) == 1
    probe.state["online"] = True
    _break(probe, breaks, 10, 10)
    assert probe(10, 10) == 1
    assert probe.sent == [at_1010]
    # delivered now, so the recovery needs no catch-up
    _healthy(probe.state, 10, 20)
    assert probe(10, 20) == 0
    assert probe.sent == [at_1010]


@pytest.mark.parametrize("breaks, what, at_1000, at_1010", OUTAGES)
def test_an_outage_nobody_heard_about_is_reported_after_recovery(probe, breaks, what, at_1000, at_1010):
    probe.state["online"] = False
    for mm in (0, 10, 20):
        _break(probe, breaks, 10, mm)
        assert probe(10, mm) == 1
    # recovered, but Telegram is still unreachable: keep it for the next run
    _healthy(probe.state, 10, 30)
    assert probe(10, 30) == 0
    assert probe.sent == []
    probe.state["online"] = True
    _healthy(probe.state, 10, 40)
    assert probe(10, 40) == 0
    catch_up = (f"[健康檢查] 補報：{what} 在 09-04 10:00 檢查時停擺，"
                f"告警當時可能沒送達；10:40 檢查時已恢復")
    assert probe.sent == [catch_up]
    _healthy(probe.state, 10, 50)
    assert probe(10, 50) == 0
    assert probe.sent == [catch_up]


@pytest.mark.parametrize("breaks, what, at_1000, at_1010", OUTAGES)
def test_an_undelivered_outage_is_carried_to_the_next_trading_day(probe, breaks, what, at_1000, at_1010):
    monday = date(2026, 9, 7)
    probe.state["online"] = False
    _break(probe, breaks, 13, 20)
    assert probe(13, 20) == 1
    probe.state["online"] = True
    # Monday's open: nothing written yet, and Friday's rows are no outage
    assert probe(9, 0, monday) == 0
    assert probe.sent == []
    _healthy(probe.state, 9, 10, monday)
    assert probe(9, 10, monday) == 0
    assert probe.sent == [f"[健康檢查] 補報：{what} 在 09-04 13:20 檢查時停擺，"
                          f"告警當時可能沒送達；09-07 09:10 檢查時已恢復"]


@pytest.mark.parametrize("breaks, what, at_1000, at_1010", OUTAGES)
def test_every_day_nobody_heard_about_is_in_the_catch_up(probe, breaks, what, at_1000, at_1010):
    monday = date(2026, 9, 7)
    probe.state["online"] = False
    _break(probe, breaks, 13, 20)
    assert probe(13, 20) == 1
    for mm in (0, 10):
        _break(probe, breaks, 10, mm, monday)
        assert probe(10, mm, monday) == 1
    probe.state["online"] = True
    _healthy(probe.state, 10, 20, monday)
    assert probe(10, 20, monday) == 0
    assert probe.sent == [f"[健康檢查] 補報：{what} 在 09-04 13:20、09-07 10:00 檢查時停擺，"
                          f"告警當時可能沒送達；09-07 10:20 檢查時已恢復"]


@pytest.mark.parametrize("breaks, what, at_1000, at_1010", OUTAGES)
def test_a_delivered_alert_ends_the_wait_of_an_earlier_day(probe, breaks, what, at_1000, at_1010):
    monday = date(2026, 9, 7)
    probe.state["online"] = False
    _break(probe, breaks, 13, 20)
    assert probe(13, 20) == 1
    probe.state["online"] = True
    _break(probe, breaks, 10, 0, monday)
    assert probe(10, 0, monday) == 1
    _healthy(probe.state, 10, 10, monday)
    assert probe(10, 10, monday) == 0
    assert probe.sent == [at_1000]


def test_yesterdays_delivered_alert_does_not_silence_today(probe):
    assert probe(13, 40) == 1                      # Friday, down until the close
    assert probe(9, 10, date(2026, 9, 7)) == 1
    assert probe.sent == [NEVER_STARTED, NEVER_STARTED]


def test_yesterdays_delivered_alert_does_not_hide_todays_undelivered_one(probe):
    monday = date(2026, 9, 7)
    assert probe(13, 40) == 1
    probe.state["online"] = False
    assert probe(9, 10, monday) == 1
    probe.state["online"] = True
    _healthy(probe.state, 9, 20, monday)
    assert probe(9, 20, monday) == 0
    assert probe.sent == [NEVER_STARTED,
                          "[健康檢查] 補報：盤中 sweeper 在 09-07 09:10 檢查時停擺，"
                          "告警當時可能沒送達；09:20 檢查時已恢復"]


@pytest.mark.parametrize("recorded_same_day", [True, False])
def test_an_undelivered_alert_on_a_closed_day_was_no_outage(probe, recorded_same_day):
    # Typhoon, network down: no quotes and no verdict by 09:10. The sweeper
    # records the closure once the network is back, or it is added by hand
    # after that day's last run.
    probe.state["online"] = False
    assert probe(9, 10) == 1
    probe.state["closed"].add(TODAY)
    probe.state["online"] = True
    if recorded_same_day:
        assert probe(10, 0) == 0
    monday = date(2026, 9, 7)
    _healthy(probe.state, 9, 10, monday)
    assert probe(9, 10, monday) == 0
    assert probe.sent == []


def test_a_closed_days_note_is_not_mixed_into_the_next_outage(probe):
    probe.state["online"] = False
    assert probe(9, 10) == 1
    probe.state["closed"].add(TODAY)
    monday = date(2026, 9, 7)
    assert probe(9, 10, monday) == 1               # a real one, not delivered either
    probe.state["online"] = True
    _healthy(probe.state, 9, 20, monday)
    assert probe(9, 20, monday) == 0
    assert probe.sent == ["[健康檢查] 補報：盤中 sweeper 在 09-07 09:10 檢查時停擺，"
                          "告警當時可能沒送達；09:20 檢查時已恢復"]


def test_a_closure_recorded_late_does_not_take_the_next_outage_with_it(probe):
    # Thursday was a typhoon day nobody recorded, Friday a real outage, and
    # Telegram stayed out of reach. Thursday is recorded over the weekend.
    thursday, monday = date(2026, 9, 3), date(2026, 9, 7)
    probe.state["online"] = False
    assert probe(9, 10, thursday) == 1
    assert probe(9, 10) == 1
    assert probe(9, 20) == 1
    probe.state["closed"].add(thursday)
    probe.state["online"] = True
    _healthy(probe.state, 9, 10, monday)
    assert probe(9, 10, monday) == 0
    assert probe.sent == ["[健康檢查] 補報：盤中 sweeper 在 09-04 09:10 檢查時停擺，"
                          "告警當時可能沒送達；09-07 09:10 檢查時已恢復"]


def test_a_withdrawn_closure_leaves_the_outage_to_be_reported(probe):
    probe.state["online"] = False
    assert probe(9, 10) == 1
    probe.state["closed"].add(TODAY)
    assert probe(9, 20) == 0
    probe.state["closed"].clear()                  # the sweeper saw trades after all
    probe.state["online"] = True
    _healthy(probe.state, 9, 30)
    assert probe(9, 30) == 0
    assert probe.sent == ["[健康檢查] 補報：盤中 sweeper 在 09-04 09:10 檢查時停擺，"
                          "告警當時可能沒送達；09:30 檢查時已恢復"]


def test_a_closed_day_keeps_an_earlier_days_undelivered_outage(probe):
    probe.state["online"] = False
    assert probe(9, 10) == 1
    monday, tuesday = date(2026, 9, 7), date(2026, 9, 8)
    probe.state["closed"].add(monday)
    probe.state["online"] = True
    assert probe(9, 10, monday) == 0
    _healthy(probe.state, 9, 10, tuesday)
    assert probe(9, 10, tuesday) == 0
    assert probe.sent == ["[健康檢查] 補報：盤中 sweeper 在 09-04 09:10 檢查時停擺，"
                          "告警當時可能沒送達；09-08 09:10 檢查時已恢復"]


@pytest.mark.parametrize("content, alerts", [
    (b"2026-09-04", 0),                            # delivered today, as the old version wrote it
    (b"2026-09-04 09:10", 1),                      # found, not delivered
    (b"", 1),
    ("2026-09-04".encode("utf-16"), 1),            # rewritten by hand in another encoding
])
def test_what_the_sentinel_file_says(probe, content, alerts):
    with open(hc._SENTINEL, "wb") as f:
        f.write(content)
    assert probe(9, 20) == 1
    assert probe.sent == [NEVER_STARTED] * alerts
    with open(hc._SENTINEL, encoding="ascii") as f:
        assert f.read() == "2026-09-04"


def test_a_feed_that_starts_late_re_arms_the_alert(probe):
    probe(9, 10)
    probe.state["quotes"] = _at(9, 30)
    assert probe(9, 30) == 0
    assert probe(9, 40) == 1                       # then stops mid-session
    assert probe.sent == [
        NEVER_STARTED,
        "[健康檢查] 盤中 sweeper 停擺：intraday_quotes 已 10 分鐘未更新",
    ]


def test_the_2026_09_04_morning_would_now_be_reported(probe):
    # No quotes and no Telegram from the open; both back before the 11:40 run.
    probe.state["online"] = False
    for minutes in range(9 * 60 + 10, 11 * 60 + 31, 10):
        assert probe(*divmod(minutes, 60)) == 1
    probe.state.update(online=True, quotes=_at(11, 40))
    assert probe(11, 40) == 0
    assert probe.sent == ["[健康檢查] 補報：盤中 sweeper 在 09-04 09:10 檢查時停擺，"
                          "告警當時可能沒送達；11:40 檢查時已恢復"]
