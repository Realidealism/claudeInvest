"""ScoreBoard.pct_evaluator() gives evaluate()'s two total pcts, bit for bit.

evaluate() stays the reference: the score panel and the overheat board read its
details, so both paths have to keep agreeing. No database: boards are built by
hand and the stock is a stand-in.
"""
import importlib
import random
from types import SimpleNamespace

import numpy as np
import pytest

import analysis.score as score
from analysis.score import ScoreBoard, ScoreItem, bool_score
from signal_backtest.factories import _conditions as C

N = 70


def _data(short=(), medium=(), long=()):
    """A stock whose SMA bands are knotted on the given bars of each scope."""
    def flag(bars):
        out = np.zeros(N, dtype=np.bool_)
        out[list(bars)] = True
        return SimpleNamespace(flag=out)
    knot = {"short": flag(short), "medium": flag(medium), "long": flag(long)}
    return SimpleNamespace(n=N, close_result=SimpleNamespace(knot=knot))


def _always(d, i):
    return True


def _never(d, i):
    return False


def _continuous(points, fn):
    return ScoreItem(name="c", points=points, evaluate=fn, continuous=True)


def _reference(board, data, i):
    total = board.evaluate(data, i).total
    return total.long.pct, total.short.pct


def test_adds_the_points_of_the_conditions_that_fire():
    board = ScoreBoard()
    board.short.add_long(bool_score("a", 10, _always))
    board.medium.add_long(bool_score("b", 30, _never))
    board.long.add_long(bool_score("c", -40, _never))
    board.long.add_short(bool_score("d", -20, _always))
    # Long: 10 on a range of -40..40. Short: -20 on -20..0.
    assert board.pct_evaluator()(_data(), 5) == (25.0, -100.0)


def test_a_continuous_condition_is_held_to_its_cap():
    board = ScoreBoard()
    board.long.add_long(_continuous(10, lambda d, i: 25.0))
    board.long.add_long(bool_score("room", 10, _never))
    board.long.add_short(_continuous(10, lambda d, i: -25.0))
    board.long.add_short(bool_score("room", 10, _never))
    # 10 on -10..20, and -10 on the same range.
    long_pct, short_pct = board.pct_evaluator()(_data(), 5)
    assert long_pct == pytest.approx(100 / 3)
    assert short_pct == -100.0


def test_each_side_uses_its_own_condition():
    board = ScoreBoard()
    board.short.add_long(bool_score("x", 10, _always))
    board.short.add_short(bool_score("x", 10, _never))
    assert board.pct_evaluator()(_data(), 5) == (100.0, -100.0)


def test_a_condition_both_sides_share_runs_once_a_bar():
    calls = []

    def check(d, i):
        calls.append(i)
        return True

    board = ScoreBoard()
    board.short.add_long(bool_score("x", 10, check))
    board.short.add_short(bool_score("x", -10, check))
    pcts = board.pct_evaluator()
    assert pcts(_data(), 5) == (100.0, -100.0)
    assert pcts(_data(), 6) == (100.0, -100.0)
    assert calls == [5, 6]


@pytest.mark.parametrize("scope", ["short", "medium", "long"])
def test_a_knot_pulls_a_bottomed_score_up(scope):
    board = ScoreBoard()
    board.long.add_long(bool_score("down", -100, _always))
    board.long.add_long(bool_score("up", 100, _never))
    # -100 on -100..100; one knotted bar adds 5 points once: -95.
    assert board.pct_evaluator()(_data(**{scope: [5]}), 5)[0] == -95.0


def test_random_boards_match_evaluate_bit_for_bit():
    rng = random.Random(20261228)
    compared = rescued = 0
    for _ in range(150):
        board = ScoreBoard()
        for card in (board.short, board.medium, board.long):
            for _ in range(rng.randint(1, 6)):
                # Weighted points, so that the order of addition shows.
                points = rng.choice([3, 5, 10, 15]) * rng.choice([0.7, 1.1, 1.3])
                hits = [rng.random() < 0.8 for _ in range(N)]
                check = (lambda d, i, h=hits: h[i])
                sign = rng.choice([1, -1, -1])
                card.add_long(bool_score("b", sign * points, check))
                card.add_short(bool_score("b", -sign * points, check))
            values = [rng.uniform(-1.5, 1.5) * 10.1 for _ in range(N)]
            card.add_long(_continuous(10.1, lambda d, i, v=values: v[i]))
            card.add_short(_continuous(10.1, lambda d, i, v=values: -v[i]))
        data = _data(*(rng.sample(range(N), 45) for _ in range(3)))
        plain = ScoreBoard()
        plain.short, plain.medium, plain.long = board.short, board.medium, board.long
        plain.knot_config = None
        for each in (board, plain):
            pcts = each.pct_evaluator()
            for i in range(N):
                # repr() also tells 0.0 from -0.0.
                assert repr(pcts(data, i)) == repr(_reference(each, data, i))
                compared += 1
        rescued += sum(_reference(board, data, i) != _reference(plain, data, i) for i in range(N))
    assert compared == 21000
    assert rescued > 500    # the knot rescue really took part


def _no_build():
    raise AssertionError("built a board of its own")


def test_eval_pct_arrays_uses_the_board_left_on_the_stock(monkeypatch):
    monkeypatch.setattr(score, "build_scoreboard", _no_build)

    def odd_bars(d, i):
        if i == 65:
            raise ValueError("one bad bar")
        return i % 2 == 1

    data = _data()
    data._board = ScoreBoard()
    data._board.short.add_long(bool_score("x", 10, odd_bars))
    data._board.short.add_short(bool_score("x", -10, odd_bars))
    long_pct, short_pct = C._eval_pct_arrays(data)
    # Bars before 60 are not scored, and a bar that raised keeps 0.
    assert long_pct[59] == 0.0 and long_pct[65] == 0.0 and short_pct[65] == 0.0
    assert list(long_pct[60:65]) == [-100.0, 100.0, -100.0, 100.0, -100.0]
    assert list(short_pct[60:65]) == [100.0, -100.0, 100.0, -100.0, 100.0]


@pytest.mark.parametrize("module, loader, call", [
    ("analysis.daily_snapshot", "load_stock_data", lambda m: m._eval_stock(("2330", None, None))),
    ("analysis.intraday_snapshot", "load_stock_data_intraday", lambda m: m._eval_stock("2330")),
])
def test_the_snapshot_workers_score_every_bar_on_their_own_board(monkeypatch, module, loader, call):
    mod = importlib.import_module(module)
    monkeypatch.setattr(score, "build_scoreboard", _no_build)
    board = ScoreBoard()
    board.short.add_long(bool_score("x", 10, _always))
    data = _data()
    data.dates, data.turnover = [None] * N, np.ones(N)
    data.volume_result = SimpleNamespace(volume_status=np.zeros(N, dtype=int))
    monkeypatch.setattr(mod, loader, lambda *a, **k: data)
    monkeypatch.setattr(mod, "_BOARD", board)
    monkeypatch.setattr(mod, "post_break_blackout", lambda d: np.zeros(N, dtype=bool))
    monkeypatch.setattr(mod, "SIGNALS", [("pick", lambda d: C._long_pct_array(d) == 100.0)])
    no_tiers = SimpleNamespace(long_tiers=[], short_tiers=[], signals=SimpleNamespace(long_exit=None, short_exit=None))
    monkeypatch.setattr(mod, "unified_long_factory", lambda d: no_tiers)
    monkeypatch.setattr(mod, "unified_short_factory", lambda d: no_tiers)
    result, errors = call(mod)
    assert errors == [] and result["fires"] == ["pick"]
