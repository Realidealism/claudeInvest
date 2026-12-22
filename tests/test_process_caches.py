"""Per-process caches are listed, and the ones that go stale are dropped.

The intraday daemon, the bot and a daily_update range run outlive a night, so
a copy of DB state taken on their first call goes stale. export.generate drops
the ones it reads through _conditions.clear_live_caches before each streak
pass. A cache nobody added there keeps serving old data without an error: on
2026-11-23 the four lru_caches were cleared and market_state._CACHE was missed.

A new cache fails the first test until it is listed here: in CLEARED, or in
KEPT with a reason. The scan knows the usual forms only: a cache decorator, and
a plain top-level variable that a function rebinds with global or fills with
C[k] = v or a method in MUTATORS. A pass is no proof that no other cache exists
(an attribute, f = lru_cache()(g), a, b = {}, {}, an alias, data read at import,
a directory outside SCANNED): trace those from the call site.
"""
import ast
import importlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# Besides the scripts at the root.
SCANNED = ("analysis", "backtest", "db", "export", "intraday", "signal_backtest", "telegram_bot")
CACHE_DECORATORS = {"lru_cache", "cache", "cached_property"}
MUTATORS = {"add", "append", "clear", "extend", "insert", "setdefault", "update"}

# Dropped by clear_live_caches.
CLEARED = {
    "analysis.market_state._CACHE",
    "signal_backtest.factories._conditions._reduction_seam_dates",
    "signal_backtest.factories._conditions._stance_block_dates",
    "signal_backtest.factories._conditions._stance_long_held_dates",
    "signal_backtest.factories._conditions._stance_rows",
}

# Not dropped, and why no old copy survives a night.
_WORKER = "set by _init_worker at the start of every run"
_BY_DAY = "state of one day, compared with the current date before use"
_BATCH = "backtest batch runs only; such a process ends with its run"
KEPT = {
    "analysis.daily_snapshot._BOARD": _WORKER,
    "analysis.intraday_snapshot._BOARD": _WORKER,
    "analysis.intraday_snapshot._VOLUME_SCALE": _WORKER,
    "analysis.score._LIVE_BREADTH": "set inside a pool that lives for one pass, keyed by date; a DB row wins",
    "backtest.adjust._TRADING_DAYS": _BATCH,
    "backtest.data._CLEANUP_DONE": "a done flag, not data",
    "backtest.data._DB_MAX_DATE": _BATCH,
    "backtest.data._SCORE_FP": "hash of the code's own score tables, not of DB state",
    "daily_update._holiday_refresh_tried": "one refresh attempt per year and process",
    "db.connection._pool": "the connection pool",
    "db.connection._pool_pid": "the process that opened the pool",
    "export.generate._STREAK_SIGNAL_FNS": "functions, not data",
    "intraday_snapshot._LAST_VIX_SCRAPE_AT": "time of the last VIX fetch, for its interval",
    "intraday_snapshot._last_live_breadth_error": "set again by every pass",
    "intraday_snapshot._live_breadth_alerted_on": _BY_DAY,
    "intraday_snapshot._per_stock_alerted_on": _BY_DAY,
    "signal_backtest.signal.SIGNAL_FACTORIES": "registry filled on import",
    "signal_backtest.sweep._WORKER_SPEC": _WORKER,
    "telegram_bot.handlers._attention_predict_intraday._TURNOVER_AVG_CACHE":
        "keyed by day. Known gap: within the day it stays at the first query's volume",
    "telegram_bot.handlers.score._last_alert_refresh": _BY_DAY,
    "telegram_bot.watchers.afterclose_brief._pushed_in_process": _BY_DAY,
    "telegram_bot.watchers.defense_proximity_alert._last_pushed": _BY_DAY,
    "telegram_bot.watchers.intraday_volume_alert._last_pushed": _BY_DAY,
    "telegram_bot.watchers.market_volume_brief._last_projection": _BY_DAY,
    "telegram_bot.watchers.stance_alert._state_in_process": _BY_DAY,
}


def _name(node):
    node = node.func if isinstance(node, ast.Call) else node
    return node.attr if isinstance(node, ast.Attribute) else getattr(node, "id", None)


def _filled(node):
    """The variable behind C[k], C[k][j] and so on."""
    while isinstance(node, ast.Subscript):
        node = node.value
    return getattr(node, "id", None)


def caches_in(source):
    """Names in one module that can carry a value from one call to the next:
    cached functions, and module variables a function rebinds or fills."""
    tree = ast.parse(source)
    module_names, found = set(), set()
    for node in tree.body:
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            module_names |= {t.id for t in targets if isinstance(t, ast.Name)}
    for func in ast.walk(tree):
        if not isinstance(func, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if any(_name(d) in CACHE_DECORATORS for d in func.decorator_list):
            found.add(func.name)
        touched, local = set(), {a.arg for a in ast.walk(func.args) if isinstance(a, ast.arg)}
        for node in ast.walk(func):
            if isinstance(node, ast.Global):
                found |= set(node.names) & module_names
            elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
                local.add(node.id)
            elif isinstance(node, ast.Subscript) and isinstance(node.ctx, ast.Store):
                touched.add(_filled(node))
            elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr in MUTATORS):
                touched.add(_filled(node.func.value))
        found |= (touched & module_names) - local
    return found


def scan(root):
    out = set()
    paths = [*root.glob("*.py"), *(p for top in SCANNED for p in (root / top).rglob("*.py"))]
    for path in paths:
        module = ".".join(path.relative_to(root).with_suffix("").parts)
        out |= {f"{module}.{n}" for n in caches_in(path.read_text(encoding="utf-8"))}
    return out


def test_every_cache_is_listed():
    found = scan(ROOT)
    listed = CLEARED | set(KEPT)
    assert found - listed == set(), "new cache: clear it in clear_live_caches, or say in KEPT why it cannot go stale"
    assert listed - found == set(), "listed here but gone from the code"


def test_clear_live_caches_drops_each_one(monkeypatch):
    from signal_backtest.factories import _conditions

    class Cached:
        cleared = False

        def cache_clear(self):
            self.cleared = True

    stubs = {}
    for full in CLEARED:
        module, name = full.rsplit(".", 1)
        stubs[full] = Cached()
        monkeypatch.setattr(importlib.import_module(module), name, stubs[full])
    _conditions.clear_live_caches()
    kept = set()
    for full, stub in stubs.items():
        module, name = full.rsplit(".", 1)
        if not stub.cleared and getattr(importlib.import_module(module), name) is stub:
            kept.add(full)
    assert kept == set()
