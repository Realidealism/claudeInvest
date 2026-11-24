# -*- coding: utf-8 -*-
"""db.fill_weight split into targets() and two writers (W-D3, tmp/rules_mx/process_review/wd3/FILL_WEIGHT_DESIGN_v3.md).

No database. Every test runs with psycopg2.connect and the connection pool replaced by sentinels that raise, because
these tests also run under `db.verify --check-only`, and the module under test is one that writes the exposure table.

F2 is the one that carries the weight: the previous version of the module, frozen byte for byte from commit d9c92947,
and the current one are run on the same simulated table. Their statements, parameters, output and the table they
leave must all be identical. The simulator only answers statements whose text it knows -- the previous version's,
and the current row query, whose column list is pinned literally and whose remainder must equal the old one -- so a
changed statement raises instead of being answered.
"""
import contextlib
import hashlib
import io
import os
import re
import sys
import types
from decimal import ROUND_HALF_UP, Decimal

import pytest
from psycopg2.extras import RealDictCursor

import db.connection
import db.fill_weight as fw

HERE = os.path.dirname(os.path.abspath(__file__))
FROZEN = os.path.join(HERE, "fixtures", "fill_weight_d9c92947.py.txt")
# sha256 of the git blob d9c92947:db/fill_weight.py (LF). The working copy may carry CRLF under core.autocrlf, so the
# bytes are normalised to LF before hashing.
FROZEN_SHA256 = "b989b17868dc3b49892d23072cb9fad582e7fcab5b54514466c396e02d35cb4b"


class Sentinel(BaseException):
    """BaseException, so an `except Exception` in the code under test cannot swallow it."""


def _boom(name):
    def f(*a, **k):
        raise Sentinel(f"{name} was called: this test must not reach a database")
    return f


@pytest.fixture(autouse=True)
def no_database(monkeypatch):
    import psycopg2
    monkeypatch.setattr(psycopg2, "connect", _boom("psycopg2.connect"))
    monkeypatch.setattr(db.connection, "_get_pool", _boom("db.connection._get_pool"))
    monkeypatch.setattr(fw, "get_connection", _boom("fill_weight.get_connection"))
    monkeypatch.setattr(fw, "get_cursor", _boom("fill_weight.get_cursor"))


def norm(sql):
    return " ".join(sql.split())


def columns(sql):
    """The column list of a SELECT; None for any other statement."""
    m = re.match(r"^SELECT (.*?) FROM ", norm(sql))
    return m.group(1) if m else None


def without_columns(sql):
    """The statement with its column list removed: what F2 requires to be unchanged in the row query."""
    return re.sub(r"^SELECT .*? FROM ", "SELECT FROM ", norm(sql), count=1)


def read_bytes(path):
    with io.open(path, "rb") as f:
        return f.read()


D = Decimal


def stored(value):
    """What NUMERIC(6,3) keeps: PostgreSQL rounds half away from zero, which for these shares is half-up."""
    return D(value).quantize(D("0.001"), rounding=ROUND_HALF_UP)


# ---------------------------------------------------------------- a simulated exposure table

def exposure(id, stock_id, node_code, weight_item, weight_status=None, weight_pct=None, weight_source=None,
             weight_type=None, weight_basis=None, effective_to=None, name="Co"):
    return {"id": id, "stock_id": stock_id, "node_code": node_code, "weight_item": weight_item,
            "evidence_kind": "annual_report_table", "weight_status": weight_status, "weight_pct": weight_pct,
            "weight_source": weight_source, "weight_type": weight_type, "weight_basis": weight_basis,
            "effective_to": effective_to, "name": name}


def table():
    """All four outcomes, each weight_source the code can write, a report line the deck also carries, the 7704 shape
    (a stale share on a new composition), a rounding boundary, and one closed row."""
    return [
        exposure(1, "1001", "N1", "A", weight_pct=D("12.000"), weight_source="annual_report_item",
                 weight_type="Revenue", weight_basis="consolidated_revenue"),           # resolved; the deck also has A
        exposure(2, "1001", "N2", "B + C"),                                                # resolved, two lines
        exposure(3, "1002", "N1", "DeckOnly"),                                             # resolved from the deck
        exposure(4, "1002", "N2", "A2 + DeckOnly"),                                        # report + deck mixed
        exposure(5, "1003", "N1", "A + Missing", weight_status="Not_Extracted"),           # unresolved
        exposure(6, "1003", "N2", "A3", weight_status="Too_Coarse", weight_source="annual_report_item",
                 weight_type="Revenue", weight_basis="consolidated_revenue"),           # blocked, stale sources
        exposure(7, "1004", "N1", None),                                                   # no item
        exposure(8, "1004", "N2", "Derived"),                                              # derived report share
        exposure(9, "7704", "A2-10", "子系統", weight_pct=D("100.000"), weight_source="annual_report_item",
                 weight_type="Revenue", weight_basis="consolidated_revenue"),           # 7704 shape
        exposure(10, "1005", "N1", "Half"),                                                # rounding boundary
        exposure(11, "1001", "N9", "A", weight_pct=D("12.345"), weight_source="annual_report_item",
                 weight_type="Revenue", weight_basis="consolidated_revenue",
                 effective_to="2025-12-31"),                                               # closed
        exposure(12, "1006", "N1", "DeckDerived"),                                         # derived deck share
    ]


def row(i):
    return next(r for r in table() if r["id"] == i)


SHARES = [
    {"stock_id": "1001", "item": "A", "pct_effective": D("40.1234"), "pct_is_derived": False},
    {"stock_id": "1001", "item": "B", "pct_effective": D("20.0000"), "pct_is_derived": False},
    {"stock_id": "1001", "item": "C", "pct_effective": D("5.5000"), "pct_is_derived": False},
    {"stock_id": "1002", "item": "A2", "pct_effective": D("30.0000"), "pct_is_derived": False},
    {"stock_id": "1003", "item": "A", "pct_effective": D("10.0000"), "pct_is_derived": False},
    {"stock_id": "1003", "item": "A3", "pct_effective": D("77.0000"), "pct_is_derived": False},
    {"stock_id": "1004", "item": "Derived", "pct_effective": D("33.3333"), "pct_is_derived": True},
    {"stock_id": "7704", "item": "子系統", "pct_effective": D("44.0600"), "pct_is_derived": False},
    {"stock_id": "7704", "item": "技術服務", "pct_effective": D("55.9400"), "pct_is_derived": False},
    {"stock_id": "1005", "item": "Half", "pct_effective": D("10.0125"), "pct_is_derived": False},
]
DECK = [
    {"stock_id": "1002", "item": "DeckOnly", "pct": D("58.0000"), "pct_is_derived": False},
    {"stock_id": "1001", "item": "A", "pct": D("99.0000"), "pct_is_derived": False},      # must not win over the report
    {"stock_id": "1006", "item": "DeckDerived", "pct": D("12.3456"), "pct_is_derived": True},
]
RESOLVED = [1, 2, 3, 4, 8, 9, 10, 12]
DIFFERING = {1, 2, 3, 4, 6, 8, 9, 10, 12}      # 5 and 7 already hold their target

# The previous version's statements, as written at d9c92947. test_old_statements_are_the_frozen_ones proves they are
# in the frozen file, so the simulator is answering what that version really sends.
OLD_ROWS = """SELECT e.id, e.stock_id, e.node_code, e.weight_item, e.evidence_kind,
                   e.weight_status,
                   s.name
            FROM tw.company_industry_exposure e
            JOIN tw.stocks s ON s.stock_id = e.stock_id
            WHERE e.effective_to IS NULL"""
NEW_ROW_COLUMNS = ("e.id, e.stock_id, e.node_code, e.weight_item, e.evidence_kind, e.weight_status, "
                   "e.weight_pct, e.weight_source, e.weight_type::text AS weight_type, e.weight_basis, s.name")
OLD_SHARES = """SELECT stock_id, item, pct_effective, pct_is_derived
            FROM tw.product_revenue_share
            WHERE fiscal_year = %s AND pct_effective IS NOT NULL"""
OLD_CLEAR = """UPDATE tw.company_industry_exposure
               SET weight_pct = NULL, weight_source = NULL,
                   weight_type = NULL, weight_basis = NULL
             WHERE effective_to IS NULL"""
OLD_FILL = """UPDATE tw.company_industry_exposure
                   SET weight_pct = %s, weight_source = %s,
                       weight_type = 'Revenue', weight_basis = 'consolidated_revenue',
                       -- a row that now has a share has no absence left to explain
                       weight_status = NULL
                 WHERE id = %s"""
OLD_COLUMNS = ("id", "stock_id", "node_code", "weight_item", "evidence_kind", "weight_status", "name")
SCOPED = """UPDATE tw.company_industry_exposure
       SET weight_pct = %s, weight_source = %s, weight_type = %s,
           weight_basis = %s, weight_status = %s
     WHERE id = %s AND effective_to IS NULL
       AND weight_item IS NOT DISTINCT FROM %s
       AND weight_pct IS NOT DISTINCT FROM %s
       AND weight_source IS NOT DISTINCT FROM %s
       AND weight_type IS NOT DISTINCT FROM %s
       AND weight_basis IS NOT DISTINCT FROM %s
       AND weight_status IS NOT DISTINCT FROM %s"""


class Sim:
    """The exposure table and the two revenue sources, answering only the statements listed above."""

    def __init__(self, rows, findings=(), read_only="on"):
        self.rows = {r["id"]: dict(r) for r in rows}
        self.findings = list(findings)
        self.read_only = read_only
        self.log = []
        self.cursors = []
        self.rolled_back = self.closed = False

    # connection protocol, for report()
    def cursor(self, cursor_factory=None):
        assert cursor_factory is RealDictCursor, "the code reads rows by column name"
        return SimCursor(self)

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True

    def commit(self):
        raise Sentinel("commit on the simulated connection")

    # get_cursor stand-in, for main(): records the commit flag and whether the block ended normally
    @contextlib.contextmanager
    def get_cursor(self, commit=True):
        self.cursors.append({"commit": commit, "ended_normally": False})
        yield SimCursor(self)
        self.cursors[-1]["ended_normally"] = True

    def mx(self, cur):
        return list(self.findings)

    def current(self):
        return [r for r in self.rows.values() if r["effective_to"] is None]

    def statements(self, kind):
        return [p for k, p in self.log if k == kind]

    def writes_and_reads(self):
        """The log without the row query, which is the one statement the two versions send differently."""
        return [(k, p) for k, p in self.log if k not in ("rows_old", "rows_new")]


class SimCursor:
    def __init__(self, sim):
        self.sim, self.result, self.rowcount = sim, [], -1

    def execute(self, sql, params=None):
        s, n = self.sim, norm(sql)
        if n == norm(OLD_ROWS):
            s.log.append(("rows_old", None))
            self.result = [{k: r[k] for k in OLD_COLUMNS} for r in s.current()]
        elif columns(sql) == NEW_ROW_COLUMNS and without_columns(sql) == without_columns(OLD_ROWS):
            s.log.append(("rows_new", None))
            self.result = [{k: r[k] for k in OLD_COLUMNS + ("weight_pct", "weight_source", "weight_type",
                                                             "weight_basis")} for r in s.current()]
        elif n == norm(OLD_SHARES):
            s.log.append(("shares", params))
            self.result = [dict(r) for r in SHARES]
        elif n == OLD_DECK:
            s.log.append(("deck", params))
            self.result = [dict(r) for r in DECK]
        elif n == norm(OLD_CLEAR):
            s.log.append(("clear", params))
            for r in s.current():
                r.update(weight_pct=None, weight_source=None, weight_type=None, weight_basis=None)
        elif n == norm(OLD_FILL):
            pct, source, id = params
            s.log.append(("fill", params))
            s.rows[id].update(weight_pct=stored(pct), weight_source=source, weight_type="Revenue",
                              weight_basis="consolidated_revenue", weight_status=None)
        elif n == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY":
            s.log.append(("set_read_only", params))
        elif n == "SHOW transaction_read_only":
            s.log.append(("show", params))
            self.result = [{"transaction_read_only": s.read_only}]
        else:
            raise AssertionError(f"statement the simulator does not know: {n[:120]}")

    def fetchall(self):
        return self.result

    def fetchone(self):
        return self.result[0]


def frozen_source():
    raw = read_bytes(FROZEN).replace(b"\r\n", b"\n")
    assert hashlib.sha256(raw).hexdigest() == FROZEN_SHA256, "the frozen previous version is not the d9c92947 blob"
    return raw.decode("utf-8")


def _old_deck():
    """The previous version's deck statement, cut out of the frozen file between its fixed first and last lines."""
    src = norm(frozen_source())
    start = src.index("WITH usable AS (")
    end = src.index("ORDER BY u.stock_id, u.item, u.period_end DESC") + len("ORDER BY u.stock_id, u.item, u.period_end DESC")
    return src[start:end]


OLD_DECK = _old_deck()


def load_frozen():
    mod = types.ModuleType("fill_weight_d9c92947")
    mod.__file__ = FROZEN
    exec(compile(frozen_source(), FROZEN, "exec"), mod.__dict__)
    return mod


def run_main(module, sim, monkeypatch, argv=("fill_weight",)):
    monkeypatch.setattr(module, "get_cursor", sim.get_cursor)
    monkeypatch.setattr(module, "check_mx_shared_line", sim.mx)
    monkeypatch.setattr(sys, "argv", list(argv))
    return module.main()


# ---------------------------------------------------------------- F2: the full-table write is unchanged

def test_old_statements_are_the_frozen_ones():
    src = norm(frozen_source())
    for stmt in (OLD_ROWS, OLD_SHARES, OLD_CLEAR, OLD_FILL):
        assert norm(stmt) in src
    assert OLD_DECK.startswith("WITH usable AS ( SELECT * FROM tw.conference_product_mix")


def test_new_statements_match_the_old_ones():
    assert columns(fw.ROWS_SQL) == NEW_ROW_COLUMNS
    assert without_columns(fw.ROWS_SQL) == without_columns(OLD_ROWS)
    assert norm(fw.SHARES_SQL) == norm(OLD_SHARES)
    assert norm(fw.DECK_SQL) == OLD_DECK
    assert norm(fw.CLEAR_SQL) == norm(OLD_CLEAR)
    assert norm(fw.FILL_SQL) == norm(OLD_FILL)


def test_full_table_write_is_the_previous_versions_write(monkeypatch, capsys):
    old_sim, new_sim = Sim(table()), Sim(table())
    assert run_main(load_frozen(), old_sim, monkeypatch) is None
    old_out = capsys.readouterr().out
    assert run_main(fw, new_sim, monkeypatch) is None
    new_out = capsys.readouterr().out

    # same statements, same parameters, same order; same transaction handling; same output; same table
    assert new_sim.writes_and_reads() == old_sim.writes_and_reads()
    assert new_sim.cursors == old_sim.cursors == [{"commit": True, "ended_normally": True}]
    assert new_out == old_out and "filled 8 weights" in new_out
    assert new_sim.rows == old_sim.rows

    # not vacuous: both read through their own row query, cleared once and filled every resolved row
    assert old_sim.statements("rows_old") and new_sim.statements("rows_new")
    assert len(new_sim.statements("clear")) == 1
    assert [p[2] for p in new_sim.statements("fill")] == RESOLVED
    assert new_sim.rows[9]["weight_pct"] == D("44.060")    # the 7704 shape is recomputed
    assert new_sim.rows[11] == row(11)                      # the closed row (the simulator never offers it)


def test_targets_are_what_the_full_table_write_leaves(monkeypatch, capsys):
    sim = Sim(table())
    run_main(fw, sim, monkeypatch)
    rows = [dict(r) for r in sim.current()]
    assert fw.diff(rows, fw.targets(rows, *shares_and_deck())) == []


def test_both_versions_refuse_alike_on_a_shared_line_finding(monkeypatch, capsys):
    finding = {"stock_id": "1001", "name": "Co", "activity": "A", "problem": "two_or_more_counting_rows", "rows": []}
    old_sim, new_sim = Sim(table(), [finding]), Sim(table(), [finding])
    assert run_main(load_frozen(), old_sim, monkeypatch) == 1
    old_out = capsys.readouterr().out
    assert run_main(fw, new_sim, monkeypatch) == 1
    assert capsys.readouterr().out == old_out
    for sim in (old_sim, new_sim):
        assert sim.log == []
        assert sim.rows == {r["id"]: r for r in table()}


# ---------------------------------------------------------------- F1: targets()

def shares_and_deck():
    shares = {(r["stock_id"], r["item"]): (r["pct_effective"], r["pct_is_derived"]) for r in SHARES}
    deck = {(r["stock_id"], r["item"]): (r["pct"], r["pct_is_derived"]) for r in DECK}
    return shares, deck


def inputs():
    return ([r for r in table() if r["effective_to"] is None],) + shares_and_deck()


def by_id():
    return {t["id"]: t for t in fw.targets(*inputs())}


def test_targets_resolved_single_and_several_lines():
    t = by_id()
    assert t[1]["outcome"] == "resolved"
    assert t[1]["after"] == {"weight_pct": D("40.123"), "weight_source": "annual_report_item",
                             "weight_type": "Revenue", "weight_basis": "consolidated_revenue", "weight_status": None}
    assert t[2]["after"]["weight_pct"] == D("25.500") and t[2]["parts"] == 2


def test_targets_deck_is_a_fallback_not_an_override():
    t = by_id()
    # 1001 / A is in both sources: the report's 40.1234 wins over the deck's 99
    assert t[1]["after"]["weight_pct"] == D("40.123") and t[1]["after"]["weight_source"] == "annual_report_item"
    assert t[1]["lines"][0]["table"] == "product_revenue_share"
    assert t[3]["after"]["weight_source"] == "investor_conf"
    assert t[4]["after"]["weight_source"] == "investor_conf" and t[4]["after"]["weight_pct"] == D("88.000")
    assert [l["table"] for l in t[4]["lines"]] == ["product_revenue_share", "conference_product_mix"]


def test_targets_without_a_share_carry_no_source_and_keep_their_status():
    t = by_id()
    nulls = {"weight_pct": None, "weight_source": None, "weight_type": None, "weight_basis": None}
    assert t[5]["outcome"] == "unresolved" and t[5]["missing"] == ["Missing"]
    assert t[5]["after"] == dict(nulls, weight_status="Not_Extracted")
    assert t[6]["outcome"] == "blocked" and t[6]["after"] == dict(nulls, weight_status="Too_Coarse")
    assert t[7]["outcome"] == "no_item" and t[7]["after"] == dict(nulls, weight_status=None)


def test_targets_derived_shares_are_marked():
    t = by_id()
    assert t[8]["after"]["weight_source"] == "annual_report_item_derived"
    assert t[12]["after"]["weight_source"] == "investor_conf_derived" and t[12]["after"]["weight_pct"] == D("12.346")


def test_targets_round_half_up_at_the_stored_precision():
    # 10.0125: the third decimal is even, so half-up (10.013) and half-even (10.012) differ
    assert by_id()[10]["after"]["weight_pct"] == D("10.013")


# ---------------------------------------------------------------- F3: diff() and load_inputs()

def test_diff_lists_only_rows_that_differ():
    rows, shares, deck = inputs()
    changes = {c["id"]: c for c in fw.diff(rows, fw.targets(rows, shares, deck))}
    assert set(changes) == DIFFERING
    assert changes[9]["before"]["weight_pct"] == D("100.000") and changes[9]["after"]["weight_pct"] == D("44.060")
    assert changes[6]["after"]["weight_source"] is None   # D6 甲: no weight, no source


def test_diff_skips_a_row_already_at_its_target():
    rows, shares, deck = inputs()
    tg = fw.targets(rows, shares, deck)
    for r, t in zip(rows, tg):
        r.update(t["after"])
    assert fw.diff(rows, tg) == []


class ScriptedCursor:
    def __init__(self, rows):
        self.rows, self.result = rows, []

    def execute(self, sql, params=None):
        n = norm(sql)
        self.result = (self.rows if n == norm(fw.ROWS_SQL) else
                       [dict(r) for r in SHARES] if n == norm(fw.SHARES_SQL) else
                       [dict(r) for r in DECK] if n == norm(fw.DECK_SQL) else None)
        assert self.result is not None, n[:80]

    def fetchall(self):
        return self.result


def current_rows():
    return [{k: v for k, v in r.items() if k != "effective_to"} for r in table() if r["effective_to"] is None]


def test_load_inputs_requires_the_weight_columns():
    rows = current_rows()
    del rows[0]["weight_basis"]
    with pytest.raises(ValueError, match="weight_basis"):
        fw.load_inputs(ScriptedCursor(rows), 2025)


def test_load_inputs_narrows_to_the_ids_and_their_companies():
    rows, shares, deck = fw.load_inputs(ScriptedCursor(current_rows()), 2025, ids=["9"])
    assert [r["id"] for r in rows] == [9]
    assert {k[0] for k in shares} == {"7704"} and deck == {}


def test_load_inputs_refuses_an_id_that_is_not_current():
    with pytest.raises(ValueError, match="11"):
        fw.load_inputs(ScriptedCursor(current_rows()), 2025, ids=[9, 11])


# ---------------------------------------------------------------- F4: write_scoped()

class RecordingCursor:
    def __init__(self, rowcount=1):
        self.calls, self.rowcount_value = [], rowcount
        self.connection = types.SimpleNamespace(commit=_boom("commit"))

    def execute(self, sql, params=None):
        self.calls.append((sql, params))
        self.rowcount = self.rowcount_value


def changes_for(*ids):
    rows, shares, deck = inputs()
    by = {c["id"]: c for c in fw.diff(rows, fw.targets(rows, shares, deck))}
    return [by[i] for i in ids]


def test_write_scoped_statement_is_pinned():
    # SET and WHERE name columns in a fixed order that the parameter tuple follows; two text columns swapped would
    # still run and write the wrong column, so the whole statement is compared
    assert norm(fw.SCOPED_SQL) == norm(SCOPED)


def test_write_scoped_writes_each_change_with_its_guard():
    cur = RecordingCursor()
    fw.write_scoped(cur, changes_for(9), ids={"9"})
    (sql, params), = cur.calls
    assert sql is fw.SCOPED_SQL
    assert params == (D("44.060"), "annual_report_item", "Revenue", "consolidated_revenue", None,
                      9, "子系統",
                      D("100.000"), "annual_report_item", "Revenue", "consolidated_revenue", None)


def test_write_scoped_raises_when_the_row_moved():
    with pytest.raises(fw.StaleRow):
        fw.write_scoped(RecordingCursor(rowcount=0), changes_for(9), ids={9})


def test_write_scoped_refuses_an_id_outside_its_scope_before_writing():
    cur = RecordingCursor()
    with pytest.raises(ValueError, match="outside the scope"):
        fw.write_scoped(cur, changes_for(9, 1), ids={9})     # the stray one second: nothing may be written first
    assert cur.calls == []


# ---------------------------------------------------------------- F5: blocking_findings()

def test_blocking_findings_narrow_to_the_scope(monkeypatch):
    found = [{"stock_id": "1303", "problem": "x"}, {"stock_id": "2330", "problem": "y"}]
    monkeypatch.setattr(fw, "check_mx_shared_line", lambda cur: list(found))
    assert fw.blocking_findings(None, stock_ids={"1303"}) == [found[0]]
    assert fw.blocking_findings(None, stock_ids={"9999"}) == []
    assert fw.blocking_findings(None) == found


# ---------------------------------------------------------------- F6: --dry-run

def run_dry(sim, monkeypatch):
    monkeypatch.setattr(fw, "get_connection", lambda: sim)
    monkeypatch.setattr(fw, "check_mx_shared_line", sim.mx)
    monkeypatch.setattr(sys, "argv", ["fill_weight", "--dry-run"])
    return fw.main()


def test_dry_run_is_read_only_and_lists_the_changes(monkeypatch, capsys):
    sim = Sim(table())
    assert run_dry(sim, monkeypatch) == 0
    kinds = [k for k, _ in sim.log]
    assert kinds[:2] == ["set_read_only", "show"]
    assert not {"clear", "fill"} & set(kinds)
    assert sim.rolled_back and sim.closed
    assert sim.rows == {r["id"]: r for r in table()}
    out = capsys.readouterr().out
    assert f"differ from what the current data gives: {len(DIFFERING)}" in out and "id 9 7704" in out
    # the summary line names what it counts, and the four outcomes add up to every exposure
    assert "held NULL as Too_Coarse" not in out
    assert ("exposures 11  resolved 8 (of which 2 sum several lines)  unresolved 1  "
            "blocked (item named, weight_status blocks autofill) 1 (Too_Coarse 1)  no item 1") in out
    assert len(current_rows()) == 11 == 8 + 1 + 1 + 1


def test_dry_run_still_reports_when_the_full_write_would_be_refused(monkeypatch, capsys):
    sim = Sim(table(), [{"stock_id": "1001", "problem": "x"}])
    assert run_dry(sim, monkeypatch) == 1
    out = capsys.readouterr().out
    assert "id 9 7704" in out and out.rstrip().splitlines()[-1].startswith("FULL-TABLE WRITE WOULD BE REFUSED")


def test_dry_run_stops_when_the_transaction_is_not_read_only(monkeypatch, capsys):
    sim = Sim(table(), read_only="off")
    with pytest.raises(RuntimeError, match="not read-only"):
        run_dry(sim, monkeypatch)
    assert [k for k, _ in sim.log] == ["set_read_only", "show"]
    assert sim.rolled_back and sim.closed
