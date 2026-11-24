"""Fill weight_pct on tw.company_industry_exposure from the annual report.

This does no matching. Each exposure already names the product line or lines it
is read off (weight_item), so all that happens here is a lookup of those exact
lines in tw.product_revenue.

A node can own several of a company's reported lines, and the exposure's weight
is their total: 創意 books 委託設計(NRE) 23.5% and 晶圓產品 75.4% separately, but
both are its ASIC design service business, so A4-05 carries 98.9%. Components are
written as "line A + line B"; if any one of them fails to resolve the whole
exposure is left NULL rather than given a partial sum, which would understate it
in exactly the way the old keyword matcher did.

That is the whole point of the rewrite. The predecessor guessed the line from a
keyword table, which silently caught side businesses and missed the main one —
中美晶 came out at 1.1% when the line that mattered was 81.1%, and nothing in
the output looked wrong. A share that cannot be looked up is left NULL here
rather than approximated.

Shares come from tw.product_revenue_share rather than the base table: roughly a
quarter of reports print amounts and no ratio, and that view derives the share
from the amounts while recording that it did (pct_is_derived). weight_source
keeps the distinction so a derived share is never mistaken for a printed one.

A share is written with its type and denominator (R020). Every share here is a
revenue share against consolidated revenue, because that is what the annual
report's 營業比重 table measures; a capacity or strategic weight would be a
different kind of number and is not derivable from this source.

A second source exists for the companies the annual report cannot serve. 64 of
them file one line too coarse to split (R020), and 辛耘 is the case that shows
what that costs: its report gives only 銷貨收入 / 勞務收入 / 其他營業收入, so
nothing in it separates the equipment it builds from the equipment it
distributes, which is the R022 line deciding how much of it is a distributor.
Its investor-conference deck draws exactly that line.

The deck is a fallback, not a branch: a line is looked up in the annual report
first and in tw.conference_product_mix only when the report does not have it.
That, and not evidence_kind, is what keeps a deck from overwriting a filing —
evidence_kind says where the exposure's evidence came from, which is a different
question. 台光電, 台燿 and 聯茂 are all evidenced by a deck and all read their
weight off 銅箔基板, a line their annual reports print; keying on evidence_kind
would have sent those three to a table that has never held a row for them.

Where a deck gives several periods the most recent one wins. That is a choice
with a cost worth naming: the newer the period, the less of it can be checked.
辛耘's FY2025 share is verifiable against the filing to two decimals (6,647,828
of 11,371,368 is 58.46% against the 58 printed) and its 2026/Q2 share is not,
because no 2026 Q2 income statement exists for any company yet.

Shares are cleared before being rewritten, so a weight_item that stops matching
leaves no stale number behind.

It refuses to fill anything while check_industry's [mx_shared_line] reports a
shared revenue line in a shape R020(2) does not allow, and exits non-zero so
db.verify stops there. A refusal does not undo shares an earlier run wrote.

The computation is split from the write (W-D3, tmp/rules_mx/process_review/wd3/
FILL_WEIGHT_DESIGN_v3.md). targets() decides, from the inputs alone, what the
five weight columns of every row should be; there is one definition of that and
every mode uses it. The full-table run still writes with its two original
statements, unchanged, because a new statement's first contact with the real
database must not be a full-table write. write_scoped() is the other writer: it
exists for the classification gate, touches only the ids it is given, never
commits, and refuses a row that changed since it was read. It has no command
line and the gate is its only intended caller.

--dry-run is a report, not a rehearsal: a READ ONLY transaction on its own
connection, listing every row whose five columns differ from their target
(W8). It prints that list even when the shared-line check would refuse the
full-table write, because those are the times the list matters most.

A full-table write is suspended by an owner ruling of 2026-11-19 until the
backlog-cleanup and change-log designs exist: it would rewrite existing rows
with no per-row ruling and no record of their old values (--dry-run lists
which).

    python -m db.fill_weight --dry-run
    python -m db.fill_weight
"""

import argparse
import sys
from collections import Counter
from decimal import ROUND_HALF_UP, Decimal

from psycopg2.extras import RealDictCursor

from db.check_industry import check_mx_shared_line
from db.connection import get_connection, get_cursor
from db.weight_status import blocks_autofill

FISCAL_YEAR = 2025

# weight_pct is NUMERIC(6,3); PostgreSQL rounds a numeric half away from zero, which for these positive shares is
# ROUND_HALF_UP. A target is compared with the stored value at the stored precision.
STORED = Decimal("0.001")
WEIGHT_COLUMNS = ("weight_pct", "weight_source", "weight_type", "weight_basis", "weight_status")

# The three reads and the two full-table writes are today's statements verbatim (tests/test_fill_weight_split.py
# compares their text with the frozen copy of the previous version); the row query only selects four more columns.
ROWS_SQL = """
            SELECT e.id, e.stock_id, e.node_code, e.weight_item, e.evidence_kind,
                   e.weight_status,
                   e.weight_pct, e.weight_source, e.weight_type::text AS weight_type, e.weight_basis,
                   s.name
            FROM tw.company_industry_exposure e
            JOIN tw.stocks s ON s.stock_id = e.stock_id
            WHERE e.effective_to IS NULL
        """

SHARES_SQL = """
            SELECT stock_id, item, pct_effective, pct_is_derived
            FROM tw.product_revenue_share
            WHERE fiscal_year = %s AND pct_effective IS NOT NULL
        """

# Most recent period per line. A deck reprints several years on one
# slide, and DISTINCT ON picks the latest rather than summing them,
# which is the whole difference between a mix and a time series. The
# share is against that period's own total, never a mix of periods.
DECK_SQL = """
            WITH usable AS (
                SELECT * FROM tw.conference_product_mix
                WHERE axis IN ('product', 'business_unit')
            ), totals AS (
                SELECT stock_id, period_label, sum(revenue) AS total
                FROM usable WHERE revenue IS NOT NULL
                GROUP BY stock_id, period_label
            )
            SELECT DISTINCT ON (u.stock_id, u.item)
                   u.stock_id, u.item,
                   COALESCE(u.pct, round(u.revenue * 100.0 / t.total, 4)) AS pct,
                   u.pct IS NULL AS pct_is_derived
            FROM usable u
            LEFT JOIN totals t USING (stock_id, period_label)
            WHERE COALESCE(u.pct, CASE WHEN t.total > 0 THEN 1 END) IS NOT NULL
            ORDER BY u.stock_id, u.item, u.period_end DESC
        """

CLEAR_SQL = """
            UPDATE tw.company_industry_exposure
               SET weight_pct = NULL, weight_source = NULL,
                   weight_type = NULL, weight_basis = NULL
             WHERE effective_to IS NULL
        """

FILL_SQL = """
                UPDATE tw.company_industry_exposure
                   SET weight_pct = %s, weight_source = %s,
                       weight_type = 'Revenue', weight_basis = 'consolidated_revenue',
                       -- a row that now has a share has no absence left to explain
                       weight_status = NULL
                 WHERE id = %s
            """

# The scoped writer's guard: the row must still be current, still name the weight_item the target was computed from
# (otherwise a share of the old composition lands on the new one), and still hold the five values it was read with.
SCOPED_SQL = """
    UPDATE tw.company_industry_exposure
       SET weight_pct = %s, weight_source = %s, weight_type = %s,
           weight_basis = %s, weight_status = %s
     WHERE id = %s AND effective_to IS NULL
       AND weight_item IS NOT DISTINCT FROM %s
       AND weight_pct IS NOT DISTINCT FROM %s
       AND weight_source IS NOT DISTINCT FROM %s
       AND weight_type IS NOT DISTINCT FROM %s
       AND weight_basis IS NOT DISTINCT FROM %s
       AND weight_status IS NOT DISTINCT FROM %s
"""


class StaleRow(Exception):
    """A row the scoped writer was told to change no longer holds the values the change was computed from."""


def say(line):
    """print, on a console that cannot encode every product name.

    The Windows console is cp950 and 丙烯腈 is not in it. A bare print raised
    UnicodeEncodeError from inside the transaction, after the shares had been
    read and before a single one was written — a run that reported nothing,
    wrote nothing, and looked like a crash in the lookup.
    """
    enc = sys.stdout.encoding or "utf-8"
    print(line.encode(enc, "replace").decode(enc, "replace"))


def load_inputs(cur, year, ids=None):
    """(rows, shares, deck). Read-only. ids narrows the rows, and the shares and deck to those rows' companies, in
    Python after the read, so the SQL is the same in every mode."""
    cur.execute(ROWS_SQL)
    rows = [dict(r) for r in cur.fetchall()]
    for r in rows:
        missing = [c for c in WEIGHT_COLUMNS if c not in r]
        if missing:
            raise ValueError(f"row {r.get('id')} was read without {missing}")

    cur.execute(SHARES_SQL, (year,))
    shares = {(r["stock_id"], r["item"]): (r["pct_effective"], r["pct_is_derived"])
              for r in cur.fetchall()}

    cur.execute(DECK_SQL)
    deck = {(r["stock_id"], r["item"]): (r["pct"], r["pct_is_derived"])
            for r in cur.fetchall()}

    if ids is not None:
        wanted = {int(i) for i in ids}
        rows = [r for r in rows if r["id"] in wanted]
        got = {r["id"] for r in rows}
        # raise, not assert: this is the gate's scope guard and must survive python -O
        if got != wanted:
            raise ValueError(f"ids not among the current rows: {sorted(wanted - got)}")
        companies = {r["stock_id"] for r in rows}
        shares = {k: v for k, v in shares.items() if k[0] in companies}
        deck = {k: v for k, v in deck.items() if k[0] in companies}
    return rows, shares, deck


def targets(rows, shares, deck):
    """One target per row: what its five weight columns should hold, and why. Pure.

    outcome is resolved, unresolved, blocked or no_item. Only resolved carries a share; the other three carry NULL in
    all four columns and keep their weight_status (D6 甲: no weight, no source).
    """
    out = []
    for r in rows:
        t = {"id": r["id"], "stock_id": r["stock_id"], "node_code": r["node_code"], "name": r.get("name"),
             "weight_item": r["weight_item"], "outcome": None, "pct": None, "parts": 0, "from_deck": False,
             "lines": [], "missing": [],
             "after": {"weight_pct": None, "weight_source": None, "weight_type": None, "weight_basis": None,
                       "weight_status": r["weight_status"]}}
        out.append(t)
        if not r["weight_item"]:
            t["outcome"] = "no_item"
            continue
        # A weight_item is kept as evidence even when the filing is too coarse to
        # give the node a total (R020). Those rows name a real reported line, so
        # they would resolve here — and the number would be the line's, not the
        # node's. They stay NULL. The test is weight_status, not evidence_kind:
        # the reason lives in its own column now, and evidence_kind only says
        # what the evidence was.
        if blocks_autofill(r["weight_status"]):
            t["outcome"] = "blocked"
            continue
        parts = [p.strip() for p in r["weight_item"].split(" + ")]
        found, from_deck = [], False
        for part in parts:
            got, table = shares.get((r["stock_id"], part)), "product_revenue_share"
            if got is None:
                got, table = deck.get((r["stock_id"], part)), "conference_product_mix"
                from_deck = from_deck or got is not None
            found.append(got)
            if got is not None:
                t["lines"].append({"stock_id": r["stock_id"], "item": part, "pct_effective": got[0],
                                   "pct_is_derived": got[1], "table": table})
        if any(f is None for f in found):
            t["outcome"] = "unresolved"
            t["missing"] = [p for p, f in zip(parts, found) if f is None]
            continue
        derived = any(f[1] for f in found)
        if from_deck:
            source = "investor_conf_derived" if derived else "investor_conf"
        else:
            source = "annual_report_item_derived" if derived else "annual_report_item"
        t.update(outcome="resolved", pct=sum(f[0] for f in found), parts=len(parts), from_deck=from_deck)
        t["after"] = {"weight_pct": Decimal(t["pct"]).quantize(STORED, rounding=ROUND_HALF_UP),
                      "weight_source": source, "weight_type": "Revenue", "weight_basis": "consolidated_revenue",
                      # a row that now has a share has no absence left to explain
                      "weight_status": None}
    return out


def diff(rows, tgts):
    """The rows whose five weight columns differ from their target, with both sides. Pure."""
    by_id = {r["id"]: r for r in rows}
    changes = []
    for t in tgts:
        before = {c: by_id[t["id"]][c] for c in WEIGHT_COLUMNS}
        if before != t["after"]:
            changes.append({"id": t["id"], "stock_id": t["stock_id"], "node_code": t["node_code"],
                            "name": t["name"], "weight_item": t["weight_item"], "outcome": t["outcome"],
                            "before": before, "after": dict(t["after"]), "lines": t["lines"]})
    return changes


def write_scoped(cur, changes, ids):
    """For the gate only. Applies changes inside the caller's transaction: never commits, opens no connection.

    Every change's id must be in ids, and the row must still hold the weight_item and five values the change was
    computed from; anything else raises before or instead of writing, and the caller rolls back.
    """
    allowed = {int(i) for i in ids}
    stray = sorted(c["id"] for c in changes if c["id"] not in allowed)
    if stray:
        raise ValueError(f"write_scoped: change(s) for id(s) outside the scope: {stray}")
    for c in changes:
        a, b = c["after"], c["before"]
        cur.execute(SCOPED_SQL, tuple(a[k] for k in WEIGHT_COLUMNS) + (c["id"], c["weight_item"])
                    + tuple(b[k] for k in WEIGHT_COLUMNS))
        if cur.rowcount != 1:
            raise StaleRow(f"id {c['id']}: {cur.rowcount} row(s) still matched the values it was read with")


def blocking_findings(cur, stock_ids=None):
    """check_industry's [mx_shared_line] findings; with stock_ids, only those on these companies (F-D1)."""
    found = check_mx_shared_line(cur)
    if stock_ids is None:
        return found
    scope = {str(s) for s in stock_ids}
    return [b for b in found if str(b["stock_id"]) in scope]


def summarize(tgts, dry_run=False):
    hit = [t for t in tgts if t["outcome"] == "resolved"]
    miss = [t for t in tgts if t["outcome"] == "unresolved"]
    claimed = len(hit) + len(miss)
    coarse = sum(1 for t in tgts if t["outcome"] == "blocked")
    merged = sum(1 for t in hit if t["parts"] > 1)
    from_deck = sum(1 for t in hit if t["from_deck"])
    if dry_run:
        # The full-table line below is pinned to the previous version's output, labels and all; "naming an item"
        # leaves out the blocked rows that name one, and "Too_Coarse" counts every blocking status. The report
        # names what it counts, and its four outcomes add up to the exposures. A row without an item is counted
        # there whatever its weight_status, because targets() tests the item first.
        by_status = sorted(Counter(t["after"]["weight_status"] for t in tgts if t["outcome"] == "blocked").items())
        no_item = sum(1 for t in tgts if t["outcome"] == "no_item")
        say(f"exposures {len(tgts)}  resolved {len(hit)} (of which {merged} sum several lines)  "
            f"unresolved {len(miss)}  "
            f"blocked (item named, weight_status blocks autofill) {coarse} "
            f"({', '.join(f'{s} {n}' for s, n in by_status)})  "
            f"no item {no_item}")
    else:
        say(f"exposures {len(tgts)}  naming an item {claimed}  "
              f"resolved {len(hit)} (of which {merged} sum several lines)  "
              f"unresolved {len(miss)}  "
              f"held NULL as Too_Coarse {coarse}")
    # Kept out of the line above so a change in one source cannot be read as
    # a change in the other.
    say(f"  by source: annual report {len(hit) - from_deck}  "
          f"investor conference {from_deck}")
    if miss:
        say("unresolved (weight_pct stays NULL):")
        for t in miss[:20]:
            say(f"  {t['stock_id']} {t['name']} / {t['node_code']} — "
                  f"unresolved: {t['missing']}")
        if len(miss) > 20:
            say(f"  ... and {len(miss) - 20} more")
    return hit


def report(year):
    """--dry-run: a READ ONLY transaction on its own connection; lists every row that differs from its target."""
    conn = get_connection()
    try:
        cur = conn.cursor(cursor_factory=RealDictCursor)
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("SHOW transaction_read_only")
        mode = cur.fetchone()["transaction_read_only"]
        if mode != "on":
            raise RuntimeError(f"--dry-run: the transaction is not read-only ({mode!r}); nothing read")
        blocked = check_mx_shared_line(cur)
        for b in blocked:
            say(f"  - {b}")
        rows, shares, deck = load_inputs(cur, year)
        tgts = targets(rows, shares, deck)
        summarize(tgts, dry_run=True)
        changes = diff(rows, tgts)
        say(f"rows whose weight columns differ from what the current data gives: {len(changes)}")
        for c in changes:
            say(f"  id {c['id']} {c['stock_id']} {c['name']} / {c['node_code']} [{c['outcome']}] "
                f"item {c['weight_item']!r}")
            say(f"      before {c['before']}")
            say(f"      after  {c['after']}")
            say(f"      lines  {c['lines']}")
        print("--dry-run: nothing written (read-only transaction)")
        if blocked:
            say(f"FULL-TABLE WRITE WOULD BE REFUSED: {len(blocked)} shared-line shape problem(s) (R020(2)-MX; "
                "python -m db.check_industry --check mx_shared_line)")
            return 1
        return 0
    finally:
        try:
            conn.rollback()
        finally:
            conn.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dry-run", action="store_true", help="report without writing")
    ap.add_argument("--year", type=int, default=FISCAL_YEAR)
    args = ap.parse_args()

    if args.dry_run:
        return report(args.year)

    with get_cursor() as cur:
        # Before anything is read or written. db.verify prints only the last 25 lines of this run, so the refusal is
        # the last line.
        blocked = check_mx_shared_line(cur)
        if blocked:
            for b in blocked:
                say(f"  - {b}")
            say(f"REFUSING TO FILL: {len(blocked)} shared-line shape problem(s) (R020(2)-MX; "
                "python -m db.check_industry --check mx_shared_line); nothing written")
            return 1
        rows, shares, deck = load_inputs(cur, args.year)
        hit = summarize(targets(rows, shares, deck))

        cur.execute(CLEAR_SQL)
        for t in hit:
            cur.execute(FILL_SQL, (t["pct"], t["after"]["weight_source"], t["id"]))

    print(f"filled {len(hit)} weights")


if __name__ == "__main__":
    sys.exit(main())
