"""Write one classification write package into db/industry_data.py and the database.

    python tools/apply_industry_package.py render  PKG.json             # read-only, writes PKG.md for review
    python tools/apply_industry_package.py dry     PKG.json --sha X     # one transaction, verified, rolled back
    python tools/apply_industry_package.py members PKG.json --sha X     # edits db/industry_data.py
    python tools/apply_industry_package.py commit  PKG.json --sha X     # as dry, committed only if all matches

X is the package hash printed by render: a package changed after review is refused. Run dry first: before members
it works on a temporary copy of the data file, so a package the seeder refuses never reaches the repo. Run commit
straight after members, one package at a time: in between, a plain db.seed_industry run would write the rows.

Package keys (all lists optional, every value literal):
    fiscal_year      int
    dates            {stock_id, source_file, filing_date}
    revenue_rows     {op: insert|update|restore|retract, stock_id, item, ...}
                       insert: revenue, pct, method, source_file
                       update: the same plus before: [revenue, pct, method]
                       restore: as update, on a retracted row, which it makes live again
                       retract: retracted_reason, before
    revenue_status   {stock_id, changes: {column: [old, new]}}
    rows             new exposure rows, every key of ROW_KEYS present
    updates          {stock_id, name, node_code, old: [member tuple], new: [member tuple]}

Nothing here runs db.fill_weight or db.verify, deletes an exposure row, or commits to git.
"""
import argparse
import ast
import contextlib
import hashlib
import io
import json
import sys
import tempfile
from collections import Counter
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.patch_file import patch_files  # noqa: E402

DATA = ROOT / "db" / "industry_data.py"
LISTS = ("dates", "revenue_rows", "revenue_status", "rows", "updates")
ROW_KEYS = ("stock_id", "name", "node_code", "role", "weight_item", "evidence", "evidence_kind", "exposure_type",
            "weight_status", "effective_from", "known_date", "evidence_period_end")
FILLED = tuple(k for k in ROW_KEYS if k != "name")
REQUIRED = ("stock_id", "name", "node_code", "role", "evidence", "evidence_kind", "exposure_type", "effective_from")
# Positions 1..6 of a member tuple in db/industry_data.py are these columns.
MEMBER_COLUMNS = ("role", "weight_item", "evidence_kind", "evidence", "exposure_type", "weight_status")
REVENUE_KEYS = ("revenue", "pct", "method", "source_file")
STATUS_COLUMNS = ("persisted_rows", "status", "detail")
# The methods the annual-report parser owns; a test keeps them equal to the scraper's own tuple.
READER_METHODS = ("table", "lines", "prose", "table-amounts")
# Statuses that say the filing was read and holds no usable mix, so no row of the company is current.
NO_ROWS_STATUSES = ("no_section", "parse_conflict")
ITEM_KEYS = {"dates": ("stock_id", "source_file", "filing_date"), "revenue_status": ("stock_id", "changes"),
             "updates": ("stock_id", "name", "node_code", "old", "new")}
# db.seed_industry dates these kinds from the annual report; a test keeps it equal to the seeder's own tuple.
DATED_KINDS = ("annual_report_table", "annual_report_prose")


# ---- package

def validate(pkg):
    errors = [f"unknown key: {k}" for k in pkg if k not in LISTS + ("fiscal_year", "title")]
    if not isinstance(pkg.get("fiscal_year"), int):
        errors.append("fiscal_year must be an integer")
    if not any(pkg.get(k) for k in LISTS):
        errors.append("the package writes nothing")
    for name, keys in ITEM_KEYS.items():
        for item in pkg.get(name, []):
            if set(item) != set(keys) or not all(item.values()):
                errors.append(f"{name} {item.get('stock_id')}: needs exactly {list(keys)}, none empty")
    if errors:
        return errors
    for r in pkg.get("rows", []):
        where = (r.get("stock_id"), r.get("node_code"))
        if set(r) != set(ROW_KEYS):
            errors.append(f"row {where}: missing {sorted(set(ROW_KEYS) - set(r))}, extra {sorted(set(r) - set(ROW_KEYS))}")
        errors += [f"row {where}: {k} is empty" for k in REQUIRED if not r.get(k)]
    for u in pkg.get("updates", []):
        old, new = u["old"], u["new"]
        if old[0] != u["name"] or new[0] != u["name"] or old == new or not {len(old), len(new)} <= {6, 7}:
            errors.append(f"update {u['stock_id']} {u['node_code']}: bad old / new tuple")
    for o in pkg.get("revenue_rows", []):
        where = (o.get("stock_id"), o.get("item"))
        need = {"insert": REVENUE_KEYS, "update": REVENUE_KEYS + ("before",), "restore": REVENUE_KEYS + ("before",),
                "retract": ("retracted_reason", "before")}.get(o.get("op"))
        if need is None:
            errors.append(f"revenue {where}: unknown op {o.get('op')!r}")
            continue
        if set(o) - {"fiscal_year"} != set(need) | {"op", "stock_id", "item"}:
            errors.append(f"revenue {where}: keys for {o['op']} must be {sorted(need)}")
        if o.get("fiscal_year", pkg.get("fiscal_year")) != pkg.get("fiscal_year"):
            errors.append(f"revenue {where}: fiscal_year differs from the package")
        if "before" in need and len(o.get("before") or []) != 3:
            errors.append(f"revenue {where}: before must be [revenue, pct, method]")
    for s in pkg.get("revenue_status", []):
        errors += [f"status {s['stock_id']}: column {c} may not be changed" for c in s["changes"]
                   if c not in STATUS_COLUMNS]
        errors += [f"status {s['stock_id']}: {c} needs [old, new]" for c, v in s["changes"].items() if len(v) != 2]
    for name, key in (("dates", ("stock_id",)), ("revenue_rows", ("stock_id", "item")),
                      ("revenue_status", ("stock_id",)), ("rows", ("stock_id", "node_code")),
                      ("updates", ("stock_id", "node_code"))):
        seen = Counter(tuple(x.get(k) for k in key) for x in pkg.get(name, []))
        errors += [f"{name}: {k} listed twice" for k, n in seen.items() if n > 1]
    return errors


def package_hash(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()[:16]


def load(path, sha=None):
    if sha is not None and sha != package_hash(path):
        raise SystemExit(f"REFUSED: the package hash is {package_hash(path)}, not {sha}; it changed after review")
    pkg = json.loads(Path(path).read_text(encoding="utf-8"))
    errors = validate(pkg)
    if errors:
        raise SystemExit("REFUSED: bad package\n  " + "\n  ".join(errors[:30]))
    return pkg


# ---- db/industry_data.py

def member_tuple(r):
    values = (r["name"],) + tuple(r[c] for c in MEMBER_COLUMNS)
    return values if r["weight_status"] else values[:-1]


def members_of(text):
    for node in ast.parse(text).body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == "MEMBERS":
            return node.value, ast.literal_eval(node.value)
    raise SystemExit("MEMBERS not found")


def in_file(members, pkg):
    """How many of the package's new or changed tuples the file already holds, and how many there are."""
    wanted = [(r["node_code"], member_tuple(r)) for r in pkg.get("rows", [])]
    wanted += [(u["node_code"], tuple(u["new"])) for u in pkg.get("updates", [])]
    return sum(t in members.get(node, []) for node, t in wanted), len(wanted)


def edit_members(data, pkg):
    """Add the new tuples and replace the updated ones; refuses anything beyond the package."""
    text = Path(data).read_bytes().decode("utf-8")
    nl = "\r\n" if "\r\n" in text else "\n"
    literal, old = members_of(text)
    lines = text.split(nl)
    keys = [k.value for k in literal.keys]
    rows, updates = pkg.get("rows", []), pkg.get("updates", [])
    if in_file(old, pkg)[0]:
        raise SystemExit("REFUSED: the file already holds tuples of this package")

    add = {}
    for r in rows:
        add.setdefault(r["node_code"], []).append(f"        {member_tuple(r)!r},")
    missing = sorted(n for n in add if n not in keys)
    pairs = []
    for u in updates:
        value = literal.values[keys.index(u["node_code"])]
        hits = [e for e in value.elts if ast.literal_eval(e) == tuple(u["old"])]
        if len(hits) != 1:
            raise SystemExit(f"REFUSED: old tuple of {u['stock_id']} {u['node_code']} found {len(hits)} times")
        before = nl.join(lines[hits[0].lineno - 1:hits[0].end_lineno]) + nl
        pairs.append((before, f"        {tuple(u['new'])!r},{nl}"))
    for i, key in enumerate(keys):
        last = i == len(keys) - 1
        if key not in add and not (last and missing):
            continue
        close = literal.values[i].end_lineno          # 1-based line of this node's "    ],"
        stop = literal.end_lineno if last else literal.keys[i + 1].lineno
        anchor = lines[close - 1:stop]
        assert anchor[0] == "    ],", (key, anchor[0])
        new = add.get(key, []) + anchor
        if last and missing:
            fresh = []
            for node in missing:
                fresh += [f'    "{node}": ['] + add[node] + ["    ],"]
            new = new[:-1] + fresh + new[-1:]
        pairs.append((nl.join(anchor) + nl, nl.join(new) + nl))

    def check(path, new_text):
        now = members_of(new_text)[1]
        assert set(now) == set(old) | set(add), "node keys differ"
        gained, lost = Counter(), Counter()
        for node, members in now.items():
            was, is_ = Counter(old.get(node, [])), Counter(members)
            gained.update((node, m) for m in (is_ - was).elements())
            lost.update((node, m) for m in (was - is_).elements())
        assert lost == Counter((u["node_code"], tuple(u["old"])) for u in updates), "an unexpected loss"
        assert gained == Counter([(r["node_code"], member_tuple(r)) for r in rows]
                                 + [(u["node_code"], tuple(u["new"])) for u in updates]), "not the package"

    patch_files({str(data): pairs}, check=check)


# ---- checks (pure: tables are lists of dicts)

def same(a, b):
    """Equality that ignores how a number or date was serialised."""
    if a is None or b is None:
        return a is b
    if isinstance(a, (int, float, Decimal)) or isinstance(b, (int, float, Decimal)):
        return float(a) == float(b)
    return str(a) == str(b)


def index(tables, name, key):
    return {tuple(int(r[k]) if k == "fiscal_year" else r[k] for k in key): r for r in tables[name]}


def status_index(tables):
    return index(tables, "status", ("stock_id", "fiscal_year"))


def revenue_index(tables):
    return index(tables, "revenue", ("stock_id", "fiscal_year", "item"))


def current_exposure(tables):
    return {(r["stock_id"], r["node_code"]): r for r in tables["exposure"] if r["effective_to"] is None}


def changed_columns(update):
    """Member-tuple columns that differ, as {column: new value}."""
    was, will = dict(zip(MEMBER_COLUMNS, update["old"][1:])), dict(zip(MEMBER_COLUMNS, update["new"][1:]))
    return {c: will.get(c) for c in MEMBER_COLUMNS if was.get(c) != will.get(c)}


def corrected(pkg):
    """The updates the seeder counts as corrections: it does not compare weight_status."""
    return sum(bool(set(changed_columns(u)) - {"weight_status"}) for u in pkg.get("updates", []))


def backfills(tables, pkg):
    """Existing rows whose empty known_date the seeder fills once this package writes a filing date."""
    dates = {d["stock_id"]: d["filing_date"] for d in pkg.get("dates", [])}
    return {(r["stock_id"], r["node_code"]): dates[r["stock_id"]] for r in current_exposure(tables).values()
            if r["stock_id"] in dates and r["evidence_kind"] in DATED_KINDS and r["known_date"] is None}


def unsupported(row, update):
    """Why the seeder would not leave this row as the new tuple says, or None."""
    new, has_share = changed_columns(update), row["weight_pct"] is not None
    if has_share and "weight_item" in new and not any(update["new"][6:]):
        return "weight_item changes but the row keeps its old weight_pct"
    if has_share and set(new) == {"weight_status"}:
        return "the seeder does not set weight_status on a row that has a weight_pct"
    kinds = (update["old"][3], update["new"][3])
    if kinds[0] != kinds[1] and not set(kinds) <= set(DATED_KINDS):
        return "changing evidence_kind re-dates the row; this tool does not cover that"
    return None


def preconditions(tables, pkg, names=None):
    """Why the package no longer fits the tables as they stand; also what makes a second run stop."""
    fy, errors = pkg["fiscal_year"], []
    status, revenue, live = status_index(tables), revenue_index(tables), current_exposure(tables)
    for d in pkg.get("dates", []):
        row = status.get((d["stock_id"], fy))
        if row is None or row["filing_date"] is not None or row["source_file"] != d["source_file"]:
            errors.append(f"date {d['stock_id']}: no status row with a NULL filing_date and this source_file")
    for o in pkg.get("revenue_rows", []):
        key, row = (o["stock_id"], fy, o["item"]), revenue.get((o["stock_id"], fy, o["item"]))
        if o["op"] == "insert":
            if row is not None:
                errors.append(f"revenue {key}: already exists")
        elif row is None or (row["retracted_at"] is None) == (o["op"] == "restore"):
            errors.append(f"revenue {key}: no {'retracted' if o['op'] == 'restore' else 'live'} row to {o['op']}")
        elif not all(same(row[c], v) for c, v in zip(("revenue", "pct", "method"), o["before"])):
            errors.append(f"revenue {key}: before differs")
    for s in pkg.get("revenue_status", []):
        row = status.get((s["stock_id"], fy))
        errors += [f"status {s['stock_id']}: {c} before differs" for c, (was, _) in s["changes"].items()
                   if row is None or not same(row[c], was)]
    for r in pkg.get("rows", []):
        if (r["stock_id"], r["node_code"]) in live:
            errors.append(f"row {r['stock_id']} {r['node_code']}: already exists")
    for u in pkg.get("updates", []):
        row = live.get((u["stock_id"], u["node_code"]))
        if row is None or not all(same(row[c], v) for c, v in zip(MEMBER_COLUMNS[:5], u["old"][1:6])):
            errors.append(f"update {u['stock_id']} {u['node_code']}: the current row is not the old tuple")
        elif unsupported(row, u):
            errors.append(f"update {u['stock_id']} {u['node_code']}: {unsupported(row, u)}")
    if names is not None:
        errors += [f"{x['stock_id']}: {x['name']} is not the name of that active stock"
                   for x in pkg.get("rows", []) + pkg.get("updates", []) if names.get(x["name"]) != x["stock_id"]]
    return errors


def diff_rows(before, after, want, free, label):
    """Every row must be its expected form; `free` columns are checked by the caller or not at all."""
    errors = [f"{label} {k}: row appeared" for k in set(after) - set(want)]
    errors += [f"{label} {k}: row missing" for k in set(want) - set(after)]
    for key in set(want) & set(after):
        errors += [f"{label} {key}: {c} is {after[key][c]!r}, expected {want[key].get(c)!r}" for c in after[key]
                   if c not in free.get(key, ()) and not same(after[key][c], want[key].get(c))]
    return errors


def check_status(before, after, pkg):
    want = {k: dict(r) for k, r in status_index(before).items()}
    for d in pkg.get("dates", []):
        want[(d["stock_id"], pkg["fiscal_year"])]["filing_date"] = d["filing_date"]
    for s in pkg.get("revenue_status", []):
        want[(s["stock_id"], pkg["fiscal_year"])].update({c: new for c, (_, new) in s["changes"].items()})
    return diff_rows(before, status_index(after), want, {}, "status")


def check_revenue(before, after, pkg):
    fy, errors = pkg["fiscal_year"], []
    want, free, now = dict(revenue_index(before)), {}, revenue_index(after)
    for o in pkg.get("revenue_rows", []):
        key = (o["stock_id"], fy, o["item"])
        free[key] = ("updated_at",)
        if o["op"] == "insert":
            want[key] = {"stock_id": o["stock_id"], "fiscal_year": fy, "item": o["item"], "retracted_at": None,
                         "retracted_reason": None, **{c: o[c] for c in REVENUE_KEYS}}
        elif o["op"] == "update":
            want[key] = dict(want[key], **{c: o[c] for c in REVENUE_KEYS})
        elif o["op"] == "restore":
            want[key] = dict(want[key], retracted_at=None, retracted_reason=None, **{c: o[c] for c in REVENUE_KEYS})
        else:
            want[key] = dict(want[key], retracted_reason=o["retracted_reason"])
            free[key] = ("retracted_at",)
            if key in now and now[key]["retracted_at"] is None:
                errors.append(f"revenue {key}: not retracted")
    return errors + diff_rows(before, now, want, free, "revenue")


def check_exposure(before, after, pkg):
    old = {r["id"]: r for r in before["exposure"]}
    new = {r["id"]: r for r in after["exposure"]}
    errors = [f"exposure {old[i]['stock_id']} {old[i]['node_code']}: row disappeared" for i in set(old) - set(new)]
    updates = {(u["stock_id"], u["node_code"]): u for u in pkg.get("updates", [])}
    fills = backfills(before, pkg)
    changed = set()
    for i in set(old) & set(new):
        columns = {c for c in old[i] if not same(old[i][c], new[i][c])}
        key = (old[i]["stock_id"], old[i]["node_code"])
        u = updates.get(key) if old[i]["effective_to"] is None else None
        fill = fills.get(key) if old[i]["effective_to"] is None else None
        want = changed_columns(u) if u else {}
        if u and want.get("weight_status") and set(want) != {"weight_status"} and old[i]["weight_pct"] is not None:
            want["weight_pct"] = None                    # the seeder drops the share a status replaces
        if fill:
            want["known_date"] = fill
        if columns:
            changed.add(key)
        if columns != set(want):
            errors.append(f"exposure {key}: existing row changed in {sorted(columns)}, expected {sorted(want)}")
        errors += [f"exposure {key}: {c} is not the new value" for c, v in want.items() if not same(new[i][c], v)]
    errors += [f"exposure {k}: update not applied" for k in set(updates) - changed]

    added = [r for i, r in new.items() if i not in old]
    want = {(r["stock_id"], r["node_code"]): r for r in pkg.get("rows", [])}
    got = Counter((r["stock_id"], r["node_code"]) for r in added)
    errors += [f"exposure {k}: unexpected new row" for k in got if k not in want or got[k] > 1]
    errors += [f"exposure {k}: new row missing" for k in set(want) - set(got)]
    for row in added:
        r = want.get((row["stock_id"], row["node_code"]))
        if r is None:
            continue
        errors += [f"exposure {r['stock_id']} {r['node_code']}: {c} is {row[c]!r}, expected {r.get(c)!r}"
                   for c in row if c not in ("id", "created_at") and not same(row[c], r[c] if c in FILLED else None)]
    return errors


def integrity(tables, pkg):
    """Companies of the revenue part whose status row disagrees with their live revenue rows."""
    fy = pkg["fiscal_year"]
    ids = {x["stock_id"] for x in pkg.get("revenue_rows", []) + pkg.get("revenue_status", [])}
    current = [r for r in tables["revenue"] if int(r["fiscal_year"]) == fy and r["retracted_at"] is None]
    live = Counter(r["stock_id"] for r in current)
    producers = {(r["stock_id"], r["method"] in READER_METHODS) for r in current}
    found = set()
    for sid in ids:
        row = status_index(tables).get((sid, fy))
        if {(sid, True), (sid, False)} <= producers:
            found.add(f"{sid}: live rows from two producers (parser and other)")
        if row is not None and row["status"] in NO_ROWS_STATUSES and live[sid]:
            found.add(f"{sid}: status {row['status']} with live rows")
        if row is None:
            found.add(f"{sid}: no status row")
        elif row["persisted_rows"] is not None and int(row["persisted_rows"]) != live[sid]:
            found.add(f"{sid}: persisted_rows {row['persisted_rows']}, live rows {live[sid]}")
        elif row["status"] == "ok" and not live[sid]:
            found.add(f"{sid}: status ok with no live row")
    return found


def check(before, after, pkg):
    return (check_exposure(before, after, pkg) + check_status(before, after, pkg)
            + check_revenue(before, after, pkg) + sorted(integrity(after, pkg)))


# ---- database

def plain(v):
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    return float(v) if isinstance(v, Decimal) else str(v)


def read_tables(cur):
    queries = {"exposure": "SELECT * FROM tw.company_industry_exposure ORDER BY id",
               "status": "SELECT * FROM tw.product_revenue_status ORDER BY stock_id, fiscal_year",
               "revenue": "SELECT * FROM tw.product_revenue ORDER BY stock_id, fiscal_year, item"}
    tables = {}
    for name, sql in queries.items():
        cur.execute(sql)
        tables[name] = [{k: plain(v) for k, v in r.items()} for r in cur.fetchall()]
    return tables


def scoped(tables, pkg):
    """All exposure rows, and the revenue rows and status of the package's companies only."""
    ids = {x["stock_id"] for k in LISTS for x in pkg.get(k, [])}
    return {name: rows if name == "exposure" else [r for r in rows if r["stock_id"] in ids]
            for name, rows in tables.items()}


@contextlib.contextmanager
def transaction(readonly):
    """A cursor in one REPEATABLE READ transaction; rolled back unless the caller commits."""
    from psycopg2.extras import RealDictCursor

    from db.connection import get_connection

    conn = get_connection()
    try:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=readonly, autocommit=False)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        cur.execute("SET LOCAL statement_timeout = '120s'")
        cur.execute("SET LOCAL lock_timeout = '15s'")
        yield conn, cur
    finally:
        conn.rollback()
        conn.close()


def names_of_active_stocks(cur):
    cur.execute("SELECT stock_id, name FROM tw.stocks WHERE is_active AND security_type = 'STOCK'")
    return {r["name"]: r["stock_id"] for r in cur.fetchall()}


def write(cur, pkg, data, fill_dates=False):
    """Run the package's statements and, when exposure rows move, the seeder reading `data`. No commit here."""
    fy = pkg["fiscal_year"]

    def one(sql, args, what):
        cur.execute(sql, args)
        if cur.rowcount != 1:
            raise SystemExit(f"REFUSED: {what}: {cur.rowcount} rows affected")

    for d in pkg.get("dates", []):
        one("UPDATE tw.product_revenue_status SET filing_date = %s WHERE stock_id = %s AND fiscal_year = %s "
            "AND filing_date IS NULL AND source_file = %s",
            (d["filing_date"], d["stock_id"], fy, d["source_file"]), f"date {d['stock_id']}")
    for o in pkg.get("revenue_rows", []):
        sid, item = o["stock_id"], o["item"]
        if o["op"] == "retract":
            one("UPDATE tw.product_revenue SET retracted_at = NOW(), retracted_reason = %s "
                "WHERE stock_id = %s AND fiscal_year = %s AND item = %s AND retracted_at IS NULL",
                (o["retracted_reason"], sid, fy, item), f"retract {sid} {item}")
        elif o["op"] == "update":
            one("UPDATE tw.product_revenue SET revenue = %s, pct = %s, method = %s, source_file = %s, "
                "updated_at = NOW() WHERE stock_id = %s AND fiscal_year = %s AND item = %s",
                (o["revenue"], o["pct"], o["method"], o["source_file"], sid, fy, item), f"update {sid} {item}")
        elif o["op"] == "restore":
            one("UPDATE tw.product_revenue SET revenue = %s, pct = %s, method = %s, source_file = %s, "
                "retracted_at = NULL, retracted_reason = NULL, updated_at = NOW() "
                "WHERE stock_id = %s AND fiscal_year = %s AND item = %s AND retracted_at IS NOT NULL",
                (o["revenue"], o["pct"], o["method"], o["source_file"], sid, fy, item), f"restore {sid} {item}")
        else:
            one("INSERT INTO tw.product_revenue (stock_id, fiscal_year, item, revenue, pct, source_file, method) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (sid, fy, item, o["revenue"], o["pct"], o["source_file"], o["method"]), f"insert {sid} {item}")
    for s in pkg.get("revenue_status", []):
        columns = sorted(s["changes"])                  # validate() allows only STATUS_COLUMNS
        one("UPDATE tw.product_revenue_status SET " + ", ".join(f"{c} = %s" for c in columns)
            + " WHERE stock_id = %s AND fiscal_year = %s",
            [s["changes"][c][1] for c in columns] + [s["stock_id"], fy], f"status {s['stock_id']}")

    rows, updates = pkg.get("rows", []), pkg.get("updates", [])
    if not rows and not updates and not fill_dates:
        return
    from db import seed_industry

    if fy != seed_industry.FISCAL_YEAR:
        raise SystemExit(f"REFUSED: the seeder writes fiscal year {seed_industry.FISCAL_YEAR}, not {fy}")
    # The seeder imported the repo file; hand it the one this run is about (a temporary copy in a dry run).
    seed_industry.MEMBERS = members_of(Path(data).read_text(encoding="utf-8"))[1]
    seed_industry.industry_data = SimpleNamespace(__file__=str(data))
    resolved, problems = seed_industry.resolve(cur)
    if problems:
        raise SystemExit("REFUSED: seeder problems: " + "; ".join(problems[:20]))
    counts = seed_industry.sync(cur, resolved, seed_industry.EVIDENCE_PERIOD_END)
    print("seeder: added %d, superseded %d, corrected %d, closed %d, retracted %d" % counts)
    if counts != (len(rows), 0, corrected(pkg), 0, 0):
        raise SystemExit(f"REFUSED: the seeder would do more or less than the package "
                         f"(expected added {len(rows)}, corrected {corrected(pkg)})")


# ---- commands

def render_text(pkg, name, sha, fills=None):
    out = [f"# 寫入內容：{pkg.get('title', name)}", "", f"寫入包 `{name}`，雜湊 `{sha}`，年度 {pkg['fiscal_year']}。", "",
           "｜".join(f"{k} {len(pkg.get(k, []))}" for k in LISTS), ""]
    if pkg.get("dates"):
        out += ["## 申報日（filing_date 由 NULL 改為）", ""]
        out += [f"- {d['stock_id']} {d['filing_date']}（{d['source_file']}）" for d in pkg["dates"]] + [""]
    if pkg.get("revenue_rows"):
        out += ["## 營收列", ""]
        out += ["- " + "｜".join(f"{k}={json.dumps(v, ensure_ascii=False)}" for k, v in o.items())
                for o in pkg["revenue_rows"]] + [""]
    if pkg.get("revenue_status"):
        out += ["## 解析狀態", ""]
        out += [f"- {s['stock_id']} " + json.dumps(s["changes"], ensure_ascii=False)
                for s in pkg["revenue_status"]] + [""]
    if pkg.get("rows"):
        out += ["## 分類新增", "", "下列欄位以外（weight_pct、weight_source、weight_type、weight_basis、confidence、"
                "strategic_priority、strategic_evidence、supply_chain_position、effective_to）一律 NULL。", ""]
        for r in pkg["rows"]:
            out += [f"### {r['stock_id']} {r['name']} {r['node_code']}", "",
                    "｜".join(f"{k}={'NULL' if r[k] is None else r[k]}" for k in FILLED
                              if k not in ("stock_id", "node_code", "evidence")), "", r["evidence"], ""]
    if pkg.get("updates"):
        out += ["## 分類修改", ""]
        for u in pkg["updates"]:
            out += [f"### {u['stock_id']} {u['name']} {u['node_code']}", ""]
            was = dict(zip(MEMBER_COLUMNS, u["old"][1:]))
            for c, value in changed_columns(u).items():
                out += [f"- {c} 原：{was.get(c)}", f"- {c} 新：{value}"]
            if changed_columns(u).get("weight_status"):
                out.append("- 該列若已有 weight_pct，會清成 NULL")
            out.append("")
    if fills:
        out += ["## 連帶寫入（寫入包沒列，seeder 會做）", ""]
        out += [f"- {sid} {node} 的 known_date：NULL → {value}" for (sid, node), value in sorted(fills.items())]
    return "\n".join(out) + "\n"


def render(path, data):
    pkg = load(path)
    with transaction(readonly=True) as (_, cur):
        tables = read_tables(cur)
        errors = preconditions(tables, pkg, names_of_active_stocks(cur))
    if errors:
        raise SystemExit(f"REFUSED: {len(errors)} precondition(s) fail\n  " + "\n  ".join(errors[:30]))
    sha = package_hash(path)
    target = path.with_suffix(f".{sha}.md")           # a reviewed text is never overwritten by a later package
    target.write_text(render_text(pkg, path.name, sha, backfills(tables, pkg)), encoding="utf-8")
    print("wrote", target, "| sha", sha)


def members(path, data, sha):
    pkg = load(path, sha)
    if not pkg.get("rows") and not pkg.get("updates"):
        print("no exposure rows or updates: db/industry_data.py needs no edit")
        return
    backup, log = path.with_suffix(".industry_data.bak"), path.with_suffix(".members.log")
    if backup.exists():
        raise SystemExit(f"REFUSED: {backup} exists, members has run before")
    if in_file(members_of(data.read_text(encoding="utf-8"))[1], pkg)[0]:
        raise SystemExit(f"REFUSED: {data.name} already holds tuples of this package")
    backup.write_bytes(data.read_bytes())               # before the edit, so an interrupted run still has it
    try:
        # The patcher prints every changed line; keep that out of the console.
        with log.open("w", encoding="utf-8") as handle, contextlib.redirect_stdout(handle):
            edit_members(data, pkg)
    except BaseException:
        if not in_file(members_of(data.read_text(encoding="utf-8"))[1], pkg)[0]:
            backup.unlink()
        raise
    print(f"added {len(pkg.get('rows', []))}, replaced {len(pkg.get('updates', []))} in {data.name}; "
          f"diff in {log.name}, previous file in {backup.name}")


def data_for_run(data, pkg, commit, scratch):
    """The data file the seeder should read: the repo's, or in a dry run before members an edited copy."""
    held, total = in_file(members_of(data.read_text(encoding="utf-8"))[1], pkg)
    if held == total:
        return data
    if commit or held:
        raise SystemExit(f"REFUSED: {data.name} holds {held} of {total} tuples; run members first")
    copy = Path(scratch) / data.name
    copy.write_bytes(data.read_bytes())
    with contextlib.redirect_stdout(io.StringIO()):
        edit_members(copy, pkg)
    return copy


def apply(path, data, sha, commit):
    pkg = load(path, sha)
    before_file, after_file = path.with_suffix(".before.json"), path.with_suffix(".after.json")
    if commit and (before_file.exists() or after_file.exists()):
        raise SystemExit("REFUSED: before / after files exist: a commit of this package was already attempted; "
                         "compare the database with them before doing anything")
    with tempfile.TemporaryDirectory() as scratch:
        run(pkg, data_for_run(data, pkg, commit, scratch), commit, before_file, after_file)


def run(pkg, data, commit, before_file, after_file):
    with transaction(readonly=False) as (conn, cur):
        cur.execute("SELECT tgname FROM pg_trigger WHERE NOT tgisinternal AND tgrelid IN "
                    "('tw.company_industry_exposure'::regclass, 'tw.product_revenue'::regclass, "
                    "'tw.product_revenue_status'::regclass)")
        triggers = [r["tgname"] for r in cur.fetchall()]
        if triggers:                                   # they could write where the comparison does not look
            raise SystemExit("REFUSED: triggers on the three tables: " + ", ".join(triggers))
        start = read_tables(cur)
        errors = preconditions(start, pkg, names_of_active_stocks(cur))
        if errors:
            raise SystemExit("REFUSED: precondition(s) fail\n  " + "\n  ".join(errors[:30]))
        write(cur, pkg, data, fill_dates=bool(backfills(start, pkg)))
        errors = check(start, read_tables(cur), pkg)
        if errors:
            raise SystemExit(f"REFUSED: {len(errors)} difference(s) from the package, rolled back\n  "
                             + "\n  ".join(errors[:30]))
        print("inside the transaction: the three tables differ by exactly the package")
        if commit:
            before_file.write_text(json.dumps(scoped(start, pkg), ensure_ascii=False), encoding="utf-8")
            conn.commit()
            print("COMMITTED")
        else:
            conn.rollback()
            print("dry run: ROLLED BACK")

    with transaction(readonly=True) as (_, cur):
        now = scoped(read_tables(cur), pkg)
    if commit:
        after_file.write_text(json.dumps(now, ensure_ascii=False), encoding="utf-8")
        errors = check(scoped(start, pkg), now, pkg)
    else:
        errors = [f"{name} differs after the rollback" for name, rows in scoped(start, pkg).items() if rows != now[name]]
    if errors:
        raise SystemExit("READ BACK FAILED\n  " + "\n  ".join(errors[:30]))
    print("read back: " + ("matches the package" if commit else "identical to the state before the dry run"))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=("render", "members", "dry", "commit"))
    ap.add_argument("package", type=Path)
    ap.add_argument("--sha", help="package hash printed by render; required except for render")
    args = ap.parse_args(argv)
    if args.command == "render":
        render(args.package, DATA)
        return
    if not args.sha:
        ap.error(f"{args.command} needs --sha (printed by render)")
    if args.command == "members":
        members(args.package, DATA, args.sha)
    else:
        apply(args.package, DATA, args.sha, commit=args.command == "commit")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
