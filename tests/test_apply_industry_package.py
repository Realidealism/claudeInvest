"""Checks of tools/apply_industry_package.py on made-up tables; no database is touched."""
import copy
import json

import pytest

from tools import apply_industry_package as ap

ROW = {"stock_id": "1111", "name": "甲", "node_code": "A1", "role": "Core", "weight_item": "零件",
       "evidence": "新列引文", "evidence_kind": "annual_report_table", "exposure_type": "Direct",
       "weight_status": None, "effective_from": "2025-12-31", "known_date": "2026-05-01",
       "evidence_period_end": "2025-12-31"}
OLD = ("乙", "Core", "線", "annual_report_table", "舊引文 1.0%", "Direct")
NEW = ("乙", "Core", "線", "annual_report_table", "新引文 2.0%", "Direct")
PKG = {
    "fiscal_year": 2025,
    "dates": [{"stock_id": "1111", "source_file": "a.pdf", "filing_date": "2026-05-01"}],
    "revenue_rows": [
        {"op": "insert", "stock_id": "1111", "item": "零件", "revenue": 10, "pct": 50.0, "method": "manual",
         "source_file": "a.pdf"},
        {"op": "update", "stock_id": "1111", "item": "服務", "revenue": 20, "pct": None, "method": "manual",
         "source_file": "a.pdf", "before": [5, None, "table"]},
        {"op": "retract", "stock_id": "1111", "item": "其他", "retracted_reason": "not a line",
         "before": [0, None, "table"]},
    ],
    "revenue_status": [{"stock_id": "1111", "changes": {"persisted_rows": [2, 2], "status": ["no_section", "ok"]}}],
    "rows": [ROW],
    "updates": [{"stock_id": "2222", "name": "乙", "node_code": "B1", "old": list(OLD), "new": list(NEW)}],
}


def exposure(i, sid, node, **values):
    row = dict.fromkeys(("weight_pct", "weight_source", "weight_status", "effective_to", "confidence", "created_at",
                         "weight_item", "known_date", "evidence_period_end"))
    row.update(id=i, stock_id=sid, node_code=node, role="Core", evidence_kind="annual_report_table",
               exposure_type="Direct", effective_from="2025-12-31", evidence="x", **values)
    return row


def revenue(item, amount, pct=None, method="table", **values):
    return {"stock_id": "1111", "fiscal_year": 2025, "item": item, "revenue": float(amount), "pct": pct,
            "method": method, "source_file": "a.pdf", "updated_at": "t0", "retracted_at": None,
            "retracted_reason": None, **values}


def before():
    return {
        "exposure": [exposure(1, "2222", "B1", weight_item="線") | {"evidence": OLD[4]}],
        "status": [{"stock_id": "1111", "fiscal_year": 2025, "status": "no_section", "source_file": "a.pdf",
                    "filing_date": None, "persisted_rows": 2}],
        "revenue": [revenue("服務", 5), revenue("其他", 0)],
    }


def after():
    tables = copy.deepcopy(before())
    tables["exposure"][0]["evidence"] = NEW[4]
    added = exposure(2, "1111", "A1")
    added.update({k: ROW[k] for k in ap.FILLED}, created_at="t1")
    tables["exposure"].append(added)
    tables["status"][0].update(filing_date="2026-05-01", status="ok")
    tables["revenue"] = [revenue("服務", 20, method="manual", updated_at="t1"),
                         revenue("其他", 0, retracted_at="t1", retracted_reason="not a line"),
                         revenue("零件", 10, 50.0, "manual", updated_at="t1")]
    return tables


def test_the_package_is_valid_and_fits():
    assert ap.validate(PKG) == []
    assert ap.preconditions(before(), PKG, {"甲": "1111", "乙": "2222"}) == []
    assert ap.check(before(), after(), PKG) == []


@pytest.mark.parametrize("break_it, message", [
    (lambda t: t["exposure"][0].update(weight_pct=5.0), "expected ['evidence']"),
    (lambda t: t["exposure"][0].update(evidence="別的"), "evidence is not the new value"),
    (lambda t: t["exposure"][1].update(role="Minor"), "role is 'Minor'"),
    (lambda t: t["exposure"][1].update(weight_pct=1.0), "weight_pct is 1.0"),
    (lambda t: t["exposure"].pop(), "new row missing"),
    (lambda t: t["exposure"].append(exposure(3, "3333", "A1")), "unexpected new row"),
    (lambda t: t["exposure"].pop(0), "row disappeared"),
    (lambda t: t["status"][0].update(filing_date="2026-05-02"), "filing_date is '2026-05-02'"),
    (lambda t: t["status"][0].update(source_file="b.pdf"), "source_file is 'b.pdf'"),
    (lambda t: t["revenue"][2].update(revenue=11.0), "revenue is 11.0"),
    (lambda t: t["revenue"][1].update(retracted_at=None), "not retracted"),
    (lambda t: t["revenue"].pop(), "row missing"),
    (lambda t: t["revenue"].append(revenue("多的", 1)), "row appeared"),
])
def test_any_other_difference_is_reported(break_it, message):
    tables = after()
    break_it(tables)
    assert any(message in e for e in ap.check(before(), tables, PKG)), ap.check(before(), tables, PKG)


def test_persisted_rows_must_match_the_live_rows():
    pkg = copy.deepcopy(PKG)
    pkg["revenue_status"][0]["changes"]["persisted_rows"] = [2, 3]
    tables = after()
    tables["status"][0]["persisted_rows"] = 3
    assert any("persisted_rows 3, live rows 2" in e for e in ap.check(before(), tables, pkg))


def test_a_second_run_is_stopped_by_the_preconditions():
    errors = ap.preconditions(after(), PKG)
    for message in ("NULL filing_date", "already exists", "before differs", "no live row", "not the old tuple"):
        assert any(message in e for e in errors), (message, errors)


def test_a_wrong_name_is_stopped():
    errors = ap.preconditions(before(), PKG, {"甲": "9999", "乙": "2222"})
    assert any("is not the name" in e for e in errors)


@pytest.mark.parametrize("break_it, message", [
    (lambda p: p.update(filing_dates=[]), "unknown key"),
    (lambda p: p["rows"][0].pop("known_date"), "missing ['known_date']"),
    (lambda p: p["rows"][0].update(weight_pct=3), "extra ['weight_pct']"),
    (lambda p: p["rows"].append(dict(ROW)), "listed twice"),
    (lambda p: p["revenue_rows"][0].update(op="delete"), "unknown op"),
    (lambda p: p["revenue_status"][0]["changes"].update(filing_date=[None, "x"]), "may not be changed"),
])
def test_a_bad_package_is_refused(break_it, message):
    pkg = copy.deepcopy(PKG)
    break_it(pkg)
    assert any(message in e for e in ap.validate(pkg)), ap.validate(pkg)


def test_a_package_changed_after_review_is_refused(tmp_path):
    path = tmp_path / "p.json"
    path.write_text(json.dumps(PKG, ensure_ascii=False), encoding="utf-8")
    sha = ap.package_hash(path)
    assert ap.load(path, sha)["fiscal_year"] == 2025
    path.write_text(json.dumps(PKG, ensure_ascii=False) + " ", encoding="utf-8")
    with pytest.raises(SystemExit, match="changed after review"):
        ap.load(path, sha)


def data_file(tmp_path):
    path = tmp_path / "industry_data.py"
    text = ('MEMBERS = {\n    "B1": [\n' + f"        {OLD!r},\n" + '    ],\n    "C1": [\n'
            '        ("丙", "Core", "a", "company_site", "b", "Direct"),\n    ],\n}\n')
    path.write_bytes(text.replace("\n", "\r\n").encode("utf-8"))
    return path


def test_members_edit_adds_a_new_node_and_replaces_one_tuple(tmp_path):
    path = data_file(tmp_path)
    ap.edit_members(path, PKG)
    raw = path.read_bytes()
    members = ap.members_of(raw.decode("utf-8"))[1]
    assert members["A1"] == [ap.member_tuple(ROW)] and members["B1"] == [NEW] and len(members["C1"]) == 1
    assert raw.count(b"\r\n") == raw.count(b"\n")
    assert ap.in_file(members, PKG) == (2, 2)
    with pytest.raises(SystemExit, match="already holds"):
        ap.edit_members(path, PKG)


def test_members_edit_refuses_a_stale_old_tuple(tmp_path):
    path = data_file(tmp_path)
    pkg = copy.deepcopy(PKG)
    pkg["updates"][0]["old"][4] = "不是檔裡的句子"
    with pytest.raises(SystemExit, match="found 0 times"):
        ap.edit_members(path, pkg)


def test_the_review_text_carries_every_literal_value():
    text = ap.render_text(PKG, "p.json", "abc")
    for value in ("abc", ROW["evidence"], "known_date=2026-05-01", "weight_status=NULL", "舊引文 1.0%", "新引文 2.0%",
                  "not a line", "no_section"):
        assert value in text, value


@pytest.mark.parametrize("break_it, message", [
    (lambda p: p["dates"][0].update(filing_date=None), "none empty"),
    (lambda p: p["updates"][0].update(known_date="2026-05-01"), "needs exactly"),
    (lambda p: p["revenue_status"][0].update(fiscal_year=2024), "needs exactly"),
    (lambda p: p["revenue_rows"][1].update(before=[]), "before must be"),
])
def test_keys_the_tool_would_ignore_are_refused(break_it, message):
    pkg = copy.deepcopy(PKG)
    break_it(pkg)
    assert any(message in e for e in ap.validate(pkg)), ap.validate(pkg)


def test_an_inconsistency_that_was_already_there_still_stops_the_write():
    start, end = before(), after()
    for tables in (start, end):
        tables["status"][0]["persisted_rows"] = 9
    pkg = copy.deepcopy(PKG)
    del pkg["revenue_status"][0]["changes"]["persisted_rows"]
    assert any("persisted_rows 9" in e for e in ap.check(start, end, pkg))


def update(old_extra=(), new=NEW):
    return {"stock_id": "2222", "name": "乙", "node_code": "B1", "old": list(OLD) + list(old_extra), "new": list(new)}


@pytest.mark.parametrize("new, message", [
    (("乙", "Core", "別線", "annual_report_table", OLD[4], "Direct"), "keeps its old weight_pct"),
    (("乙", "Core", "別線", "annual_report_table", OLD[4], "Direct", None), "keeps its old weight_pct"),
    (OLD + ("Too_Coarse",), "does not set weight_status"),
    (("乙", "Core", "線", "company_site", OLD[4], "Direct"), "re-dates the row"),
])
def test_updates_the_seeder_would_not_carry_out_are_refused(new, message):
    tables = before()
    tables["exposure"][0]["weight_pct"] = 45.9
    errors = ap.preconditions(tables, {"fiscal_year": 2025, "updates": [update(new=new)]})
    assert any(message in e for e in errors), errors


def test_a_status_only_update_is_not_a_correction_to_the_seeder():
    assert ap.corrected({"updates": [update(new=OLD + ("Too_Coarse",))]}) == 0
    assert ap.corrected(PKG) == 1


def test_a_new_status_is_expected_to_drop_the_old_share():
    pkg = {"fiscal_year": 2025, "updates": [update(new=NEW + ("Too_Coarse",))]}
    start = before()
    start["exposure"][0]["weight_pct"] = 45.9
    end = copy.deepcopy(start)
    end["exposure"][0].update(evidence=NEW[4], weight_status="Too_Coarse", weight_pct=None)
    assert ap.check_exposure(start, end, pkg) == []
    end["exposure"][0]["weight_pct"] = 45.9
    assert ap.check_exposure(start, end, pkg)


def test_the_known_date_the_seeder_fills_in_is_declared_and_expected():
    pkg = {"fiscal_year": 2025, "dates": PKG["dates"]}
    start = before()
    start["exposure"].append(exposure(5, "1111", "C1"))
    end = copy.deepcopy(start)
    assert ap.check_exposure(start, end, pkg)
    end["exposure"][1]["known_date"] = "2026-05-01"
    assert ap.check_exposure(start, end, pkg) == []
    assert "1111 C1" in ap.render_text(pkg, "p.json", "abc", ap.backfills(start, pkg))


RESTORE = {"fiscal_year": 2025, "revenue_rows": [
    {"op": "restore", "stock_id": "1111", "item": "舊線", "revenue": 7, "pct": 12.5, "method": "manual",
     "source_file": "a.pdf", "before": [3, None, "table"]}]}


def retracted_tables():
    tables = before()
    tables["status"][0].update(persisted_rows=None, status="ok")
    tables["revenue"] = [revenue("服務", 5, method="manual"), revenue("其他", 0, method="manual"),
                         revenue("舊線", 3, retracted_at="t0", retracted_reason="misread")]
    return tables


def restored_tables():
    tables = retracted_tables()
    tables["revenue"][2] = revenue("舊線", 7, 12.5, "manual", updated_at="t1")
    return tables


@pytest.mark.parametrize("status", ["no_section", "parse_conflict"])
def test_live_rows_under_a_read_status_are_reported(status):
    start, end = retracted_tables(), restored_tables()
    start["status"][0]["status"] = end["status"][0]["status"] = status
    assert any(f"status {status} with live rows" in e for e in ap.check(start, end, RESTORE))


def test_live_rows_from_two_producers_are_reported():
    start, end = retracted_tables(), restored_tables()
    for tables in (start, end):
        tables["revenue"][0]["method"] = "table"
    assert any("two producers" in e for e in ap.check(start, end, RESTORE))


def test_reader_methods_match_the_parser():
    from scrapers import annual_report_revenue
    assert ap.READER_METHODS == annual_report_revenue.READER_METHODS


def test_a_retracted_row_can_be_restored():
    assert ap.validate(RESTORE) == []
    assert ap.preconditions(retracted_tables(), RESTORE) == []
    assert ap.check(retracted_tables(), restored_tables(), RESTORE) == []


@pytest.mark.parametrize("break_it, message", [
    (lambda t: t["revenue"][2].update(retracted_at="t0"), "retracted_at is 't0'"),
    (lambda t: t["revenue"][2].update(retracted_reason="misread"), "retracted_reason is 'misread'"),
    (lambda t: t["revenue"][2].update(revenue=3.0), "revenue is 3.0"),
    (lambda t: t["revenue"][2].update(pct=None), "pct is None"),
])
def test_a_restore_that_is_not_as_written_is_reported(break_it, message):
    tables = restored_tables()
    break_it(tables)
    errors = ap.check(retracted_tables(), tables, RESTORE)
    assert any(message in e for e in errors), errors


def test_restore_needs_a_retracted_row_with_the_stated_values():
    live = retracted_tables()
    live["revenue"][2].update(retracted_at=None, retracted_reason=None)
    assert any("no retracted row" in e for e in ap.preconditions(live, RESTORE))
    other = retracted_tables()
    other["revenue"][2]["revenue"] = 4.0
    assert any("before differs" in e for e in ap.preconditions(other, RESTORE))
    absent = before()
    assert any("no retracted row" in e for e in ap.preconditions(absent, RESTORE))


def test_the_restore_statement_touches_only_a_retracted_row():
    seen = []

    class Cursor:
        rowcount = 1

        def execute(self, sql, args):
            seen.append((sql, args))

    ap.write(Cursor(), RESTORE, "unused")
    (sql, args), = seen
    assert "retracted_at = NULL" in sql and "retracted_reason = NULL" in sql and "retracted_at IS NOT NULL" in sql
    assert args == (7, 12.5, "manual", "a.pdf", "1111", 2025, "舊線")


def test_dated_kinds_match_the_seeder():
    from db import seed_industry
    assert ap.DATED_KINDS == seed_industry.DATED_EVIDENCE


def test_a_dry_run_before_members_leaves_the_data_file_alone(tmp_path):
    path = data_file(tmp_path)
    original = path.read_bytes()
    (tmp_path / "scratch").mkdir()
    used = ap.data_for_run(path, PKG, False, tmp_path / "scratch")
    assert used != path and path.read_bytes() == original
    assert ap.in_file(ap.members_of(used.read_text(encoding="utf-8"))[1], PKG) == (2, 2)
    with pytest.raises(SystemExit, match="run members first"):
        ap.data_for_run(path, PKG, True, tmp_path / "scratch")


def test_the_seeder_is_handed_the_file_of_this_run(tmp_path, monkeypatch):
    from db import seed_industry
    path, seen = data_file(tmp_path), {}
    ap.edit_members(path, PKG)

    def resolve(cur):
        seen.update(members=seed_industry.MEMBERS, file=seed_industry.industry_data.__file__)
        return {}, []

    monkeypatch.setattr(seed_industry, "MEMBERS", seed_industry.MEMBERS)
    monkeypatch.setattr(seed_industry, "industry_data", seed_industry.industry_data)
    monkeypatch.setattr(seed_industry, "resolve", resolve)
    monkeypatch.setattr(seed_industry, "sync", lambda cur, resolved, date: (1, 0, 1, 0, 0))
    pkg = {k: PKG[k] for k in ("fiscal_year", "rows", "updates")}
    ap.write(None, pkg, path)
    assert seen["file"] == str(path) and set(seen["members"]) == {"A1", "B1", "C1"}
    monkeypatch.setattr(seed_industry, "sync", lambda cur, resolved, date: (2, 0, 1, 0, 0))
    with pytest.raises(SystemExit, match="more or less than the package"):
        ap.write(None, pkg, path)
