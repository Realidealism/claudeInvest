"""tools.patch_file: a refused edit must leave every file byte for byte as it was."""
import io
import json
import pathlib

import pytest

from tools.patch_file import PatchRefused, patch_files

NUL, CR = chr(0), chr(13)
PY = "import os\n\nLIMIT = 3\n\n\ndef first():\n    return 1\n\n\ndef second():\n    return 2\n"


@pytest.fixture
def py(tmp_path):
    path = tmp_path / "mod.py"
    path.write_bytes(PY.encode())
    return path


def _refused(path, pairs, match, **kwargs):
    before = {p: p.read_bytes() for p in path.parent.iterdir()}
    with pytest.raises(PatchRefused, match=match):
        patch_files({path: pairs}, **kwargs)
    assert {p: p.read_bytes() for p in path.parent.iterdir()} == before


def _printed_diff(capsys):
    head, *diff = capsys.readouterr().out.splitlines()
    assert head.startswith("patched ") and head.endswith(" edit(s)")
    return diff


def test_edits_apply_in_order(py):
    patch_files({py: [("return 1", "return 10"), ("return 10", "return 11")]})
    assert py.read_bytes() == PY.replace("return 1", "return 11").encode()
    assert [p.name for p in py.parent.iterdir()] == ["mod.py"]


def test_anchor_must_exist(py):
    _refused(py, [("return 9", "x")], "found 0 times")


def test_anchor_must_be_unique(py):
    _refused(py, [("    return ", "    yield ")], "found 2 times")


def test_overlapping_matches_are_not_unique(tmp_path):
    path = tmp_path / "a.txt"
    path.write_bytes(b"aaa")
    _refused(path, [("aa", "b")], "found 2 times")


@pytest.mark.parametrize("source, pair", [
    ("LIMIT = 100\n", ("LIMIT = 10", "LIMIT = 20")),
    ("LIMIT = 1.5e3\n", ("LIMIT = 1.5", "LIMIT = 2.5")),
    ("MAX_LIMIT = 3\n", ("LIMIT = 3", "LIMIT = 4")),
])
def test_anchor_must_not_cut_a_word(tmp_path, source, pair):
    path = tmp_path / "a.txt"
    path.write_bytes(source.encode())
    _refused(path, [pair], "inside a word")


def test_a_cut_decimal_is_not_refused_but_shows_in_the_diff(tmp_path, capsys):
    path = tmp_path / "a.txt"
    path.write_bytes(b"LIMIT = 1.5\n")
    patch_files({path: [("LIMIT = 1", "LIMIT = 2")]})
    assert _printed_diff(capsys) == ["@@ -1 +1 @@", "-LIMIT = 1.5", "+LIMIT = 2.5"]


def test_anchor_may_be_part_of_a_chinese_sentence(tmp_path):
    path = tmp_path / "a.md"
    path.write_bytes("v371版的進場過濾條件\n".encode())
    patch_files({path: [("進場過濾", "出場"), ("v371", "v372")]})
    assert path.read_bytes().decode() == "v372版的出場條件\n"


@pytest.mark.parametrize("pair", [("", "x"), ("return 1", "return 1")])
def test_empty_or_no_op_edit(py, pair):
    _refused(py, [pair], "empty or changes nothing")


def test_broken_python(py):
    _refused(py, [("def first():", "def first(:")], "no longer parses")


def test_swallowed_neighbour(py):
    """The dangerous one: still valid Python, one definition short."""
    old = "    return 1\n\n\ndef second():\n    return 2\n"
    _refused(py, [(old, "    return 3\n")], "second")


def test_intended_removal(py):
    old = "\n\ndef second():\n    return 2\n"
    patch_files({py: [(old, "")]}, removed={py: {"second"}})
    assert b"second" not in py.read_bytes()


def test_removed_must_match_exactly(py):
    _refused(py, [("return 1", "return 5")], "second", removed={py: {"second"}})


def test_removed_is_listed_per_file(py, tmp_path):
    """Listing `second` for one file must not excuse losing it in another."""
    other = tmp_path / "other.py"
    other.write_bytes(PY.encode())
    cut = [("\n\ndef second():\n    return 2\n", "")]
    before = {p: p.read_bytes() for p in tmp_path.iterdir()}
    with pytest.raises(PatchRefused, match="other.py: .*second"):
        patch_files({py: cut, other: cut}, removed={py: {"second"}})
    with pytest.raises(PatchRefused, match="other.py: .*second"):
        patch_files({py: cut}, removed={py: {"second"}, other: {"second"}})
    assert {p: p.read_bytes() for p in tmp_path.iterdir()} == before


def test_methods_and_constants_count_as_definitions(tmp_path):
    path = tmp_path / "c.py"
    path.write_bytes(b"A = 1\nB: int = 2\n\n\nclass K:\n    def m(self):\n        pass\n\n    def n(self):\n        pass\n")
    _refused(path, [("B: int = 2\n", "")], "B")
    _refused(path, [("\n    def n(self):\n        pass\n", "")], "K.n")


@pytest.mark.parametrize("source, lost, name", [
    ("def f():\n    def a():\n        pass\n    def b():\n        pass\n    return a\n",
     "    def b():\n        pass\n", "f.b"),
    ("async def f():\n    async def a():\n        pass\n    return 1\n",
     "    async def a():\n        pass\n", "f.a"),
    ("def f(x):\n    if x:\n        def a():\n            pass\n        return a\n",
     "        def a():\n            pass\n", "f.a"),
    ("if True:\n    A = 1\n    B = 2\n", "    B = 2\n", "B"),
    ("try:\n    import x\nexcept ImportError:\n    x = None\n    B = 2\n", "    B = 2\n", "B"),
    ("with open('f') as f:\n    A = 1\n    B = 2\n", "    B = 2\n", "B"),
    ("for i in range(2):\n    A = 1\n    def g():\n        pass\n",
     "    def g():\n        pass\n", "g"),
    ("class K:\n    if True:\n        A = 1\n        B = 2\n", "        B = 2\n", "K.B"),
], ids=["nested", "async", "nested in if", "if", "except", "with", "for", "class if"])
def test_definitions_inside_functions_and_blocks(tmp_path, source, lost, name):
    path = tmp_path / "c.py"
    path.write_bytes(source.encode())
    _refused(path, [(lost, "")], rf"removed by the edit: \['{name}'\]")


@pytest.mark.parametrize("source, lost, name", [
    ("if X:\n    def f():\n        return 1\nelse:\n    A = 1\n    def f():\n        return 2\n",
     "    def f():\n        return 2\n", "f"),
    ("class K:\n    @property\n    def p(self):\n        return 1\n\n"
     "    @p.setter\n    def p(self, v):\n        pass\n",
     "\n    @p.setter\n    def p(self, v):\n        pass\n", "K.p"),
], ids=["else branch", "property setter"])
def test_losing_one_of_two_definitions_with_the_same_name(tmp_path, source, lost, name):
    path = tmp_path / "c.py"
    path.write_bytes(source.encode())
    _refused(path, [(lost, "")], rf"removed by the edit: \['{name}'\]")


def test_local_variables_and_item_assignments_are_not_definitions(tmp_path):
    path = tmp_path / "c.py"
    path.write_bytes(b"D = {}\nD['a'] = 1\nD['b'] = 2\n\n\ndef f():\n    x = 1\n    return 2\n")
    patch_files({path: [("D['b'] = 2\n", ""), ("    x = 1\n", "")]})
    assert path.read_bytes() == b"D = {}\nD['a'] = 1\n\n\ndef f():\n    return 2\n"


def test_python_that_parses_but_does_not_compile(tmp_path):
    """ast.parse() accepts an import above `from __future__`; importing the file fails."""
    path = tmp_path / "c.py"
    path.write_bytes(b"from __future__ import annotations\nX = 1\n")
    _refused(path, [("from __future__", "import os\nfrom __future__")], "no longer parses")


def test_repairing_a_file_that_only_parsed_still_guards_definitions(tmp_path):
    path = tmp_path / "c.py"
    path.write_bytes(b"import os\nfrom __future__ import annotations\nX = 1\n")
    _refused(path, [("import os\n", ""), ("X = 1\n", "")], r"removed by the edit: \['X'\]")


def test_a_file_that_was_already_broken_can_be_repaired(tmp_path):
    path = tmp_path / "bad.py"
    path.write_bytes(b"def f(:\n    pass\n")
    patch_files({path: [("def f(:", "def f():")]})
    assert path.read_bytes() == b"def f():\n    pass\n"


def test_a_file_that_was_already_broken_must_parse_afterwards(tmp_path):
    path = tmp_path / "bad.py"
    path.write_bytes(b"def f(:\n    pass\n")
    _refused(path, [("pass", "return")], "no longer parses")


def test_broken_json(tmp_path):
    path = tmp_path / "a.json"
    path.write_text(json.dumps({"a": 1, "b": 2}))
    _refused(path, [(", ", " ")], "no longer parses")


@pytest.mark.parametrize("bad", [NUL, "x" + CR + "y", chr(7)])
def test_new_control_characters(tmp_path, bad):
    path = tmp_path / "a.md"
    path.write_bytes(b"one\ntwo\n")
    _refused(path, [("two", bad)], "control character")


def test_one_control_character_does_not_make_room_for_another(tmp_path):
    path = tmp_path / "a.md"
    path.write_bytes(b"one" + bytes([7]) + b"\n")
    _refused(path, [(chr(7), NUL)], "control character")


def test_crlf_file_keeps_crlf(tmp_path):
    path = tmp_path / "a.md"
    path.write_bytes(b"one\r\ntwo\r\nthree\r\n")
    patch_files({path: [("one\ntwo\n", "1\n2\n2b\n")]})
    assert path.read_bytes() == b"1\r\n2\r\n2b\r\nthree\r\n"


def test_mixed_line_endings_are_left_alone(tmp_path):
    path = tmp_path / "a.md"
    path.write_bytes(b"one\r\ntwo\nthree\r\n")
    patch_files({path: [("two\nthree", "2\n3")]})
    assert path.read_bytes() == b"one\r\n2\n3\r\n"


def test_caller_check_runs_before_anything_is_written(py):
    def check(path, text):
        assert "return 7" in text, "expected value missing"
    _refused(py, [("return 1", "return 5")], "expected value missing", check=check)


@pytest.mark.parametrize("result", [False, 0, 1, ["problem"]])
def test_caller_check_can_refuse_by_its_return_value(py, result):
    _refused(py, [("return 1", "return 5")], "check returned", check=lambda path, text: result)


def test_caller_check_may_return_true(py):
    patch_files({py: [("return 1", "return 5")]}, check=lambda path, text: "return 5" in text)
    assert b"return 5" in py.read_bytes()


def test_one_file_under_two_spellings(py):
    """Both would be checked against the original; the second would undo the first."""
    alias = py.parent / "sub" / ".." / py.name
    (py.parent / "sub").mkdir()
    with pytest.raises(PatchRefused, match="listed twice"):
        patch_files({py: [("return 1", "return 5")], alias: [("return 2", "return 6")]})
    assert py.read_bytes() == PY.encode()


def test_nothing_to_do_is_refused(py):
    _refused(py, [], "no edits")
    with pytest.raises(PatchRefused, match="no edits"):
        patch_files({})


def test_one_refusal_stops_every_file(py, tmp_path):
    other = tmp_path / "z.md"
    other.write_bytes(b"one\n")
    before = py.read_bytes()
    with pytest.raises(PatchRefused, match="z.md.*found 0 times"):
        patch_files({py: [("return 1", "return 5")], other: [("two", "2")]})
    assert py.read_bytes() == before and other.read_bytes() == b"one\n"


def test_failed_swap_restores_the_files_already_swapped(py, tmp_path, monkeypatch):
    from tools import patch_file as mod
    other = tmp_path / "z.md"
    other.write_bytes(b"one\n")
    real = mod.os.replace

    def replace(src, dst):
        if str(dst).endswith("z.md"):
            raise PermissionError("in use")
        real(src, dst)
    monkeypatch.setattr(mod.os, "replace", replace)
    with pytest.raises(PermissionError):
        patch_files({py: [("return 1", "return 5")], other: [("one", "1")]})
    assert py.read_bytes() == PY.encode() and other.read_bytes() == b"one\n"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["mod.py", "z.md"]


def test_a_failed_restore_does_not_stop_the_others(tmp_path, monkeypatch):
    from tools import patch_file as mod
    paths = [tmp_path / name for name in ("a.md", "b.md", "c.md")]
    for path in paths:
        path.write_bytes(b"one\n")
    real_replace, real_write = mod.os.replace, pathlib.Path.write_bytes

    def replace(src, dst):
        if str(dst).endswith("c.md"):
            raise PermissionError("c is in use")
        real_replace(src, dst)

    def write_bytes(self, data):
        if self.name == "a.md":
            raise PermissionError("a is in use")
        return real_write(self, data)
    monkeypatch.setattr(mod.os, "replace", replace)
    monkeypatch.setattr(pathlib.Path, "write_bytes", write_bytes)
    with pytest.raises(PermissionError, match="c is in use") as caught:
        patch_files({path: [("one", "1")] for path in paths})
    assert [path.read_bytes() for path in paths] == [b"1\n", b"one\n", b"one\n"]
    assert len(caught.value.__notes__) == 1
    assert "NOT restored" in caught.value.__notes__[0] and "a.md" in caught.value.__notes__[0]


def test_the_change_is_printed_as_a_line_diff(tmp_path, capsys):
    """What the definition check does not cover: imports, calls, list items, prose."""
    path = tmp_path / "c.py"
    path.write_bytes(b"import os\nimport re\n\nX = [\n    1,\n    2,\n]\nrun(X)\nrun(X)\n")
    patch_files({path: [("import os\n", ""), ("    2,\n]\nrun(X)\n", "    3,\n]\n")]})
    assert _printed_diff(capsys) == [
        "@@ -1 +0,0 @@", "-import os", "@@ -6 +5 @@", "-    2,", "+    3,", "@@ -9 +7,0 @@", "-run(X)"]


def test_a_line_lost_here_and_added_there_is_shown(tmp_path, capsys):
    path = tmp_path / "c.py"
    path.write_bytes(b"def g():\n    check()\n    return 1\n")
    patch_files({path: [("def g():\n    check()\n", "def h():\n    check()\n\n\ndef g():\n")]})
    diff = _printed_diff(capsys)
    assert "-    check()" in diff and "+    check()" in diff


@pytest.mark.parametrize("source, pair", [
    (b"one\ntwo\n", ("two\n", "two")),
    (b"one\n\ntwo\n", ("one\n\n", "one\n")),
    (b"one\r\ntwo\n", ("one\r\n", "one\n")),
], ids=["final newline", "blank line", "line ending"])
def test_a_change_without_visible_text_is_shown(tmp_path, capsys, source, pair):
    path = tmp_path / "a.md"
    path.write_bytes(source)
    patch_files({path: [pair]})
    assert _printed_diff(capsys)


def test_printing_never_fails_after_the_files_were_written(tmp_path, monkeypatch):
    path = tmp_path / "a.md"
    path.write_bytes("⚠ é\ntwo\n".encode())
    stream = io.BytesIO()
    monkeypatch.setattr("sys.stdout", io.TextIOWrapper(stream, encoding="cp950", write_through=True))
    patch_files({path: [("⚠ é\n", "")]})
    assert b"1 edit(s)" in stream.getvalue() and path.read_bytes() == b"two\n"


def test_file_changed_meanwhile(py, tmp_path):
    """The second file changes; the first must not have been written by then."""
    other = tmp_path / "z.md"
    other.write_bytes(b"one\n")

    def check(path, text):
        other.write_bytes(b"one\nsomeone else\n")
    with pytest.raises(PatchRefused, match="z.md: changed on disk"):
        patch_files({py: [("return 1", "return 5")], other: [("one", "1")]}, check=check)
    assert py.read_bytes() == PY.encode() and other.read_bytes() == b"one\nsomeone else\n"


def test_migrations_are_refused(tmp_path):
    folder = tmp_path / "db" / "migrations"
    folder.mkdir(parents=True)
    path = folder / "200_x.sql"
    path.write_bytes(b"SELECT 1;\n")
    _refused(path, [("1", "2")], "this is a migration")
