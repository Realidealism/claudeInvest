"""Replace exact text in files, refusing any edit that looks like an accident.

Use it instead of writing another open / count / replace / write script:

    import sys; sys.path.insert(0, "C:/Claude/Invest")
    from tools.patch_file import patch_files

    patch_files({
        "C:/Claude/Invest/analysis/foo.py": [(OLD, NEW), (OLD2, NEW2)],
        "C:/Claude/Invest/README.md": [(OLD3, NEW3)],
    })

Pairs apply in order. Everything is checked before the first file is written, so
a refusal (PatchRefused) leaves every file as it was. An edit is refused when

  - its anchor is not found exactly once, is empty, starts or ends inside a run
    of ASCII letters, digits and underscores (`LIMIT = 10` in `LIMIT = 100`), or
    the edit changes nothing; also when a file has no edits or is listed twice
  - a .py file does not compile or a .json file does not parse afterwards, even
    if it was already broken before
  - a function or class, or a constant assigned outside functions, disappears
    from a .py file without being listed for that file, or is listed but still
    there: removed={path: {"name", "Class.method", "outer.inner"}}. Losing one
    of two definitions with the same name counts. Not checked in a .py file that
    did not parse before the edit
  - it adds a NUL, a lone CR or another control character below U+0020
  - the file is a database migration (edit those with the Edit tool, whose hook
    asks for confirmation) or changed on disk while the edit was being checked

No other loss is detected: an import, a call, a decorator, a list item, a JSON
key, a paragraph, half of a decimal (`1` in `1.5`). The change is therefore
printed after writing, as a line diff without context: read it.

If a file cannot be replaced, the ones already replaced are put back; one that
could not be is named in the traceback.

`check(path, new_text)` is for the caller's own assertions; it also runs before
anything is written, and refuses by AssertionError or by returning anything but
None or True. Write anchors with "\\n": in a file whose line endings are
all CRLF they are converted. Do not pass text containing backslashes through a
shell heredoc; put the script in a file with the Write tool.
"""
from __future__ import annotations

import ast
import difflib
import json
import os
import re
import sys
from collections import Counter
from pathlib import Path

CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]|\r(?!\n)")
# ASCII only: an anchor may be any part of a Chinese sentence.
INSIDE_WORD = re.compile(r"\w\w", re.ASCII)


class PatchRefused(Exception):
    pass


def _count(text: str, anchor: str) -> int:
    """Occurrences of anchor, overlapping ones included."""
    return len(re.findall(f"(?={re.escape(anchor)})", text))


def _inside_word(text: str, at: int) -> bool:
    return at > 0 and INSIDE_WORD.match(text, at - 1) is not None


def _definitions(tree: ast.Module) -> Counter[str]:
    """Functions and classes at any depth, and constants outside functions."""
    names: Counter[str] = Counter()

    def visit(node: ast.AST, prefix: str, local: bool) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                names[prefix + child.name] += 1
                visit(child, f"{prefix}{child.name}.",
                      local or not isinstance(child, ast.ClassDef))
                continue
            if isinstance(child, (ast.Assign, ast.AnnAssign)) and not local:
                targets = child.targets if isinstance(child, ast.Assign) else [child.target]
                names.update(prefix + n.id for t in targets for n in ast.walk(t)
                             if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store))
            visit(child, prefix, local)

    visit(tree, "", False)
    return names


def _edit(path: Path, raw: bytes, pairs: list[tuple[str, str]]) -> str:
    text = raw.decode("utf-8")
    all_crlf = "\r\n" in text and not re.search(r"(?<!\r)\n", text)
    controls = Counter(CONTROL.findall(text))
    for number, (old, new) in enumerate(pairs, 1):
        if all_crlf:
            old, new = (re.sub(r"\r?\n", "\r\n", part) for part in (old, new))
        if not old or old == new:
            raise PatchRefused(f"{path}: edit {number} is empty or changes nothing")
        found = _count(text, old)
        if found != 1:
            raise PatchRefused(f"{path}: anchor of edit {number} found {found} times, "
                               f"expected 1: {old[:80]!r}")
        start = text.index(old)
        if _inside_word(text, start) or _inside_word(text, start + len(old)):
            raise PatchRefused(f"{path}: anchor of edit {number} starts or ends "
                               f"inside a word: {old[:80]!r}")
        text = text.replace(old, new)
    if Counter(CONTROL.findall(text)) - controls:
        raise PatchRefused(f"{path}: the edit adds a control character (NUL, lone CR, ...)")
    return text


def _check_structure(path: Path, raw: bytes, new_raw: bytes) -> set[str]:
    """Refuse a file that does not parse; return the definitions that disappeared."""
    try:
        if path.suffix == ".py":
            # Not ast.parse(): it accepts code that fails on import, such as an
            # import placed above `from __future__`.
            compile(new_raw, str(path), "exec", dont_inherit=True)
        elif path.suffix == ".json":
            json.loads(new_raw)
    except (SyntaxError, ValueError) as exc:
        raise PatchRefused(f"{path}: no longer parses after the edit: {exc}") from exc
    if path.suffix != ".py":
        return set()
    try:
        before = _definitions(ast.parse(raw))
    except (SyntaxError, ValueError):
        return set()
    return set(before - _definitions(ast.parse(new_raw)))


def _diff(raw: bytes, new_raw: bytes) -> list[str]:
    # split("\n") loses nothing, unlike splitlines(): line endings count too.
    old, new = (part.decode("utf-8").split("\n") for part in (raw, new_raw))
    return list(difflib.unified_diff(old, new, lineterm="", n=0))[2:]


def patch_files(edits, *, removed=None, check=None) -> None:
    if not edits:
        raise PatchRefused("no edits were given")
    plan: list[tuple[Path, bytes, bytes]] = []
    report: list[str] = []
    gone: dict[Path, set[str]] = {}
    for name, pairs in edits.items():
        path = Path(name).resolve()
        if path in gone:
            raise PatchRefused(f"{path}: listed twice")
        if not pairs:
            raise PatchRefused(f"{path}: no edits were given")
        if path.parent.name == "migrations":
            raise PatchRefused(f"{path}: this is a migration; use the Edit tool")
        raw = path.read_bytes()
        text = _edit(path, raw, pairs)
        new_raw = text.encode("utf-8")
        gone[path] = _check_structure(path, raw, new_raw)
        plan.append((path, raw, new_raw))
        report += [f"patched {name}: {len(pairs)} edit(s)", *_diff(raw, new_raw)]
    listed = {Path(name).resolve(): set(names) for name, names in (removed or {}).items()}
    for path in gone | listed:
        lost, expected = gone.get(path, set()), listed.get(path, set())
        if lost != expected:
            raise PatchRefused(f"{path}: definitions removed by the edit: {sorted(lost)}; "
                               f"listed in `removed`: {sorted(expected)}")
    if check is not None:
        for path, _, new_raw in plan:
            try:
                result = check(path, new_raw.decode("utf-8"))
            except AssertionError as exc:
                raise PatchRefused(f"{path}: {exc}") from exc
            if result is not None and result is not True:
                raise PatchRefused(f"{path}: check returned {result!r}")
    for path, raw, _ in plan:
        if path.read_bytes() != raw:
            raise PatchRefused(f"{path}: changed on disk while the edit was being checked")

    temps = [path.with_name(path.name + ".patch_tmp") for path, _, _ in plan]
    swapped: list[tuple[Path, bytes]] = []
    try:
        for temp, (_, _, new_raw) in zip(temps, plan):
            temp.write_bytes(new_raw)
        for temp, (path, raw, _) in zip(temps, plan):
            os.replace(temp, path)
            swapped.append((path, raw))
    except BaseException as exc:
        for path, raw in swapped:
            try:
                path.write_bytes(raw)
            except OSError as failure:
                exc.add_note(f"NOT restored, check it by hand: {path} ({failure})")
        raise
    finally:
        for temp in temps:
            temp.unlink(missing_ok=True)
    # The files are written: a character the console cannot show must not raise now.
    encoding = sys.stdout.encoding or "utf-8"
    print("\n".join(report).encode(encoding, "backslashreplace").decode(encoding))
