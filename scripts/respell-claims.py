#!/usr/bin/env python3
"""Respell claims, naming their parts.

    (claim (:todo/title text) :app.todo/title)
    (claim (:todo/title text) {:the :app.todo/title :cardinality :one})

become

    (claim :todo/title :the app.todo/title :as text)

and so does a claim that names its parts in an older way, with a star on its
name or a keyword after `:the`:

    (claim :todo/title* :the :app.todo/title :as text)

The star is said where the relation is used, and one claim gives both names.
The compiler's own source keeps its stars: it looks its claims up by the name
they are declared under.

Usage: scripts/respell-claims.py [--check] [PATH ...]

With no PATH, every tracked `.clj`, `.md` and `.rs` file outside the dated
records (notes, research, design, the changelog). It may be run
again: a claim in the new spelling is left as it is. `--check` changes
nothing and fails where there is something to respell.

A claim it cannot respell without a choice is left and listed: one that
says a layer or a cardinality its name does not, one with a comment inside,
one whose parts a Rust format string fills by position, and one in the oldest
spelling inside a template. Any other claim of a template is respelled, and
its spelling is a part of the macro stored, which is another one then. A file
whose subject is the older spelling says `older-claim-spelling` in a comment, and is left
whole.
"""

import argparse
import pathlib
import re
import subprocess
import sys

OPEN, CLOSE = "([{", ")]}"
START = re.compile(r"\(claim(?=\s+\()")
# A claim that names its parts, with a star on its name or a keyword after
# `:the`. A Rust format string may fill either.
BEFORE = r"(?:\s+:description\s+\\?\"[^\"]*\"|\s+:as\s+[^\s(){}\[\]]+)*"
NAMED = re.compile(
    r"(\(claim\s+[:{][^\s()]*?)(\*?)(" + BEFORE + r"\s+:the\s+)(:?)(?=[^\s():])"
)
RECORDS = ("notes/", "research/", "CHANGELOG.md", "design/")
KEEP = "older-claim-spelling"
COMPILER = "dialog-notation/src/"
WIDTH = 80


class Left(Exception):
    """Why a claim is left as it is."""


def end_of(text, at):
    """Just past the bracket that closes the one at `at`."""
    depth = 0
    quoted = None
    while at < len(text):
        char = text[at]
        if quoted:
            if text.startswith(quoted, at):
                at += len(quoted)
                quoted = None
                continue
            if quoted == '"' and char == "\\":
                at += 1
        elif char == '"':
            quoted = '"'
        elif text.startswith('\\"', at):
            quoted = '\\"'
            at += 1
        elif char == ";":
            raise Left("a comment inside")
        elif char in OPEN:
            depth += 1
        elif char in CLOSE:
            depth -= 1
            if depth == 0:
                return at + 1
        at += 1
    raise Left("it does not close")


def parts(text, start, end):
    """The places of the parts between two brackets, split where a space
    stands outside any bracket."""
    found = []
    at = start
    while at < end:
        # A line of a Rust string may end in `\\n` or `\\`.
        space = re.compile(r"(?:\s|,|\\n(?=\s|\\|\()|\\\n)+").match(text, at, end)
        if space:
            at = space.end()
            continue
        begin = at
        while at < end and not text[at].isspace() and text[at] != ",":
            if text[at] == "\\" and text[at : at + 2] != '\\"':
                break
            at = end_of(text, at) if text[at] in OPEN else quote_end(text, at)
        if at == begin:
            raise Left("a part this script does not read")
        found.append((begin, at))
    return found


def quote_end(text, at):
    for mark in ('\\"', '"'):
        if text.startswith(mark, at):
            close = text.find(mark, at + len(mark))
            if close < 0:
                raise Left("text that does not end")
            return close + len(mark)
    return at + 1


def respelled(text, start, rust):
    """The claim at `start` in the new spelling, and where it ends."""
    end = end_of(text, start)
    # One between two backticks is code in prose.
    if start and text[start - 1] == "`" and text[end : end + 1] != "`":
        raise Left("a template")
    said = parts(text, start + len("(claim"), end - 1)
    whole = [text[a:b] for a, b in said]
    head = parts(text, said[0][0] + 1, said[0][1] - 1)
    if len(head) == 3 and text[slice(*head[0])] == "entity":
        head = head[1:]
    if len(head) != 2:
        raise Left("its head is not a name and a type")
    name = text[slice(*head[0])]
    kind = text[slice(*head[1])]
    if not name.startswith(":"):
        raise Left("its name is no keyword")

    description = None
    rest = whole[1:]
    if ":description" in rest:
        at = rest.index(":description")
        if at + 1 >= len(rest):
            raise Left("a description of nothing")
        description = rest[at + 1]
        rest = rest[:at] + rest[at + 2 :]
    if len(rest) != 1:
        raise Left("it says more than its attribute")
    the = rest[0]
    if the.startswith("{"):
        doubled = the.startswith("{{")
        a = said[whole.index(the)][0] + (2 if doubled else 1)
        b = said[whole.index(the)][1] - (2 if doubled else 1)
        pairs = [text[x:y] for x, y in parts(text, a, b)]
        keys = dict(zip(pairs[::2], pairs[1::2]))
        many = ":many" if name.endswith("*") else ":one"
        if len(pairs) % 2 or keys.pop(":cardinality", many) != many:
            raise Left("a cardinality its name does not say")
        if set(keys) != {":the"}:
            raise Left("it says more than its attribute")
        the = keys[":the"]
    if not re.match(r":[^\s:]", the):
        raise Left("its attribute is no keyword")
    if rust and "{}" in (name + kind + the).replace("{{}}", ""):
        raise Left("a format string fills it by position")

    line = text.rfind("\n", 0, start) + 1
    indent = start - line
    tail = "" if description is None else f" :description {description}"
    flat = f"(claim {name} :the {the[1:]} :as {kind}{tail})"
    broken = "\n" in text[start:end] and "\\n" not in text[start:end]
    if not broken or ("\n" not in kind and indent + len(flat) <= WIDTH):
        return flat, end
    # Over several lines, the type is kept as it was laid out, moved with
    # where it starts.
    pad = "\n" + " " * (indent + 2)
    was = head[1][0] - (text.rfind("\n", 0, head[1][0]) + 1)
    lines = kind.split("\n")
    shift = indent + 2 + len(":as ") - was
    moved = [lines[0]]
    for each in lines[1:]:
        bare = each.lstrip(" ")
        moved.append(" " * max(0, len(each) - len(bare) + shift) + bare)
    tail = "" if description is None else f"{pad}:description {description}"
    return (
        f"(claim {name} :the {the[1:]}{pad}:as " + "\n".join(moved) + f"{tail})",
        end,
    )


def respell(text, rust, named=True, apart=None):
    """`text` with its claims respelled, how many, and those left. `apart` gives
    what cuts a text at the end of the part of it that holds a place."""
    held = apart(text) if apart else lambda at: text
    out = []
    left = []
    count = 0
    at = 0
    for match in START.finditer(text):
        start = match.start()
        if start < at:
            continue
        try:
            new, end = respelled(held(start), start, rust)
        except Left as why:
            line = text.count("\n", 0, start) + 1
            left.append((line, str(why), text[start : start + 60].split("\n")[0]))
            continue
        out += [text[at:start], new]
        at = end
        count += 1
    out.append(text[at:])

    text = "".join(out)
    if not named:
        return text, count, left

    def plain(match):
        nonlocal count
        name, star, the, colon = match.groups()
        # A claim is refused of a name whose domain has a dot, which is the
        # relation's in full and wants a short one, and of a `!` name.
        # One of Dialog's own has the one name it is declared by.
        whole = "." in name.split("/")[0] or name.endswith("!")
        own = not re.search(r"[/{}]", name)
        kept = star if whole or own else ""
        count += star != kept or bool(colon)
        return name + kept + the

    return NAMED.sub(plain, text), count, left


def files(paths):
    if paths:
        for path in map(pathlib.Path, paths):
            if path.is_dir():
                yield from (
                    each
                    for each in sorted(path.rglob("*"))
                    if each.suffix in (".clj", ".md", ".rs")
                )
            else:
                yield path
        return
    root = pathlib.Path(__file__).resolve().parent.parent
    listed = subprocess.run(
        ["git", "ls-files", "*.clj", "*.md", "*.rs"],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    for name in listed.stdout.splitlines():
        if not name.startswith(RECORDS):
            yield root / name


def main():
    read = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    read.add_argument("--check", action="store_true")
    read.add_argument("path", nargs="*")
    said = read.parse_args()
    total = 0
    for path in files(said.path):
        text = path.read_text()
        if KEEP in text:
            continue
        new, count, left = respell(
            text, path.suffix == ".rs", COMPILER not in str(path)
        )
        for line, why, claim in left:
            print(f"left {path}:{line}: {why}: {claim}", file=sys.stderr)
        if not count:
            continue
        total += count
        print(f"{path}: {count}")
        if not said.check:
            path.write_text(new)
    print(f"{total} claims" + (" to respell" if said.check else " respelled"))
    return 1 if said.check and total else 0


if __name__ == "__main__":
    sys.exit(main())
