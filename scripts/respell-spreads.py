#!/usr/bin/env python3
"""Rewrite the spread of a set of rows, `... #{ROW}`, as `... (distinct ROW)`.

    scripts/respell-spreads.py [--check] PATH...

Each PATH is a file, or a directory whose `.rs`, `.clj` and `.md` files are
read. In a `.rs` file `#{{ROW}}` is a spread of ROW in a format string, but
`#{{:title ?t}}` is one of a map. A dated section of
`CHANGELOG.md` says what that release took and is left as it is. A text in a
`.clj` file is data and is left. What is named and left: a set of several, which
is no spread of rows, and a spread whose end is not found, one put together from
several strings. A quoted list of one, `'(a ... #{1})`, cannot be told from a
spread and is rewritten: look at what changed.
With `--check` nothing is written, and what would change is counted.
"""

import re
import sys
from pathlib import Path

# The dots and the set, with a line's end between them: a comment's next line
# starts with its marks, a string's may end with a backslash.
SPREAD = re.compile(r"(\.\.\.(?:\s|\\\n|\n\s*//[/!]?)*)#(\{\{?)")
KINDS = {".rs", ".clj", ".md"}


def end(text, at, doubled):
    """Where the brace that closes the one before `at` starts, or None."""
    depth, step = 1, 2 if doubled else 1
    while at < len(text):
        if text.startswith("{" * step, at):
            depth, at = depth + 1, at + step
        elif text.startswith("}" * step, at):
            depth -= 1
            if depth == 0:
                return at
            at += step
        elif doubled and (value := re.compile(r"\{[^{}]*\}").match(text, at)):
            at = value.end()
        elif not doubled and text[at] == '"' and (closed := string(text, at)):
            at = closed
        else:
            at += 1
    return None


def string(text, at):
    """The end of the text literal at `at`, or None where its line ends first."""
    found = re.compile(r'"[^"\n]*"').match(text, at)
    return found.end() if found else None


def members(row):
    """How many forms stand in `row`, the marks of a comment's lines left out."""
    row = re.sub(r"\\\n|\n\s*//[/!]?", " ", row)
    count, depth, at, inside = 0, 0, 0, False
    while at < len(row):
        closed = string(row, at) if row[at] == '"' else None
        opens, closes = row[at] in "([{", row[at] in ")]}"
        blank = not closed and not depth and (row[at].isspace() or row[at] == ",")
        if not depth and not blank and not inside and not closes:
            count += 1
        inside = not blank and not (closes and depth == 1) and not closed
        depth += opens - closes
        at = closed or at + 1
    return count


def texts(text):
    """Where the text literals of a `.clj` file are."""
    found = re.finditer(r'\\.|;[^\n]*|"(?:\\.|[^"\\])*"', text, re.S)
    return [each.span() for each in found if each[0][0] == '"']


def respelled(text, formats=False, data=False):
    """`text`, which may hold format strings, with each spread rewritten, how many, and those left."""
    count, left, start = 0, [], 0
    while found := SPREAD.search(text, start):
        doubled = formats and found[2] == "{{" and text[found.end() :][:1] != ":"
        opened = found.start(2) + (2 if doubled else 1)
        if data and any(at < found.start() < to for at, to in texts(text)):
            start = found.end()
            continue
        close = end(text, opened, doubled)
        row = text[opened:close] if close else ""
        unended = close is None or "\n\n" in row or "fn " in row
        if unended or members(row) > 1:
            why = "its end is not found" if unended else "a set of several"
            left.append((text.count("\n", 0, found.start()) + 1, why))
            start = found.end()
            continue
        after = text[close + (2 if doubled else 1) :]
        text = f"{text[: found.start()]}{found[1]}(distinct {row}){after}"
        count, start = count + 1, found.start() + len(found[1])
    return text, count, left


def files(paths):
    for path in map(Path, paths):
        if path.is_file():
            yield path
        for held in sorted(path.rglob("*")) if path.is_dir() else []:
            if held.suffix in KINDS and not {"target", ".git"} & set(held.parts):
                yield held


def main(arguments):
    check = "--check" in arguments
    total = 0
    for path in files(argument for argument in arguments if argument != "--check"):
        text = path.read_text()
        dated = re.search(r"^## (?!Unreleased)", text, re.M) if path.name == "CHANGELOG.md" else None
        here, kept = (text[: dated.start()], text[dated.start() :]) if dated else (text, "")
        here, count, left = respelled(here, path.suffix == ".rs", path.suffix == ".clj")
        for line, why in left:
            print(f"{path}:{line}: left, {why}", file=sys.stderr)
        if count:
            print(f"{path}: {count}")
            total += count
            if not check:
                path.write_text(here + kept)
    print(f"{total} spreads {'to rewrite' if check else 'rewritten'}")


if __name__ == "__main__":
    main(sys.argv[1:])
