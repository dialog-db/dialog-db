#!/usr/bin/env python3
"""Rewrite `(select …)`, which 0.6 refuses, as the question it is now.

    (select (?t :todo/title ?n))          (?t :todo/title ?n)
    (select [?n ?c] premise…)             (query (deduce (my:row :my/row* [?n ?c])) premise…)

    scripts/select-to-query.py [--check] [--row 'my:row :my/row*'] PATH…

PATH is a file, or a directory that is searched for source, notation and
Markdown files; `-` reads standard input and writes standard output, for the
text of one notebook cell. Run it again after a merge: what is rewritten holds
no `select`, so a second run changes nothing. `--check` writes nothing and ends
with 1 where there is something to rewrite.

A fact with conditions after it, `(select (?t :a/n ?n) (?t :a/m _))`, was
refused before, so it is left as it is and said, as is a form that does not
close in the text it starts in. The value of a head is put in a row of an
entity of its own, which is right for a test and a one-off question. Where it
stands in a guide, name the entity it is about.
"""

import argparse
import os
import re
import sys

KINDS = (".rs", ".clj", ".md", ".mjs", ".js", ".ts", ".tsx", ".html", ".txt", ".json", ".yaml", ".swift")
SKIPPED = {"target", ".git", "node_modules", "dist"}
OPEN = re.compile(r"\(select(?=[\s\\])")
PLACEHOLDER = re.compile(r"\{\w*\}")
# What stands between two parts: space, and in a string its escaped ends of
# lines.
BETWEEN = re.compile(r"(?:\s|\\n|\\\n)+")


def part(text, at):
    """The end of the part of a form that starts at `at`; None where it never
    closes."""
    depth, quoted = 0, False
    start = at
    while at < len(text):
        char = text[at]
        if char == "\\" and text[at + 1 : at + 2] == '"' and not quoted_bare(text, start):
            quoted = not quoted
            at += 2
            continue
        if char == "\\" and quoted:
            at += 2
            continue
        if char == '"':
            quoted = not quoted
        elif quoted:
            pass
        elif char in "([{":
            depth += 1
        elif char in ")]}":
            if depth == 0:
                return at
            depth -= 1
            if depth == 0:
                return at + 1
        elif depth == 0 and (char.isspace() or BETWEEN.match(text, at)):
            return at
        at += 1
    return None


def quoted_bare(text, at):
    """Whether the form around `at` writes its strings with a bare quote, as
    notation and a raw string do, and not escaped."""
    line = text.rfind("\n", 0, at) + 1
    return 'r#"' in text[line:at] or "\\\"" not in text[at : at + 2000]


def parts(text, at):
    """The parts of the form whose word ends at `at`, and its end."""
    found = []
    while True:
        space = BETWEEN.match(text, at)
        if space:
            at = space.end()
        if text[at : at + 1] == ")":
            return found, at + 1
        end = part(text, at)
        if end is None or end == at:
            return None, None
        found.append((at, end))
        at = end


def rewritten(text, row, said):
    """`text` with each `select` in it as the question it is."""
    made, last, at = [], 0, 0
    while True:
        found = OPEN.search(text, at)
        if not found:
            break
        at = found.end()
        line = text.count("\n", 0, found.start()) + 1
        held, end = parts(text, at)
        if not held:
            said.append((line, "does not close here, or holds nothing"))
            continue
        first = text[held[0][0] : held[0][1]]
        fact = first.startswith("(")
        if len(held) == 1:
            if not fact and not PLACEHOLDER.fullmatch(first):
                said.append((line, "a head with no condition: write a fact"))
                continue
            made += [text[last : found.start()], first]
        elif fact and not re.match(r"\((count|distinct|max|min|option)\b", first):
            said.append((line, "a fact with conditions after it: conclude it, or read one fact"))
            continue
        else:
            rest = text[held[0][1] : end]
            made += [text[last : found.start()], f"(query (deduce ({row} {first}))", rest]
        last = at = end
    return "".join(made) + text[last:]


def files(paths):
    for path in paths:
        if os.path.isfile(path):
            yield path
        for around, within, names in os.walk(path):
            within[:] = sorted(name for name in within if name not in SKIPPED)
            for name in sorted(names):
                if name.endswith(KINDS):
                    yield os.path.join(around, name)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("paths", nargs="+")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--row", default="my:row :my/row*")
    given = parser.parse_args()
    if given.paths == ["-"]:
        said = []
        sys.stdout.write(rewritten(sys.stdin.read(), given.row, said))
        for line, why in said:
            print(f"line {line}: {why}", file=sys.stderr)
        return 0
    changed = 0
    for path in files(given.paths):
        if os.path.abspath(path) == os.path.abspath(__file__):
            continue
        try:
            with open(path, encoding="utf-8", newline="") as held:
                text = held.read()
        except UnicodeDecodeError:
            continue
        said = []
        now = rewritten(text, given.row, said)
        for line, why in said:
            print(f"{path}:{line}: {why}", file=sys.stderr)
        if now != text:
            changed += 1
            print(path)
            if not given.check:
                with open(path, "w", encoding="utf-8", newline="") as held:
                    held.write(now)
    return 1 if given.check and changed else 0


if __name__ == "__main__":
    sys.exit(main())
