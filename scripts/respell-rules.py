#!/usr/bin/env python3
"""Respell rules written with an older word, `concept` or the short `deduce`,
with `assert`.

    (concept (?item :grocery/open ?name)
      (?item :grocery/name ?name))

and

    (deduce (?item :grocery/open ?name)
      (?item :grocery/name ?name))

both become

    (assert (?item :grocery/open ?name)
      (?item :grocery/name ?name))

Usage: scripts/respell-rules.py [--check] [PATH ...]

With no PATH, every tracked `.clj`, `.md` and `.rs` file outside the dated
records (notes, research, journals, handoffs, the changelog). It may be run
again. `--check` changes nothing and fails where there is something to
respell. A `deduce` of a map stays, and a `deduce*` is for a hand.

A rule with no premise is left and listed, since `(assert FACT)` stores the
fact, and so is one that does not close where it is written. A template is
respelled as any text is: the macro that holds it is then another macro,
stored under another entity. A file whose subject is the older word says
`older-rule-word` in a comment, and is left whole.
"""

import argparse
import pathlib
import re
import subprocess
import sys

# What follows the word in a rule: a part of it, or a stand-in for its head. In
# prose, "(concept fields are …)", it is another word.
START = re.compile(
    r"\((?:concept(?=(?:\s|\\n)+(?:[^\w\s]|_|(?:HEAD|head)\b))|deduce(?=(?:\s|\\n)+\())"
)
SPACE = re.compile(r"(?:\s|,|\\n|\\\n|;[^\n]*)+")
RECORDS = ("notes/", "research/", "CHANGELOG.md", "design/")
KEEP = "older-rule-word"


class Left(Exception):
    """Why a rule is left as it is."""


def past(text, at):
    """Just past the part at `at`: a bracket to the one that closes it, a
    text, or a word. A comment runs to the end of its line."""
    depth = 0
    while at < len(text):
        char = text[at]
        quote = next((q for q in ('\\"', '"') if text.startswith(q, at)), None)
        if quote:
            close = text.find(quote, at + len(quote))
            if close < 0:
                raise Left("text that does not end")
            at = close + len(quote)
        elif char == ";" and depth:
            line = text.find("\n", at)
            if line < 0:
                raise Left("it does not close")
            at = line
            continue
        elif char in "([{":
            depth += 1
            at += 1
        elif char in ")]}":
            if not depth:
                return at
            depth -= 1
            at += 1
        elif not depth and (char.isspace() or text.startswith("\\n", at)):
            return at
        else:
            at += 1
            continue
        if not depth and at < len(text) and text[at] in ")]} \n":
            return at
    raise Left("it does not close")


def parts(text, at):
    """The parts from `at` to the bracket that closes what holds them."""
    found = []
    while True:
        space = SPACE.match(text, at)
        at = space.end() if space else at
        if at >= len(text):
            raise Left("it does not close")
        if text[at] in ")]}":
            return found
        end = past(text, at)
        if end == at:
            raise Left("a part this script does not read")
        found.append(text[at:end])
        at = end


def premised(said):
    """Whether something follows the head and its attributes."""
    rest = said[1:]
    while len(rest) > 1 and rest[0].startswith((":", "@")):
        rest = rest[2:]
    return bool(rest)


def respell(text):
    """`text` with its rules respelled, how many, and those left."""
    out = []
    left = []
    at = 0
    count = 0
    for match in START.finditer(text):
        if match.start() < at:
            continue
        try:
            said = parts(text, match.end())
            # `(concept …)` in prose is any rule.
            if not premised(said) and said not in (["…"], ["..."]):
                raise Left("no premise")
        except Left as why:
            line = text.count("\n", 0, match.start()) + 1
            shown = text[match.start() : match.start() + 70].split("\n")[0]
            left.append((line, str(why), shown))
            continue
        # `concept` is one longer: a head over several lines moves with it.
        start = SPACE.match(text, match.end()).end()
        end = past(text, start)
        column = start - (text.rfind("\n", 0, start) + 1)
        aligned = re.compile("\n (?= {%d})" % column)
        flat = match.group() == "(concept" and start == match.end() + 1
        # A template among the head's parts may write a rule of its own.
        head, inside, _ = respell(text[match.end() : end])
        out += [
            text[at : match.start()],
            "(assert",
            aligned.sub("\n", head) if flat else head,
        ]
        at = end
        count += 1 + inside
    out.append(text[at:])
    return "".join(out), count, left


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
        new, count, left = respell(text)
        for line, why, rule in left:
            print(f"left {path}:{line}: {why}: {rule}", file=sys.stderr)
        if not count:
            continue
        total += count
        print(f"{path}: {count}")
        if not said.check:
            path.write_text(new)
    print(f"{total} rules" + (" to respell" if said.check else " respelled"))
    return 1 if said.check and total else 0


if __name__ == "__main__":
    sys.exit(main())
