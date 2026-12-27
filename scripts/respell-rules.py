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

A `deduce` that `assert` does not say the same of becomes one of a map,
`(deduce {:when #{…} :assert #{…}})`: a `deduce*`, a head with no subject, a
head of several relations, one with no variable, one that reads a command, and
one with a number tied by `=`, which an `assert` writes in the variable's
place (#1592).

Usage: scripts/respell-rules.py [--check] [PATH ...]

With no PATH, every tracked `.clj`, `.md` and `.rs` file outside the dated
records (notes, research, journals, handoffs, the changelog). It may be run
again. `--check` changes nothing and fails where there is something to
respell. A `deduce` of a map stays.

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
    r"\((?:concept(?=(?:\s|\\n)+(?:[^\w\s]|_|(?:HEAD|head)\b))|deduce\*(?=(?:\s|\\n)+\[)"
    r"|deduce(?=(?:\s|\\n)+(?:\(|\#\{)))"
)
SPACE = re.compile(r"(?:\s|,|\\n|\\\n|;[^\n]*)+")
RECORDS = ("notes/", "research/", "CHANGELOG.md", "design/")
KEEP = "older-rule-word"


# A number tied to a variable by `=`, or what a format string puts there.
NUMBER = r"(?:-?\d[\d.]*|\{\w*\})"
TIED = re.compile(rf"^\((?:\?[\w-]+ = {NUMBER}|{NUMBER} = \?[\w-]+)\)$")
# A premise that reads a command, which `assert` is warned of.
COMMAND = re.compile(r"^\((?!unless\b)[^(]*:[\w./-]+\*?![\s*]")
# A text of a Rust file, and what stands before one whose braces are doubled.
TEXTS = re.compile(r'//[^\n]*|r(#*)".*?"\1|\'"\'|"(?:\\.|[^"\\])*"', re.S)
FORMATS = re.compile(r"\b(?:format|write|writeln)!\(\s*(?:&mut \w+,\s*|\w+,\s*)?$")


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


def formatted(text):
    """The spans of `text`, a Rust file, whose braces are written twice."""
    return [
        each.span()
        for each in TEXTS.finditer(text)
        if FORMATS.search(text, max(0, each.start() - 80), each.start())
    ]


def mapped(word, said):
    """Whether the rule of `word` and its parts `said` is written as a map."""
    if word == "(deduce*":
        return True
    if word != "(deduce":
        return False
    head = said[0]
    inner = parts(head, 1) if head.startswith("(") else []
    return (
        not inner
        or inner[0].startswith(":")
        or sum(part.startswith(":") for part in inner[1::2]) > 1
        and ":in" not in inner
        or any(TIED.match(part) or COMMAND.match(part) for part in said[1:])
        # Facts alone, which `assert` would read as two writes and warn of.
        or not re.search(r"[?_%]|\{\w+\}", " ".join(said))
    )


def map_of(text, start, end, said, twice):
    """The rule at `start`, as a `deduce` of a map. Its premises stand as they
    are written, comments and all."""
    head, rest = said[0], said[1:]
    if head.startswith("["):
        head = " ".join(parts(head, 1))
    elif head.startswith("#{"):
        head = " ".join(parts(head, 3 if twice else 2))
    pairs = []
    while len(rest) > 1 and rest[0].startswith((":", "@")):
        pairs.append(f"{rest[0]} {rest[1]}")
        rest = rest[2:]
    # Where the premises begin: past the head and the attributes.
    at = SPACE.match(text, start + text[start:].index(" ")).end()
    for _ in range(1 + 2 * len(pairs)):
        at = past(text, at)
        at = SPACE.match(text, at).end()
    premises = text[at:end].rstrip()
    line = text.rfind("\n", 0, start) + 1
    comment = re.match(r"\s*(?://[/!]?|;+)", text[line:start])
    between = " "
    if "\n" in text[start:end]:
        margin = comment.group() if comment else ""
        between = "\n" + margin.ljust(start - line + len("(deduce {"))
    open_, close = ("{{", "}}") if twice else ("{", "}")
    entries = [
        f":when #{open_}{premises}{close}",
        f":assert #{open_}{head}{close}",
        *pairs,
    ]
    return f"(deduce {open_}{between.join(entries)}{close}"


def respell(text, rust=False):
    """`text` with its rules respelled, how many, and those left."""
    twice = formatted(text) if rust else []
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
        if mapped(match.group(), said):
            end = match.end()
            for part in said:
                end = past(text, SPACE.match(text, end).end())
            doubled = any(a < match.start() < b for a, b in twice)
            out += [
                text[at : match.start()],
                map_of(text, match.start(), end, said, doubled),
            ]
            at = end
            count += 1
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
        new, count, left = respell(text, path.suffix == ".rs")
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
