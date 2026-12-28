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
place (#1592). A `deduce*` that ties a variable by `=` is listed as well: the
map is stored as another rule, with what `=` ties put in its place.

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
import bisect
import pathlib
import re
import subprocess
import sys

# What follows the word in a rule: a part of it, or a stand-in for its head. In
# prose, "(concept fields are …)", it is another word, and so it is before a
# name and what is said of it, `(concept :a/b :the x.a/b :as text)`, or where
# only the word is meant, `(concept …)` or, in a pattern, `(concept ... _)`.
START = re.compile(
    r"\((?:concept(?!(?:\s|//[/!])+[^\s()]+(?:\s|//[/!])+:(?:the|as|description)\b)(?!\s+(?:…\)|\.\.\.(?:\s+_)?\s*\)))"
    r"(?=(?:\s|\\n)+(?:[^\w\s:]|_|(?:HEAD|head)\b))|deduce\*(?=(?:\s|\\n)+\[)"
    r"|deduce(?=(?:\s|\\n)+(?:\(|\#\{)))"
)
SPACE = re.compile(r"(?:\s|,|\\n|\\\n|;[^\n]*)+")
RECORDS = ("notes/", "research/", "CHANGELOG.md", "design/")
KEEP = "older-rule-word"


# A number tied to a variable by `=`, or what a format string puts there.
NUMBER = r"(?:-?\d[\d.]*(?:[eE][+-]?\d+)?|\{\w*\})"
TIED = re.compile(rf"^\((?:\?[\w-]+ = {NUMBER}|{NUMBER} = \?[\w-]+)\)$")
# A premise that ties a variable. A `deduce*` kept it, and a map does not.
EQUAL = re.compile(r"^\((?:\?[\w-]+ = |.+ = \?[\w-]+\)$)", re.S)
# A premise that reads a command, which `assert` is warned of.
COMMAND = re.compile(r"^\((?!unless\b)[^(]*:[\w./-]+\*?![\s*]")
# A text of a Rust file, and what stands before one whose braces are doubled.
TEXTS = re.compile(r'//[^\n]*|r(#*)".*?"\1|\'"\'|"(?:\\.|[^"\\])*"', re.S)
FORMATS = re.compile(r"\b(?:format|write|writeln)!\(\s*(?:&mut \w+,\s*|\w+,\s*)?$")


# A text of a form, as written and within a text of a Rust file. What it
# escapes does not end it.
QUOTED = {
    '"': re.compile(r'"(?:\\.|[^"\\])*"', re.S),
    '\\"': re.compile(r'\\"(?:\\\\\\"|(?!\\").)*\\"', re.S),
}


class Left(Exception):
    """Why a rule is left as it is."""


def past(text, at):
    """Just past the part at `at`: a bracket to the one that closes it, a
    text, or a word. A comment runs to the end of its line."""
    opened = []
    while at < len(text):
        char = text[at]
        quote = next((q for q in ('\\"', '"') if text.startswith(q, at)), None)
        if quote:
            ended = QUOTED[quote].match(text, at)
            if not ended:
                raise Left("text that does not end")
            at = ended.end()
        elif char == ";" and opened:
            line = text.find("\n", at)
            if line < 0:
                raise Left("it does not close")
            at = line
            continue
        elif char in "([{":
            opened.append(char)
            at += 1
        elif char in ")]}":
            if not opened:
                return at
            if opened.pop() + char not in ("()", "[]", "{}"):
                raise Left("its brackets do not pair")
            at += 1
        elif not opened and (char.isspace() or text.startswith("\\n", at)):
            return at
        else:
            at += 1
            continue
        if not opened and at < len(text) and text[at] in ")]} \n":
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


# A comment of a Rust file with the lines that go on with it, a text of it, or a
# quote that starts none.
APART = re.compile(
    r"//[^\n]*(?:\n[ \t]*//[^\n]*)*|r(#*)\".*?\"\1|'\"'|\"(?:\\.|[^\"\\])*\"", re.S
)


def apart(text):
    """What cuts `text`, a Rust file, where the comment or the text in it ends
    that holds a place: a form there ends before it does."""
    spans = [each.span() for each in APART.finditer(text)]
    starts = [start for start, _ in spans]

    def held(at):
        found = bisect.bisect_right(starts, at) - 1
        return text[: spans[found][1]] if found >= 0 and at < spans[found][1] else text

    return held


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


def spans(text, at, end):
    """The parts of `text` from `at` to `end`, by where each begins and
    ends: those of the rule, and what is said of it, `@name :app/x`, each a
    key and its values, `@doc/tag* :a, :b`."""
    own, about = [], []
    more = False
    while True:
        space = SPACE.match(text, at)
        start = space.end() if space else at
        if start >= end:
            return own, about
        listed = about and "," in text[about[-1][1] - 1 : start]
        at = past(text, start)
        if text[start] == "@":
            about.append((start, at))
            more = True
        elif more or listed:
            about[-1] = (about[-1][0], at)
            more = False
        else:
            own.append((start, at))


def map_of(text, start, end, twice):
    """The rule at `start`, as a `deduce` of a map, and what is said of it
    after the map. Its premises stand as they are written, comments and all."""
    own, about = spans(text, start + text[start:].index(" "), end)
    said = [text[a:b].rstrip(",") for a, b in about]
    (a, b), *own = own
    head = text[a:b]
    if head.startswith("["):
        head = " ".join(parts(head, 1))
    elif head.startswith("#{"):
        head = " ".join(parts(head, 3 if twice else 2))
    pairs = []
    while len(own) > 1 and text[own[0][0]] == ":":
        (a, b), (c, d), *own = own
        # A name is said of the rule, and is none of its parts.
        if text[a:b] == ":name":
            said.append(f"@name {text[c:d]}")
        else:
            pairs.append(f"{text[a:b]} {text[c:d]}")
    premises = ""
    if own:
        at = own[0][0]
        for a, b in about:
            if a > at:
                premises += text[at:a].rstrip() if b >= own[-1][1] else text[at:a]
                at = SPACE.match(text, b).end() if SPACE.match(text, b) else b
        premises = (premises + text[at:end]).rstrip()
    line = text.rfind("\n", 0, start) + 1
    comment = re.match(r"\s*(?://[/!]?|;+)", text[line:start])
    between, after = " ", " "
    if "\n" in text[start:end]:
        margin = "\n" + (comment.group() if comment else "")
        between = margin.ljust(start - line + 1 + len("(deduce {"))
        after = margin.ljust(start - line + 1 + len("(deduce "))
    open_, close = ("{{", "}}") if twice else ("{", "}")
    entries = [
        f":when #{open_}{premises}{close}",
        f":assert #{open_}{head}{close}",
        *pairs,
    ]
    return after.join([f"(deduce {open_}{between.join(entries)}{close}", *said])


def respell(text, rust=False):
    """`text` with its rules respelled, how many, and what is to be said of
    some: those left, and those now stored as another rule."""
    twice = formatted(text) if rust else []
    held = apart(text) if rust else lambda at: text
    out = []
    left = []
    at = 0
    count = 0
    for match in START.finditer(text):
        if match.start() < at:
            continue
        try:
            said = parts(held(match.start()), match.end())
            # `(concept …)` in prose is any rule.
            if not premised(said) and said not in (["…"], ["..."]):
                raise Left("no premise")
        except Left as why:
            line = text.count("\n", 0, match.start()) + 1
            shown = text[match.start() : match.start() + 70].split("\n")[0]
            left.append((line, f"left, {why}", shown))
            continue
        if mapped(match.group(), said):
            if match.group() == "(deduce*" and any(EQUAL.match(part) for part in said):
                line = text.count("\n", 0, match.start()) + 1
                shown = text[match.start() : match.start() + 70].split("\n")[0]
                left.append((line, "stored as another rule, for its `=`", shown))
            end = match.end()
            for part in said:
                end = past(text, SPACE.match(text, end).end())
            doubled = any(a < match.start() < b for a, b in twice)
            out += [
                text[at : match.start()],
                map_of(text, match.start(), end, doubled),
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
            print(f"{path}:{line}: {why}: {rule}", file=sys.stderr)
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
