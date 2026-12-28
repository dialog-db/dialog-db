#!/usr/bin/env python3
"""Rename the notation's words of before 0.6 (#2130).

    (effect (_ :todo/drop! {:todo ?t}) (retract (?t :todo/title ?x)))
    (claim :todo/title :the app.todo/title :as text)

become

    (rule (_ :todo/drop! {:todo ?t}) (retract (?t :todo/title ?x)))
    (concept :todo/title :the app.todo/title :as text)

and so do the names with the old word in them: `:syntax-claim` becomes
`:syntax-concept`, `dialog.syntax/claim` `dialog.syntax/concept`, and
`dialog.claim/value` `dialog.concept/value`.

`concept` was also the older word for a rule. A text has to be rid of it before
a claim takes the word, so this first does what `respell-rules.py` does,
`(concept (?t …) premise…)` to `(assert (?t …) premise…)`, and what
`respell-claims.py` does, `(claim (:todo/title text) :app.todo/title)` to a
claim that names its parts. Older words are gone, and nothing reads them.

Usage: scripts/rename-words.py [--check] [PATH ...]

With no PATH, every tracked `.clj`, `.json`, `.md`, `.rs` and `.txt` file outside the
dated records (`RECORDS`). It may be run again: a branch that takes in the
renamed text joins it first and is then run through this once more. `--check`
changes nothing and fails where there is something to rename.

Renamed is code: a form, and in the guide the word on its own between
backticks. What prose says, and a word a program puts together from pieces, are
yours to change. Left as it is and listed is a rule or a claim that one of the
two other scripts leaves. A design note tells what was decided and when, so a
paragraph of one that has a date, or a form with the labels of an earlier
notation (`text: ?x`), stays. A file whose subject is the older words says
`older-words` in a comment, and is left whole.

`claim-one`, `claim-many`, `claim-max` and `claim-min` stay: they pick among
the facts of a relation, which is what a claim still is.
"""

import argparse
import importlib.util
import pathlib
import re
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent
sys.dont_write_bytecode = True
ENDINGS = (".clj", ".json", ".md", ".rs", ".txt")
KEEP = "older-words"

# What was written on a day and stays as it was.
RECORDS = (
    "CHANGELOG.md",
    "notes/",
    "research/",
    "scripts/",
    "design/macros/design-clauses.md",
    "design/macros/cold-start/",
    "design/macros/trial-own-variables/",
    "design/notation-handoff/",
    "design/layer-resolution/rounds/",
)
JOURNAL = re.compile(r"(^|/)(journal[^/]*\.md|reviews/)")

# What follows a word where it heads a form: a part of it, or a stand-in for
# one. In prose, "(claim it first)", it is another word. A claim whose name is
# applied to its type, `(claim (:a/b text) …)`, is one `respell-claims.py` left:
# under the new word it would pass for the older word's rule.
GAP = r"(?:[ \n]|\\n|\\\n)+"
PART = r"(?:[:{\[?<#@`_%]|…|\.\.\.|HEAD\b|NAME\b|name\b|head\b|part\b|trigger\b)"
FORMS = (
    (re.compile(rf"\(effect(?={GAP}(?:\(|{PART}))"), "(rule"),
    (re.compile(r"(?<=[`\"])\(effect(?=\))"), "(rule"),
    (re.compile(rf"\(claim(?={GAP}{PART})"), "(concept"),
)
# A word before the end of a line of a comment, its parts on the next.
WRAPPED = (
    (re.compile(r"\(effect(?=\n\s*//[/!]? \()"), "(rule"),
    (re.compile(r"\(claim(?=\n\s*//[/!]? [:{])"), "(concept"),
)
NAMES = (
    (re.compile(r"(?<![\w/-])syntax-claim(?![\w/-])"), "syntax-concept"),
    (re.compile(r"(?<![\w-])syntax-rule/claim(?![\w/-])"), "syntax-rule/concept"),
    (re.compile(r"(?<![\w.])syntax\.rule/claim(?![\w/-])"), "syntax.rule/concept"),
    (re.compile(r"(?<![\w.])dialog\.syntax/claim(?![\w/-])"), "dialog.syntax/concept"),
    (re.compile(r"(?<![\w.])dialog\.claim/value(?![\w/-])"), "dialog.concept/value"),
)
# "an effect" is "a rule".
ARTICLES = (
    (re.compile(r"\b(a|A)n(\s+(?://[/!]?\s+)?`{0,3}\(?)(?=rule\b)"), r"\1\2"),
)
WORDS = (
    (re.compile(r"(?<!`)`effect`(?!`)"), "`rule`"),
    (re.compile(r"(?<!`)`claim`(?!`)"), "`concept`"),
)


def sibling(name):
    """The script `name` beside this one, whose file name is no module's."""
    spec = importlib.util.spec_from_file_location(
        name.replace("-", "_"), HERE / f"{name}.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


RULES = sibling("respell-rules")
CLAIMS = sibling("respell-claims")


def moved(text, word, by):
    """`text` with the lines of each `(word …)` that stand under its first
    part moved with it: the new word is longer by `by` letters."""
    out = []
    at = 0
    for match in re.finditer(rf"\({word} (?=\S)", text):
        column = match.end() - (text.rfind("\n", 0, match.end()) + 1)
        if match.start() < at:
            continue
        try:
            end = CLAIMS.end_of(text, match.start())
        except CLAIMS.Left:
            continue
        form = text[match.start() : end]
        under = re.compile(r"\n {%d}(?=\S)" % column)
        out += [text[at : match.start()], under.sub("\n" + " " * (column + by), form)]
        at = end
    out.append(text[at:])
    return "".join(out)


DATED = re.compile(r"\b20\d\d-\d\d-\d\d\b|\([^()\s]+[^()]*\s\w+: \S")


def renamed(text, ending, kind=""):
    """`text` in the new words, how many places changed, and what is left for
    its author, each with its line. `kind` is the folder it is of."""
    if kind == "design":
        count, left, out, line = 0, [], [], 1
        for part in re.split(r"(\n\s*\n)", text):
            new = part
            if not DATED.search(part):
                new, more, lines = renamed(part, ending)
                count += more
                left += [(line + at - 1, *rest) for at, *rest in lines]
            line += part.count("\n")
            out.append(new)
        return "".join(out), count, left
    rust = ending in (".rs", ".json")
    count, left = 0, []
    for script in (RULES, CLAIMS):
        # A file whose subject is an older spelling says so to its script.
        if script.KEEP in text:
            continue
        text, more, lines = script.respell(text, rust)
        count += more
        left += lines
    text = moved(moved(text, "claim", 2), "effect", -2)
    pairs = FORMS + WRAPPED + NAMES + (WORDS if kind == "guide" else ())
    for pattern, word in pairs:
        text, more = pattern.subn(word, text)
        count += more
    for pattern, word in ARTICLES:
        text = pattern.sub(word, text)
    return text, count, left


def folder(path):
    """`guide` or `design`, where `path` is in one of this repository."""
    try:
        return path.resolve().relative_to(HERE.parent).parts[0]
    except ValueError:
        return ""


def files(paths):
    if paths:
        for path in map(pathlib.Path, paths):
            if path.is_dir():
                yield from sorted(p for p in path.rglob("*") if p.suffix in ENDINGS)
            else:
                yield path
        return
    root = HERE.parent
    listed = subprocess.run(
        ["git", "ls-files", *(f"*{ending}" for ending in ENDINGS)],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    for name in listed.stdout.splitlines():
        if not name.startswith(RECORDS) and not JOURNAL.search(name):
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
        new, count, left = renamed(text, path.suffix, folder(path))
        for line, why, form in left:
            print(f"left {path}:{line}: {why}: {form}", file=sys.stderr)
        if new == text:
            continue
        total += count
        print(f"{path}: {count}")
        if not said.check:
            path.write_text(new)
    print(f"{total} places" + (" to rename" if said.check else " renamed"))
    return 1 if said.check and total else 0


if __name__ == "__main__":
    sys.exit(main())
