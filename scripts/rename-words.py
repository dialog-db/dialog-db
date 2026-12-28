#!/usr/bin/env python3
"""Rename the notation's words of before 0.6 (#2130).

    (effect (_ :todo/drop! {:todo ?t}) (retract (?t :todo/title ?x)))
    (claim :todo/title :the app.todo/title :as text)
    (assert (?t :todo/open ?x) (?t :todo/title ?x))

become

    (rule (_ :todo/drop! {:todo ?t}) (retract (?t :todo/title ?x)))
    (concept :todo/title :the app.todo/title :as text)
    (rule (deduce (?t :todo/open ?x)) (?t :todo/title ?x))

and so do the names with the old word in them: `:syntax-claim` becomes
`:syntax-concept`, `dialog.syntax/claim` `dialog.syntax/concept`, and
`dialog.claim/value` `dialog.concept/value`.

`concept` was also the older word for a rule. A text has to be rid of it before
a claim takes the word, so this first does what `respell-rules.py` does,
`(concept (?t …) premise…)` to `(assert (?t …) premise…)`, and what
`respell-claims.py` does, `(claim (:todo/title text) :app.todo/title)` to a
claim that names its parts. Older words are gone, and nothing reads them.
`(assert FACT)` with nothing after the fact stores it, and stays.

Usage: scripts/rename-words.py [--check] [PATH ...]

With no PATH, every tracked `.clj`, `.json`, `.md`, `.rs` and `.txt` file outside the
dated records (`RECORDS`). It may be run again: a branch that takes in the
renamed text joins it first and is then run through this once more. `--check`
changes nothing and fails where there is something to rename.

Renamed is code: a form, and in the guide the word on its own between
backticks. What prose says is yours to change. A design note tells what was
decided and when, so a paragraph of one that has a date, or a form with the
labels of an earlier notation (`text: ?x`), stays. A file whose subject is the
older words says `older-words` in a comment, and is left whole.

Listed is each form this script does not read: one that a program puts together
from pieces, `format!("(assert ") + …`, and one that ends outside its text. It
then ends with an error: read each of them, and what tests expect of a message.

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
PART = r"(?:[:{\[?<#@`_%]|…|\.\.\.|[A-Z]{2,}\b|name\b|head\b|part\b|trigger\b)"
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


def moved(text, word, by, rust):
    """`text` with the lines of each `(word …)` that stand under its first
    part moved with it: the new word is longer by `by` letters."""
    out = []
    at = 0
    held = RULES.apart(text) if rust else lambda at: text
    for match in re.finditer(rf"\({word} (?=\S)", text):
        column = match.end() - (text.rfind("\n", 0, match.end()) + 1)
        if match.start() < at:
            continue
        try:
            end = CLAIMS.end_of(held(match.start()), match.start())
        except CLAIMS.Left:
            continue
        form = text[match.start() : end]
        under = re.compile(r"\n {%d}(?=\S)" % column)
        out += [text[at : match.start()], under.sub("\n" + " " * (column + by), form)]
        at = end
    out.append(text[at:])
    return "".join(out)


# An `assert` that may have premises: a part follows, or a stand-in for one.
RULE = re.compile(rf"\(assert(?={GAP}(?:\(|{PART}))")


def deduced(text, rust):
    """`text` with each `(assert HEAD premise…)` written `(rule (deduce HEAD)
    premise…)`, how many, and those that do not close where they are written.
    The lines of a head move with it; the premises stay where they are."""
    word, now = "(assert", "(rule (deduce"
    by = len(now) - len(word)
    changes, left = [], []
    held = RULES.apart(text) if rust else lambda at: text
    for match in RULE.finditer(text):
        try:
            parts = RULES.parts(held(match.start()), match.end())
            if parts and parts[0] == "...":
                # A pattern of a write's last part, whatever is before it.
                continue
            if not RULES.premised(parts):
                # `(assert (?t :a/b 1){premises})`, whose text a program ends.
                if parts and re.search(r"[)\]}]\{\w*\}$", parts[0]):
                    raise RULES.Left("a program puts what follows its fact")
                continue
            start = RULES.SPACE.match(text, match.end()).end()
            end = RULES.past(text, start)
        except RULES.Left as why:
            line = text.count("\n", 0, match.start()) + 1
            shown = text[match.start() : match.start() + 70].split("\n")[0]
            left.append((line, str(why), shown))
            continue
        changes += [(match.start(), match.end(), now), (end, end, ")")]
        column = start - (text.rfind("\n", 0, start) + 1)
        if start == match.end() + 1:
            under = re.compile(r"\n {%d}" % column)
            for each in under.finditer(text, start, end):
                changes.append((each.end(), each.end(), " " * by))
    out, at = [], 0
    for start, end, new in sorted(changes, key=lambda change: change[0]):
        out += [text[at:start], new]
        at = end
    return "".join([*out, text[at:]]), len(changes), left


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
        said = {"apart": RULES.apart} if rust and script is CLAIMS else {}
        text, more, lines = script.respell(text, rust, **said)
        count += more
        # The `deduce` of a rule holds its head alone.
        left += [each for each in lines if not each[-1].startswith("(deduce")]
    for word, by in (("claim", 2), ("effect", -2)):
        text = moved(text, word, by, ending == ".rs")
    text, more, lines = deduced(text, ending == ".rs")
    count += more
    left += lines
    pairs = FORMS + WRAPPED + NAMES + (WORDS if kind == "guide" else ())
    for pattern, word in pairs:
        text, more = pattern.subn(word, text)
        count += more
    for pattern, word in ARTICLES:
        text = pattern.sub(word, text)
    return text, count, left


# Texts in this repository that this script does not read and that are right as
# they are.
SETTLED = (
    "(assert (deduce:",
    '(assert", "(retract"',
    '(concept"))',
    '(assert ("))',
    "(assert {place}{value})",
    '(assert (:todo/create!")',
    "(concept ({word} :grocery/done boolean)",
    '(concept (item:1 :grocery/kind \\"fruit\\"))"),',
    "(concept (todo {:of ?t",
    "(concept {:of head :name x})",
    "(claim (:todo/summary ",
    "(claim (entity :todo/status [",
)
# A rule put together from pieces in a program: its word ends the text.
PIECES = re.compile(
    r'\((?:assert|concept|claim|effect)\s*"'
    # Its head alone, `("(assert (?t :a/b ?x)", ")")`: a fact holds no variable.
    r'|(?<=")\(assert \((?=[^"\n]*\?)[^"\n]*\)"\s*,\s*"\)'
)


def unsure(text, ending, left):
    """What is `left`, and the forms a program puts together from pieces, but
    for what is known to be right."""
    if ending == ".rs":
        for match in PIECES.finditer(text):
            line = text.count("\n", 0, match.start()) + 1
            shown = text[match.start() :].split("\n")[0][:70]
            if any(each[0] == line for each in left):
                continue
            left.append((line, "put together from pieces", shown))
    return [each for each in left if not each[-1].startswith(SETTLED)]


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
    total = doubts = 0
    for path in files(said.path):
        text = path.read_text()
        if KEEP in text:
            continue
        new, count, left = renamed(text, path.suffix, folder(path))
        left = unsure(new, path.suffix, left)
        doubts += len(left)
        for line, why, form in left:
            print(f"left {path}:{line}: {why}: {form}", file=sys.stderr)
        if new == text:
            continue
        total += count
        print(f"{path}: {count}")
        if not said.check:
            path.write_text(new)
    print(f"{total} places" + (" to rename" if said.check else " renamed"))
    if doubts:
        print(f"{doubts} left: read each one listed above", file=sys.stderr)
    return 1 if doubts or said.check and total else 0


if __name__ == "__main__":
    sys.exit(main())
