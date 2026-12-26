#!/usr/bin/env python3
"""Spell formulas and picks as #1871 has them, in what is written in the notation.

    scripts/rename-formulas.py [--check] [PATH ...]

An author writes `math-sum` for `math/sum`; a stored definition holds
`dialog/math-sum`. This rewrites text of the old spelling, so a branch that
adds more of it takes the change by a merge and a run of this. It can be run
again: what is renamed is left as it is.

It does not touch the engine's own names, which are what `"assert"` holds in
the JSON form of a premise and what a release before this one stored. In Rust
that is everything outside `dialog-notation` but the tests of a definition.

With `--check` nothing is written, and it fails where something would be.
Delete it once no open branch is left that needs it.
"""

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent

FORMULAS = """
decimal/sum decimal/difference decimal/product decimal/quotient
math/sum math/difference math/product math/quotient math/modulo math/floor
math/round math/truncate
text/concatenate text/length text/upper-case text/lower-case text/like text/from
boolean/and boolean/or boolean/not
unsigned-integer/parse signed-integer/parse float/parse
entity/derive entity/from layer/memory
tree/node tree/span tree/entry tree/block tree/value
syntax/read syntax/expand syntax/analyze
syntax/bound syntax/max-field syntax/min-field syntax/effect
collection/member collection/partition
dialog/position
""".split()
PICKS = "claim/one claim/many claim/max claim/min".split()

# What stands between two shapes and is a word in the text of a definition.
WORDS = r"=|<=|>=|<|>|starts-with|coalesce"

# Text of the notation: the short names.
SHORT = ["rust/dialog-notation"]

# Text of a stored definition: the full names.
FULL = [
    "rust/dialog-query/src/definition/tests.rs",
    "rust/dialog-query/src/definition/tests",
    "rust/dialog-query/src/definition/syntax_tests.rs",
    "rust/dialog-repository/src/repository/branch/syntax_rule_tests.rs",
    "rust/dialog-notation/tests/definition_built.rs",
]

# Files that say the engine's names, or the old ones, on purpose.
KEEP = {
    "rust/dialog-notation/tests/formula_names.rs",
    "rust/dialog-query/src/definition/tests/names.rs",
}

SUFFIXES = {".rs", ".clj", ".json", ".md", ".py", ".txt"}

NAMES = {name: name.replace("/", "-") for name in FORMULAS + PICKS}
NAMES["dialog/position"] = "position"
OLD = re.compile(
    r"(?:(?<![\w./:-])|(?<=\(:))(?:" + "|".join(sorted(NAMES, key=len, reverse=True)) + r")(?![\w/-])"
)
ENGINE = re.compile(r'"assert\\?"\]?\s*[:,]\s*\\?"$')
# A string, or what would be taken for the start of one.
STRING = re.compile(r"""'(?:[^'\\]|\\.)'|""" + r'r(#+)"(?s:.*?)"\1|r"[^"]*"|"(?:[^"\\]|\\(?s:.))*"|//[^\n]*')
WORD = re.compile(r'(?<=[\w)\]}"_?])(\s+)(' + WORDS + r')(?=\s+[-\\\w("\[{?:`\'#_])')


def renamed(text, full):
    def one(match):
        if ENGINE.search(text[max(0, match.start() - 40) : match.start()]):
            return match.group()
        return ("dialog/" if full else "") + NAMES[match.group()]

    return OLD.sub(one, text)


def words(text):
    """The words of a definition in full, in each string that holds a form."""

    def one(match):
        said = match.group()
        if said.startswith(("//", "'")) or "(" not in said:
            return said
        return WORD.sub(r"\1dialog/\2", said)

    return STRING.sub(one, text)


def within(path, places):
    return any(path == place or path.startswith(place + "/") for place in places)


def main(arguments):
    check = "--check" in arguments
    given = [argument for argument in arguments if argument != "--check"]
    changed = []
    for place in given or SHORT + FULL:
        base = ROOT / place
        for file in [base] if base.is_file() else sorted(base.rglob("*")):
            path = file.relative_to(ROOT).as_posix()
            if file.suffix not in SUFFIXES or path in KEEP or not file.is_file():
                continue
            full = within(path, FULL)
            old = file.read_text()
            new = renamed(old, full)
            if full:
                new = words(new)
            if new != old:
                changed.append(path)
                if not check:
                    file.write_text(new)
    print("\n".join(changed) or "nothing to rename")
    return 1 if check and changed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
