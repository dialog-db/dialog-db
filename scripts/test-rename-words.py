#!/usr/bin/env python3
"""Tests of `rename-words.py`: `python3 scripts/test-rename-words.py`."""

import importlib.util
import pathlib
import sys
import unittest

sys.dont_write_bytecode = True
SCRIPT = pathlib.Path(__file__).resolve().parent / "rename-words.py"
spec = importlib.util.spec_from_file_location("rename_words", SCRIPT)
words = importlib.util.module_from_spec(spec)
spec.loader.exec_module(words)

# Each text of before, and what it is now.
CHANGED = [
    (
        "(effect (_ :todo/drop! {:todo ?t}) (retract (?t :todo/title ?x)))",
        "(rule (_ :todo/drop! {:todo ?t}) (retract (?t :todo/title ?x)))",
    ),
    (
        "(claim :todo/title :the app.todo/title :as text)",
        "(concept :todo/title :the app.todo/title :as text)",
    ),
    (
        "(claim (:todo/title text) :app.todo/title)",
        "(concept :todo/title :the app.todo/title :as text)",
    ),
    (
        "(claim :todo/tag* :the :app.todo/tag :as text)",
        "(concept :todo/tag :the app.todo/tag :as text)",
    ),
    # The older `concept` goes before a claim takes the word.
    (
        "(concept (?t :todo/open ?x) (?t :todo/title ?x)) (claim :todo/open :the a.b/c :as text)",
        "(rule (deduce (?t :todo/open ?x)) (?t :todo/title ?x)) (concept :todo/open :the a.b/c :as text)",
    ),
    # A macro's template, and the names of what a macro gives.
    (
        "(assert (?f :syntax-claim* `(claim ?n :the ?a :as text)))",
        "(assert (?f :syntax-concept* `(concept ?n :the ?a :as text)))",
    ),
    ("dialog.syntax/claim dialog.claim/value", "dialog.syntax/concept dialog.concept/value"),
    # What stands under the first part moves with it.
    (
        "(claim :a/b\n       :the x.a/b\n       :as text)",
        "(concept :a/b\n         :the x.a/b\n         :as text)",
    ),
    (
        "(effect (_ :a/b!)\n        (assert (_ :a/c 1)))",
        "(rule (_ :a/b!)\n      (assert (_ :a/c 1)))",
    ),
    ("`(effect COMMAND condition…)`", "`(rule COMMAND condition…)`"),
    (
        "(assert (?i :a/b true)\n  (?i :a/c 1))",
        "(rule (deduce (?i :a/b true))\n  (?i :a/c 1))",
    ),
    (
        "(assert (?i :a/b {:c ?c\n                  :d ?d}) @name :a/n (?i :a/c ?c) (?i :a/d ?d))",
        "(rule (deduce (?i :a/b {:c ?c\n                        :d ?d})) @name :a/n (?i :a/c ?c) (?i :a/d ?d))",
    ),
    (
        "(assert (?f :syntax-expansion* `(assert ?head ... ?rest))\n  (?f :syntax-form `(a/b ?head ... ?rest)))",
        "(rule (deduce (?f :syntax-expansion* `(rule (deduce ?head) ... ?rest)))\n"
        "  (?f :syntax-form `(a/b ?head ... ?rest)))",
    ),
    (
        '(assert (?i :a/b "say \\"(\\" (") (?i :a/c 1))',
        '(rule (deduce (?i :a/b "say \\"(\\" (")) (?i :a/c 1))',
    ),
    ("`(assert HEAD premise…)`", "`(rule (deduce HEAD) premise…)`"),
    (
        "(claim :syntax-origin* :the dialog.syntax/origin :as any)",
        "(concept :syntax-origin* :the dialog.syntax/origin :as any)",
    ),
    ("an `(effect …)` fires", "a `(rule …)` fires"),
]

# What only looks like an older word.
KEPT = [
    "(claim it first), (effect of this)",
    "(assert (g:1 :a/b 1)) (assert (g:1 :a/c 2) @name :a/n) (assert …)",
    '(assert (g:1 :a/b "a \\" (b) c)")) (assert (g:1 :a/c 2))',
    "(?m = `(assert ... ?a))",
    "(?def :syntax `(concept ... _))",
    "claim-one claim-many claim-max claim-min",
    "Each claim has an effect.",
    "dialog.concept/transient",
    # Dialog's own relation has the one name it is declared by.
    "(concept :syntax-error* :the dialog.syntax/error :as any)",
]


class RenameWords(unittest.TestCase):
    def renamed(self, text, ending=".clj", kind=""):
        return words.renamed(text, ending, kind)[0]

    def test_it_renames_each_form(self):
        for before, now in CHANGED:
            with self.subTest(before):
                self.assertEqual(self.renamed(before), now)

    def test_it_changes_nothing_the_second_time(self):
        for before, now in CHANGED:
            with self.subTest(before):
                self.assertEqual(words.renamed(now, ".clj"), (now, 0, []))

    def test_it_leaves_what_only_looks_like_an_older_word(self):
        for text in KEPT:
            with self.subTest(text):
                self.assertEqual(self.renamed(text), text)

    def test_it_lists_a_claim_it_cannot_read(self):
        text = "(claim (:todo/title text) @name 1)"
        new, count, left = words.renamed(text, ".clj")
        self.assertEqual((new, count, len(left)), (text, 0, 1))

    def test_it_lists_a_rule_a_program_puts_together(self):
        for text in [
            'let rule = ("(assert (?t :a/b ?x)", ")");',
            'format!("(assert (?t :a/b ?x){premises})")',
            'format!("(assert (?t :a/b [{shown}) (?t :a/c ?x))")',
            'concat!("(assert ", HEAD, " (?t :a/c ?x))")',
            'text.starts_with("(assert (:a/b!") && other("Water plants")',
            'text.starts_with("(claim (:a/b") && other("Water) plants :a/b)")',
        ]:
            with self.subTest(text):
                new, count, left = words.renamed(text, ".rs")
                self.assertEqual((new, count), (text, 0))
                self.assertEqual(len(words.unsure(new, ".rs", left)), 1)

    def test_a_form_ends_where_the_text_it_is_in_does(self):
        text = 'text.starts_with("(deduce (:a/b!") && other("Water plants")'
        self.assertEqual(self.renamed(text, ".rs"), text)

    def test_it_reads_a_string_of_a_program(self):
        for ending in (".rs", ".json"):
            self.assertEqual(
                self.renamed(r'"(claim (:a/b text) :x.a/b)\n(effect (?t :a/b ?x))"', ending),
                r'"(concept :a/b :the x.a/b :as text)\n(rule (?t :a/b ?x))"',
            )

    def test_a_word_alone_is_renamed_in_the_guide_only(self):
        self.assertEqual(self.renamed("An `effect`.", ".md", "guide"), "A `rule`.")
        self.assertEqual(self.renamed("An `effect`.", ".md"), "An `effect`.")

    def test_a_dated_paragraph_of_a_design_note_stays(self):
        old = "On 2026-12-01: `(effect (?t :a/b ?x))`"
        text = f"{old}\n\n`(effect (?t :a/b ?x))`"
        self.assertEqual(
            self.renamed(text, ".md", "design"), f"{old}\n\n`(rule (?t :a/b ?x))`"
        )


if __name__ == "__main__":
    unittest.main()
