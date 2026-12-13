p = "design/views/plan.md"
s = open(p).read()
a = s.index("  - **A view is kept at most 4 levels deep: temporary slack.**")
b = s.index("one function to replace.\n", a) + len("one function to replace.\n")
s = s[:a] + """  - **A view is kept to any depth (2026-12-12).** It was kept at most 4
    levels deep, a nested fold's depth being its type. The engine now
    has `dialog_query::query::Deep`, folds nested to a depth set at run
    time, kept by `DeepSubscription` (`dialog-repository`), and
    `view::lower::nest` builds a line of any depth over it. Pinned by
    `it_nests_a_line_of_any_depth` (`tests/lower.rs`) and
    `it_keeps_a_structure_six_levels_deep_as_its_rule_means_it`
    (`tests/conformance.rs`).
""" + s[b:]
a = s.index("- **A chain is at most 4 levels deep** (`view::lower::DEPTH`)")
b = s.index("replace.\n", a) + len("replace.\n")
s = s[:a] + s[b:]
open(p, "w").write(s)

p = "CHANGELOG.md"
s = open(p).read()
anchor = "- A shape whose subject is a variable read only inside a repeat is\n"
assert anchor in s
s = s.replace(anchor, """- A shape nests to any depth. Before, a chain deeper than four levels
  was refused with `LowerError::Deep` when it was selected. Breaking:
  `LowerError::Deep`, `view::lower::DEPTH` and the fold aliases `Two`,
  `Three`, `Four` are gone, and `Nested` is `One` or `Deep`, over the
  engine's new `dialog_query::query::Deep`, folds nested to a depth set
  at run time, which `dialog_repository::DeepSubscription` keeps.
""" + anchor, 1)
open(p, "w").write(s)
print("ok")
