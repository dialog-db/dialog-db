import subprocess

def run(*args):
    print("$", " ".join(args))
    subprocess.run(args, check=True)

g5 = ["rust/dialog-html/src/lib.rs"]
run("git", "add", "rust", "CHANGELOG.md", "design")
run("git", "reset", "-q", "--", *g5)
# the G5 conformance test lives in conformance.rs together with G2 tests; it goes with G2's commit
msg2 = """feat(query)!: nest folds to a depth set at run time

A shape's levels nest as deep as its value: Deep<Q> in dialog-query and
DeepSubscription<Q> in dialog-repository hold any depth, so the notation
no longer caps a shape at four levels or refuses one deeper."""
run("git", "commit", "-q", "-m", msg2)
run("git", "add", *g5)
msg5 = """fix(html): stand a row at a repeat's end before the next repeat's first shown

The later-slot lookup took the sibling repeat's first row by key order;
it now takes the first row that repeat shows."""
run("git", "commit", "-q", "-m", msg5)
run("git", "log", "--oneline", "-3")
run("git", "status", "--short")
