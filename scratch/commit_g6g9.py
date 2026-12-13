import subprocess

def run(*args):
    print("$", " ".join(args))
    subprocess.run(args, check=True)

run("git", "add", "rust/dialog-notation/tests/conformance.rs")
run("git", "commit", "-q", "-m", """test(notation): check the fold against an oracle of plain rules, and ties in by:

Conformance compared the fold with the select, which is answered by the
same fold. Each part's rows are now also read by a plain rule over its
line's premises and put together in the test.""")
run("git", "add", "rust", "CHANGELOG.md", "design")
run("git", "commit", "-q", "-m", """feat(notation)!: refuse a shape by its ShapeError, and what a shaped rule cannot read

A shape's refusal is Error::Shape with the variant that says why. A filter
read of a shaped rule inside one is Filtered, a self-read Recursive, two
shaped rules of one relation in one document Redefined.""")
run("git", "log", "--oneline", "-3")
run("git", "status", "--short")
