import subprocess

def run(*args):
    print("$", " ".join(args))
    subprocess.run(args, check=True)

run("git", "add", "rust", "CHANGELOG.md", "design")
run("git", "commit", "-q", "-m", """feat(notation): write a shape's edits in the change notation

Shaped::said writes an Edit as set, add, remove or move over a key path,
as the design note spells them, and the boards conformance test pins
every step's edits in it.""")
run("git", "log", "--oneline", "-1")
