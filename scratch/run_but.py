import os, subprocess, sys

# Run every dialog-notation test target but the ones named on the command line.
skip = set(sys.argv[1:])
root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
tests = sorted(
    name[:-3]
    for name in os.listdir(os.path.join(root, "rust/dialog-notation/tests"))
    if name.endswith(".rs") and name[:-3] not in skip
)
args = ["cargo", "test", "-p", "dialog-notation", "-p", "dialog-repository", "--no-fail-fast", "--lib"]
for test in tests:
    args += ["--test", test]
out = subprocess.run(args, cwd=root, capture_output=True, text=True)
text = out.stdout + out.stderr
with open(os.path.join(root, "scratch/run_but.log"), "w") as log:
    log.write(text)
for line in text.splitlines():
    if (
        line.startswith("test result")
        or "FAILED" in line
        or line.startswith("error")
        or "panicked" in line
        or line.startswith("     Running")
    ):
        print(line)
