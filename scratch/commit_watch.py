import subprocess

def run(*args):
    print("$", " ".join(args))
    subprocess.run(args, check=True)

run("cargo", "fmt", "--all")
run("git", "add", "rust", "CHANGELOG.md", "design")
run("git", "commit", "-q", "-m", """feat(notation)!: Live::watch keeps a select's shape

Live::watch takes the select's Subscription and gives its Leveled, the
one way a structured value is subscribed to. The plan watcher is
watch_plan until stage 5 deletes it.""")
run("git", "log", "--oneline", "-1")
