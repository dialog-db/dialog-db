"""Splits each agent's answer into one file per task, runs the harness of
its arm, and grades what each use expands to."""
import itertools, os, pathlib, re, subprocess, sys
# HERE holds the answers, `answers/A-1.txt` and so on. WORK names a checkout
# of the repository for each arm, with `trial.rs` copied into
# `rust/dialog-notation/tests/`: arms A and C at a commit that has the rule,
# arm B at the commit before it, which has the premise `syntax/fresh`.
HERE = pathlib.Path(__file__).parent
WORK = {"A": os.environ.get("TRIAL_NEW", "."), "B": os.environ.get("TRIAL_OLD", "."), "C": os.environ.get("TRIAL_NEW", ".")}
CASES = pathlib.Path(os.environ.get("TRIAL_CASES", "/tmp/trial-cases"))
TAG = re.compile(r"\?[A-Za-z0-9_-]+\[\d+\]")
EXPECT = {
    "T1": [("when", ["(?a :todo/overdue true)"])],
    "T2": [("when", ["(?a :todo/due $1)", "($1 :due/soon true)", "(?b :todo/due $2)", "($2 :due/soon true)"])],
    "T3": [("when", ["(?a :todo/due _)"])],
    "T4": [("when", ["($1 :person/name $2)"]), ("assert", ["($1 :app/name $2)"])],
    "T5": [("when", ["(?a :todo/tag :urgent)"])],
    "T6": [("when", ["(_ :comment/on ?a)"])],
}
def forms(text):
    out, depth, start = [], 0, None
    for i, c in enumerate(text):
        if c in "([{":
            if depth == 0: start = i
            depth += 1
        elif c in ")]}":
            depth -= 1
            if depth == 0: out.append(text[start:i + 1])
    return out
def parts(result):
    m = re.match(r"core when=\[(.*)\] unless=\[(.*)\] assert=\[(.*)\]$", result)
    return None if not m else {"when": forms(m.group(1)), "unless": forms(m.group(2)), "assert": forms(m.group(3))}
def same(got, task):
    want = dict(EXPECT[task]); want.setdefault("assert", None); want.setdefault("unless", [])
    text = " ".join(" ".join(v) for v in got.values())
    own = list(dict.fromkeys(TAG.findall(text)))
    once = [v for v in own if len(re.findall(re.escape(v) + r"(?![\w\[])", text)) == 1]
    def norm(form, names):
        for v in sorted(own, key=len, reverse=True):
            form = form.replace(v, "_" if v in once else names[v])
        return form
    many = [v for v in own if v not in once]
    slots = ["$%d" % (i + 1) for i in range(len(many))]
    for perm in itertools.permutations(slots):
        names = dict(zip(many, perm))
        ok = all(want[k] is None or sorted(norm(f, names) for f in got[k]) == sorted(want[k]) for k in want)
        if ok: return True
    return False
def grade(task, results):
    got = parts(results[0])
    if got is None: return "wrong", results[0]
    if not same(got, task): return "wrong", results[0]
    if task == "T5":
        other = results[1]
        if '(app/tagged ?a "urgent")' not in other and not other.startswith("error"):
            return "wrong", "matches a text: " + other
    return "right", ""
def split(arm):
    CASES.mkdir(parents=True, exist_ok=True)
    for old in CASES.glob("*.clj"): old.unlink()
    for f in sorted((HERE / "answers").glob(arm + "-?.txt")):
        body = re.sub(r"```\w*", "", f.read_text())
        for task, text in re.findall(r"###\s*(T\d)\s*\n(.*?)(?=###\s*T\d|\Z)", body, re.S):
            (CASES / f"{f.stem}-{task}.clj").write_text(text.strip() + "\n")
def run(arm):
    env = dict(os.environ, TRIAL_DIR=str(CASES), CARGO_INCREMENTAL="0")
    out = subprocess.run(["cargo", "test", "-q", "-p", "dialog-notation", "--test", "trial", "--", "--nocapture"],
                         cwd=WORK[arm], env=env, capture_output=True, text=True).stdout
    rows = {}
    for line in out.splitlines():
        if line.startswith("RESULT\t"):
            _, name, status, *rest = line.split("\t")
            if name.startswith(arm + "-"): rows[name] = (status, rest)
    return rows
if __name__ == "__main__":
    for arm in "ABC":
        split(arm)
        table = {}
        for name, (status, rest) in sorted(run(arm).items()):
            task = name.rsplit("-", 1)[1]
            table[name] = ("refused", rest[0]) if status == "refused" else grade(task, rest)
        for task in sorted(EXPECT):
            print(arm, task, " ".join(table.get(f"{arm}-{n}-{task}", ("absent", ""))[0][:3] for n in range(1, 9)))
        for name, (verdict, note) in sorted(table.items()):
            if verdict != "right": print(name, verdict, note[:330])
