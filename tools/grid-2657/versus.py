"""versus.py <dir> <prefix> <other prefix>: the same rows of two runs side by side."""
import sys, json, glob, collections, re, os, importlib.util
here = os.path.dirname(os.path.abspath(__file__))
d, a, b = sys.argv[1:4]
sys.argv = ["reach.py", d, a]
spec = importlib.util.spec_from_file_location("reach", os.path.join(here, "reach.py")); reach = importlib.util.module_from_spec(spec); spec.loader.exec_module(reach)
late = reach.late
wrongs = {}
for p in (a, b):
    w = json.load(open(f"{d}/{p}.wrong.json")); wrongs[p] = collections.defaultdict(list)
    for k, ids in w.items():
        for i in ids: wrongs[p][i].append(k)
thrown = {}
for f in glob.glob(f"{d}/{b}.?.out"):
    for l in open(f):
        i, s = l.split("\t", 1); thrown[i] = s.count("the move is thrown away")
def wrote(steps):
    """Whether a device wrote between its move and its next sync."""
    st = [s.split(":") for s in steps.split()]
    for i, s in enumerate(st):
        if s[1] == "m":
            for t in st[i + 1:]:
                if t[0] == s[0]:
                    if t[1] == "e": return True
                    break
    return False
def unsent(o): 
    o = o.split(); return any(x[1:4] == ":e:" and x[0] + ":s" not in o[k:] for k, x in enumerate(o))
def group(i):
    g = reach.group(late[i][4], late[i][3])
    return g if g != "crosses" else "crosses, " + ("written before the push" if wrote(late[i][3]) else "nothing written before the push")
def when(i):
    """Of a row wrong: whether an edit made on 0.6 is lost, one made on 0.5, sent or not."""
    return "x"
R, A, B, T, U = (collections.Counter() for _ in range(5)); worse = []
for i in late:
    g = group(i); R[g] += 1; A[g] += i in wrongs[a]; B[g] += i in wrongs[b]; T[g] += thrown.get(i, 0) > 0
    if i in wrongs[b]: U[g] += unsent(late[i][4])
    if i in wrongs[b] and i not in wrongs[a]: worse.append(i)
print(f"| rows | | wrong: {a} | wrong: {b} | of these with an edit never sent on 0.5 | rows where a move was thrown away |\n|---|---|---|---|---|---|")
for g in sorted(R): print(f"| {g} | {R[g]:,} | {A[g]:,} | {B[g]:,} | {U[g]:,} | {T[g]:,} |")
print(f"| all | {sum(R.values()):,} | {sum(A.values()):,} | {sum(B.values()):,} | {sum(U.values()):,} | {sum(T.values()):,} |")
print("right before and wrong now:", len(worse))
for i in sorted(worse, key=lambda i: len(late[i][3]) + len(late[i][4]))[:4]: print("  ", i, late[i][4], "|", late[i][3], wrongs[b][i][:2])
print(f"wrong in {b} with no edit on 0.5 at all (an edit of 0.6 is lost):")
for p in (a, b): print("  ", p, sum(1 for i in wrongs[p] if ":e:" not in late[i][4]), collections.Counter(group(i) for i in wrongs[p] if ":e:" not in late[i][4]))
c = collections.defaultdict(list)
for i in wrongs[b]:
    if ":e:" not in late[i][4]:
        for k in wrongs[b][i]: c[k].append(i)
for k, v in sorted(c.items(), key=lambda x: -len(x[1])):
    m = min(v, key=lambda i: (len(late[i][3].split()), len(late[i][3]))); print(f"   {len(v):5} {k}\n         {m}: {late[m][3]}")
print("wrong now, everything sent on 0.5 or nothing written there, by group:", collections.Counter(group(i) for i in wrongs[b] if not unsent(late[i][4])))
s = [i for i in wrongs[b] if not unsent(late[i][4])]
for g in sorted({group(i) for i in s}):
    for i in sorted((i for i in s if group(i) == g), key=lambda i: (len((late[i][3] + late[i][4]).split()), i))[:3]: print("  ", g, "|", i, "0.5.1 [", late[i][4], "] 0.6 [", late[i][3], "]", wrongs[b][i][0])
