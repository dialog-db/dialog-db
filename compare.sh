# Compare the identities of the gathered bodies on both commits.
in=${1:-/home/user/bodies.hex}; out=/home/user/tools/out
for d in pr base; do /home/user/target-$d/release/zz_corpus < $in > $out/corpus-$d.tsv & done; wait
python3 - <<'PY'
import collections
def read(d): return dict((l.split("\t")[0], l.rstrip("\n").split("\t")[1:]) for l in open(f"/home/user/tools/out/corpus-{d}.tsv"))
pr, base = read("pr"), read("base")
print(len(pr), "bodies;", sum(v[0]=="unread" for v in pr.values()), "unread here,", sum(v[0]=="unread" for v in base.values()), "unread on integration")
to, back = collections.defaultdict(set), collections.defaultdict(set)
for b in pr: to[base[b][0]].add(pr[b][0]); back[pr[b][0]].add(base[b][0])
print(len(to), "identities on integration,", len(back), "here; split", sum(len(v)>1 for v in to.values()), "merged", sum(len(v)>1 for v in back.values()))
moved = {base[b][0]: b for b in pr if pr[b][0] != base[b][0]}
print(len(moved), "moved")
with open("/home/user/tools/out/moved.txt","w") as f:
    for i, b in sorted(moved.items()): f.write(f"{i}\t{pr[b][0]}\t{pr[b][1]}\n")
PY
