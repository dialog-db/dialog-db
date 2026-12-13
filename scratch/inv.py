import os, re, sys
pats = sys.argv[1:] or ["Step::View", r"\bPlan\b", r"\bMarkup\b", "html/render", r"\bMaintainer\b", r"\bPatch\b",
        r"\.watch\(", r"\bRendered\b", r"view::tree", r"Places::of", r"\.once\(", r"Answer::Rendered", r"Leveled::new",
        r"\(query \(", r"Step::Subscribed", r"Subscription::leveled|\.leveled\("]
files = []
for root, _, names in os.walk("rust"):
    if "/target" in root:
        continue
    for n in names:
        if n.endswith(".rs") or n.endswith(".clj"):
            files.append(os.path.join(root, n))
texts = {f: open(f, errors="ignore").read() for f in files}
for p in pats:
    rx = re.compile(p)
    hits = [(f, len(rx.findall(t))) for f, t in texts.items() if rx.search(t)]
    hits.sort(key=lambda x: -x[1])
    print("==", p, sum(h for _, h in hits))
    for f, h in hits:
        print("   ", h, f)
