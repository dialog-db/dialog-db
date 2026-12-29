"""For each rule of out/moved.txt: a renaming of its variables, not the plain
one, that leaves the rule what it is (premises, heads, sets and the sides of an
equality in no order). Found by backtracking over occurrences; a rule with none
moved for no reason of symmetry."""
import hashlib, itertools, json

def names(it, out):
    if isinstance(it, dict):
        if set(it) == {"?"}:
            if "name" in it["?"]: out.add(it["?"]["name"])
        else:
            for v in it.values(): names(v, out)
    elif isinstance(it, list):
        for v in it: names(v, out)
    return out

def said(it, to, key=None):
    """`it` as text, its unordered lists sorted, each variable as `to` says."""
    if isinstance(it, dict):
        if set(it) == {"?"} and "name" in it["?"]:
            held = dict(it["?"]); held["name"] = to(held["name"])
            return "?" + json.dumps(held, sort_keys=True)
        if it.get("assert") == "==" and set(it.get("where", {})) == {"this", "is"}:
            return "==" + str(sorted(said(v, to) for v in it["where"].values()))
        return "{" + ",".join(f"{k}:{said(v, to, k)}" for k, v in sorted(it.items())) + "}"
    if isinstance(it, list):
        held = [said(v, to) for v in it]
        return str(held if key == "tuple" or key == "list" else sorted(held))
    # 1 and 1.0 are one number, so one identity.
    if isinstance(it, float) and it.is_integer(): it = int(it)
    return json.dumps(it)

def refined(rule, variables, colour):
    """`colour` told further apart by what each variable stands beside."""
    while True:
        seen = {v: said(rule, lambda n, v=v: ("*" if n == v else "") + colour.get(n, n)) for v in variables}
        fresh = {v: hashlib.sha1((colour[v] + seen[v]).encode()).hexdigest() for v in variables}
        if len(set(fresh.values())) == len(set(colour.values())): return colour
        colour = fresh

def renaming(rule, variables, one, other, plain):
    """A renaming that takes each variable to one of its colour, from `one` to
    `other`, and leaves the rule what it is."""
    if sorted(one.values()) != sorted(other.values()): return None
    at = {}
    for v in variables: at.setdefault(one[v], []).append(v)
    tied = [vs for vs in at.values() if len(vs) > 1]
    if not tied:
        back = {c: v for v, c in other.items()}
        to = {v: back[one[v]] for v in variables}
        return to if said(rule, lambda n: to.get(n, n)) == plain else None
    first = tied[0][0]
    mark = lambda colour, v: refined(rule, variables, {**colour, v: f"{colour[v]}!{len(set(colour.values()))}"})
    for image in [v for v in variables if other[v] == one[first]]:
        found = renaming(rule, variables, mark(one, first), mark(other, image), plain)
        if found: return found
    return None

def symmetry(rule):
    variables = sorted(names(rule, set()) - {"this"})
    plain = said(rule, lambda n: n)
    colour = refined(rule, variables, {v: "" for v in variables})
    for one, other in itertools.combinations(variables, 2):
        if colour[one] != colour[other]: continue
        found = renaming(rule, variables,
            refined(rule, variables, {**colour, one: colour[one] + "!first"}),
            refined(rule, variables, {**colour, other: colour[other] + "!first"}), plain)
        if found: return {a: b for a, b in found.items() if a != b}
    return None

for line in open("/home/user/tools/out/moved.txt"):
    was, now, text = line.rstrip("\n").split("\t")
    print(was[:14], now[:14], len(names(json.loads(text), set())), "variables", str(symmetry(json.loads(text)))[:110])
