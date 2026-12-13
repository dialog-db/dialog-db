p = "rust/dialog-notation/src/view/shape.rs"
s = open(p).read()
def rep(a, b):
    global s
    assert a in s, a[:60]
    s = s.replace(a, b, 1)
rep("""/// on from a variable of `fixed` that `from` does not hold: another
/// part's, which is no way into this one.
fn reach(
    from: &BTreeSet<String>,
    read: &[Vec<String>],
    fixed: &BTreeMap<String, BTreeSet<usize>>,
) -> BTreeMap<String, usize> {""",
"""/// on from a variable `fixed` gives another part than `at`: that part's,
/// which is no way into this one.
fn reach(
    at: usize,
    from: &BTreeSet<String>,
    read: &[Vec<String>],
    fixed: &BTreeMap<String, BTreeSet<usize>>,
) -> BTreeMap<String, usize> {""")
rep("""                    if !fixed.contains_key(name) {""",
"""                    if fixed.get(name).is_none_or(|parts| parts.contains(&at)) {""")
rep("""    let near: Vec<BTreeMap<String, usize>> = shown
        .iter()
        .map(|from| reach(from, &read, &fixed))
        .collect();""",
"""    let near: Vec<BTreeMap<String, usize>> = shown
        .iter()
        .enumerate()
        .map(|(at, from)| {
            let mut from = from.clone();
            from.extend(keyed[at].iter().cloned());
            reach(at, &from, &read, &fixed)
        })
        .collect();""")
rep("""            reach(&from, &read, &fixed)""", """            reach(at, &from, &read, &fixed)""")
open(p, "w").write(s)
print("ok")
