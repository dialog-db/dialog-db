p = "rust/dialog-notation/src/view/shape.rs"
s = open(p).read()
def rep(a, b):
    global s
    assert a in s, a[:60]
    s = s.replace(a, b, 1)
rep("""/// How far each variable is from `from`, in premises: a variable of
/// `from` is 0, one a premise names beside it 1, and so on.
fn reach(from: &BTreeSet<String>, read: &[Vec<String>]) -> BTreeMap<String, usize> {""",
"""/// How far each variable is from `from`, in premises: a variable of
/// `from` is 0, one a premise names beside it 1, and so on, never going
/// on from a variable of `fixed` that `from` does not hold: another
/// part's, which is no way into this one.
fn reach(
    from: &BTreeSet<String>,
    read: &[Vec<String>],
    fixed: &BTreeMap<String, BTreeSet<usize>>,
) -> BTreeMap<String, usize> {""")
rep("""                if !far.contains_key(name) {
                    far.insert(name.clone(), step);
                    next.push(name.clone());
                }""",
"""                if !far.contains_key(name) {
                    far.insert(name.clone(), step);
                    if !fixed.contains_key(name) {
                        next.push(name.clone());
                    }
                }""")
rep("""    let near: Vec<BTreeMap<String, usize>> = shown.iter().map(|from| reach(from, &read)).collect();""",
"""    let fixed = of.clone();
    let near: Vec<BTreeMap<String, usize>> = shown
        .iter()
        .map(|from| reach(from, &read, &fixed))
        .collect();""")
rep("""            reach(&from, &read)
        })""", """            reach(&from, &read, &fixed)
        })""")
open(p, "w").write(s)
print("ok")
