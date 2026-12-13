p = "rust/dialog-notation/src/phase/view.rs"
s = open(p).read()
old = """/// A view's `head`, `(?s :rel {:html ?h})`, and its `premises`, where its"""
s = s.replace(old, """/// A view's head with its markup in it, and the premises but the markup's.
pub(crate) type Inlined = (Syntax, Vec<Syntax>);

""" + old, 1)
s = s.replace(""") -> Result<Option<(Syntax, Vec<Syntax>)>, (usize, Error)> {""", """) -> Result<Option<Inlined>, (usize, Error)> {""")
open(p, "w").write(s)

p = "rust/dialog-notation/src/phase/document.rs"
s = open(p).read()
old = """    for at in 0..trees.len() {
        if refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        match super::view::shaped(&trees[at], relations) {
            Ok(Some(shaped)) => {
                if let Some(name) = super::view::relation(&shaped) {
                    relations.declare_view(name);
                }
                trees[at] = shaped;"""
new = """    for (at, tree) in trees.iter_mut().enumerate() {
        if refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        match super::view::shaped(tree, relations) {
            Ok(Some(shaped)) => {
                if let Some(name) = super::view::relation(&shaped) {
                    relations.declare_view(name);
                }
                *tree = shaped;"""
assert old in s
s = s.replace(old, new)
open(p, "w").write(s)
print("ok")
