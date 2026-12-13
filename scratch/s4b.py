p='rust/dialog-notation/src/phase/document.rs'
s=open(p).read()
old_doc='''/// Put `trees` through the phases, declaring into `relations`, and
/// keeping into `rules` the rules about syntax they write. Where
/// `view_plans`, each view of the agreed spelling whose head says its
/// markup alone is also laid out by queries added after the document's
/// trees ([`Phased::lowered`]), and a select of one alone asks its query.
pub(crate) fn read(
    trees: &[Syntax],
    relations: &mut Relations,
    rules: &mut Rules,
    view_plans: bool,
) -> Phased {'''
new_doc='''/// Put `trees` through the phases, declaring into `relations`, and
/// keeping into `rules` the rules about syntax they write. A view whose
/// markup repeats, or places the markup of another such view, is read as
/// the view whose head holds its markup ([`super::view`]), and kept as a
/// shape.
pub(crate) fn read(trees: &[Syntax], relations: &mut Relations, rules: &mut Rules) -> Phased {'''
assert old_doc in s
s=s.replace(old_doc,new_doc)
old='''    let (trees, held) = hold(&trees, |tree| agreed(tree, rules));
    refused.extend(held);
'''
new='''    let (mut trees, held) = hold(&trees, |tree| agreed(tree, rules));
    refused.extend(held);
    // A view kept as a shape is declared as it is read, so a view after
    // it that places its markup calls it.
    for at in 0..trees.len() {
        if refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        match super::view::shaped(&trees[at], relations) {
            Ok(Some(shaped)) => {
                if let Some(name) = super::view::relation(&shaped) {
                    relations.declare_view(name);
                }
                trees[at] = shaped;
            }
            Ok(None) => {}
            Err(refusal) => refused.push((at, refusal)),
        }
    }
'''
assert old in s
s=s.replace(old,new)
start=s.index('    // A view kept as a plan is declared before anything is asked, so a')
end=s.index('    for (at, tree) in trees.iter().enumerate() {\n        if phased.claims.contains(&at)')
s=s[:start]+s[end:]
start=s.index('    for at in viewed {')
end=s.index('    phased\n}\n',start)
s=s[:start]+s[end:]
open(p,'w').write(s)
