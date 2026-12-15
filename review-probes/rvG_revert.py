"""rvG: neutralize each fix of aee5b96bf in place so its tests can be
seen to fail. Run from the worktree root; restore with
`git checkout -- rust/dialog-notation/src`."""
import subprocess

root = 'rust/dialog-notation/src/'


def edit(path, old, new, count=1):
    p = root + path
    s = open(p).read()
    assert s.count(old) >= 1, (path, old)
    s = s.replace(old, new, count)
    open(p, 'w').write(s)


# M1: the parent's handler typing.
parent = subprocess.check_output(
    ['git', 'show', '3117f8b2e:rust/dialog-notation/src/phase/view.rs'])
open(root + 'phase/view.rs', 'wb').write(parent)

# M2: no self-held check outside a concept's closure, and no Circular.
edit('expand/closure.rs',
     'pub(crate) fn self_held(body: &[Syntax]) -> Result<(), Error> {\n',
     'pub(crate) fn self_held(body: &[Syntax]) -> Result<(), Error> {\n    if true { return Ok(()); }\n')
edit('expand/closure.rs',
     '    // Through other lists: from each binding',
     '    if true { return Ok(()); }\n    // Through other lists: from each binding')

# A list left of `=`: no rewrite, and refused as a ranked sentinel again.
edit('phase/document.rs', '&& equates_left(tree) {', '&& equates_left(tree) && false {')
edit('expand.rs', 'if matches!(&**operator, Syntax::Tuple(_)) && !equated {',
     'if matches!(&**operator, Syntax::Tuple(_)) && (true || !equated) {')

# fixes(): entity/from fixes nothing.
edit('view/shape.rs', '&& operator.as_label() == Some("entity/from")\n        && let Some(output) = operand.terms.get("is")\n        && all_fixed(output)',
     '&& operator.as_label() == Some("entity/from-disabled")\n        && let Some(output) = operand.terms.get("is")\n        && all_fixed(output)')

# Optional member through a gathering concept.
edit('view/shape.rs', 'if let Some(inner) = crate::phase::option(pattern) {\n        let held',
     'if let Some(inner) = crate::phase::option(pattern).filter(|_| false) {\n        let held')
edit('view/shape.rs', 'None => crate::phase::option(asked).is_some(),', 'None => false,')
edit('view/shape.rs', 'answered(&self.value, &bound))', 'filled(&closed(&self.value), &bound))')

# Left out by a subscription's select.
edit('apply.rs', 'match subscribed_left_out(store, subscription, env).await {',
     'match Ok::<Vec<LeftOut>, LiveError>(Vec::new()) {')
print('neutralized')
