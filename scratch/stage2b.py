import os
here = os.path.dirname(os.path.abspath(__file__))
os.chdir(os.path.join(here, "..", "rust", "dialog-notation"))


def edit(path, old, new):
    s = open(path).read()
    assert old in s, (path, old[:80])
    s = s.replace(old, new, 1)
    open(path, "w").write(s)


P = "src/phase/compile.rs"
edit(P, '''/// Compile `definition`.
pub fn compile(definition: &Definition) -> Result<Compiled, Error> {''', '''/// Compile `definition`.
pub fn compile(definition: &Definition) -> Result<Compiled, Error> {
    compile_with(definition, &Shapes::new())
}

/// The rules whose value is structured, by their relation: what a rule
/// that reads one's value and places it in its own calls.
pub(crate) type Shapes = std::collections::BTreeMap<String, crate::view::shape::Shaped>;

/// Compile `definition`, a read of a relation of `shapes` placed whole in
/// its value a call of that rule.
pub(crate) fn compile_with(definition: &Definition, shapes: &Shapes) -> Result<Compiled, Error> {''')
edit(P, '''    if let Some(shaped) = shaped(definition)? {''', '''    if let Some(shaped) = shaped(definition, shapes)? {''')
edit(P, '''pub(crate) fn compiled(form: &Syntax) -> Result<Vec<Step>, Error> {''', '''pub(crate) fn compiled(form: &Syntax) -> Result<Vec<Step>, Error> {
    compiled_with(form, &Shapes::new())
}

/// [`compiled`], a read of a relation of `shapes` placed whole in the
/// value a call of that rule ([`compile_with`]).
pub(crate) fn compiled_with(form: &Syntax, shapes: &Shapes) -> Result<Vec<Step>, Error> {''')
edit(P, '''    compile(&definition).map(|compiled| compiled.steps)
}

/// `definition`, where it is a send as data''', '''    compile_with(&definition, shapes).map(|compiled| compiled.steps)
}

/// `definition`, where it is a send as data''')
edit(P, '''/// `definition`, where it is a rule deducing one relation whose value
/// holds a repeat and whose premises hold none, laid out as the shape
/// its value is kept by; `None` for any other definition.
fn shaped(definition: &Definition) -> Result<Option<crate::view::shape::Shaped>, Error> {
    let [fact] = definition.assert.as_slice() else {
        return Ok(None);
    };
    if definition.kind != Kind::Deduce
        || !definition.retract.is_empty()
        || !crate::view::shape::repeats(&fact.is)
        || definition''', '''/// `definition`, where it is a rule deducing one relation whose value
/// holds a repeat, or the value of a rule of `shapes` it calls, and whose
/// premises hold no repeat, laid out as the shape its value is kept by;
/// `None` for any other definition.
fn shaped(
    definition: &Definition,
    shapes: &Shapes,
) -> Result<Option<crate::view::shape::Shaped>, Error> {
    let [fact] = definition.assert.as_slice() else {
        return Ok(None);
    };
    if definition.kind != Kind::Deduce
        || !definition.retract.is_empty()
        || definition''')
edit(P, '''    Ok(Some(crate::view::shape::Shaped::new(
        relation, &fact.of, &fact.is, premises,
    )?))
}''', '''    let Some((value, premises)) = crate::view::shape::called(&fact.is, premises, shapes)? else {
        return Ok(None);
    };
    Ok(Some(crate::view::shape::Shaped::new(
        relation, &fact.of, &value, premises,
    )?))
}''')

P = "src/compile.rs"
edit(P, '''pub(crate) fn compiled(
    form: &Syntax,
    policies: &crate::view::policy::Policies,
) -> Result<Vec<Step>, Error> {
    // A primitive `deduce` or `induce`, the form the way down gives and
    // one a document may write, is compiled by the phase that compiles
    // the primitive forms.
    if matches!(form.applies(), Some("deduce" | "induce")) {
        return crate::phase::compile::compiled(form);
    }''', '''pub(crate) fn compiled(
    form: &Syntax,
    policies: &crate::view::policy::Policies,
) -> Result<Vec<Step>, Error> {
    compiled_with(form, policies, &crate::phase::compile::Shapes::new())
}

/// [`compiled`], a primitive rule that places the value of a rule of
/// `shapes` in its own a call of it.
pub(crate) fn compiled_with(
    form: &Syntax,
    policies: &crate::view::policy::Policies,
    shapes: &crate::phase::compile::Shapes,
) -> Result<Vec<Step>, Error> {
    // A primitive `deduce` or `induce`, the form the way down gives and
    // one a document may write, is compiled by the phase that compiles
    // the primitive forms.
    if matches!(form.applies(), Some("deduce" | "induce")) {
        return crate::phase::compile::compiled_with(form, shapes);
    }''')

P = "src/check.rs"
edit(P, '''    let steps = crate::compile::compiled(tree, analyzer.policies())?;''', '''    let steps = crate::compile::compiled_with(tree, analyzer.policies(), analyzer.shapes())?;''')

P = "src/view/shape.rs"
s = open(P).read()
new = open(os.path.join(here, "called.rs.txt")).read()
anchor = "/// Give out `pool` among part `at` and the parts below it: each repeat"
assert anchor in s
s = s.replace(anchor, new + anchor, 1)
open(P, "w").write(s)
print("ok")
