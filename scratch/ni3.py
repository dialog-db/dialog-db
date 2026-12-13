def edit(p, pairs):
    s = open(p).read()
    for a, b in pairs:
        assert a in s, (p, a[:150])
        s = s.replace(a, b)
    open(p, 'w').write(s)

edit('rust/dialog-notation/src/check.rs', [
('crate::compile::compiled_with(tree, analyzer.policies(), analyzer.shapes())',
 'crate::compile::compiled_with(\n                    tree,\n                    analyzer.policies(),\n                    analyzer.shapes(),\n                    &analyzer.functional(),\n                )'),
])
edit('rust/dialog-notation/src/compile.rs', [
('    compiled_with(form, policies, &crate::phase::compile::Shapes::new())',
 '    compiled_with(\n        form,\n        policies,\n        &crate::phase::compile::Shapes::new(),\n        &std::collections::BTreeSet::new(),\n    )'),
('''    shapes: &crate::phase::compile::Shapes,
) -> Result<Vec<Step>, Error> {''', '''    shapes: &crate::phase::compile::Shapes,
    functional: &std::collections::BTreeSet<String>,
) -> Result<Vec<Step>, Error> {'''),
('        return crate::phase::compile::compiled_with(form, shapes);',
 '        return crate::phase::compile::compiled_with(form, shapes, functional);'),
])
edit('rust/dialog-notation/src/phase/compile.rs', [
('    compile_with(definition, &Shapes::new())',
 '    compile_with(definition, &Shapes::new(), &std::collections::BTreeSet::new())'),
('pub(crate) fn compile_with(definition: &Definition, shapes: &Shapes) -> Result<Compiled, Error> {',
 '''/// `functional` holds the relations read `(:many …)` that hold one value
/// a subject, unstarred concepts and claims of a record, by attribute:
/// what a shape's rows are told apart by
/// (`design/views/differential-subscriptions.md`, §3.1).
pub(crate) fn compile_with(
    definition: &Definition,
    shapes: &Shapes,
    functional: &std::collections::BTreeSet<String>,
) -> Result<Compiled, Error> {'''),
('    if let Some(shaped) = shaped(definition, shapes)? {',
 '    if let Some(shaped) = shaped(definition, shapes, functional)? {'),
('pub(crate) fn compiled_with(form: &Syntax, shapes: &Shapes) -> Result<Vec<Step>, Error> {',
 '''pub(crate) fn compiled_with(
    form: &Syntax,
    shapes: &Shapes,
    functional: &std::collections::BTreeSet<String>,
) -> Result<Vec<Step>, Error> {'''),
('    compile_with(&definition, shapes).map(|compiled| compiled.steps)',
 '    compile_with(&definition, shapes, functional).map(|compiled| compiled.steps)'),
('''fn shaped(
    definition: &Definition,
    shapes: &Shapes,
) -> Result<Option<crate::view::shape::Shaped>, Error> {''', '''fn shaped(
    definition: &Definition,
    shapes: &Shapes,
    functional: &std::collections::BTreeSet<String>,
) -> Result<Option<crate::view::shape::Shaped>, Error> {'''),
('''    Ok(Some(crate::view::shape::Shaped::new(
        relation, &fact.of, &value, premises,
    )?))''', '''    Ok(Some(crate::view::shape::Shaped::new(
        relation,
        &fact.of,
        &value,
        premises,
        &|relation| functional.contains(relation),
    )?))'''),
])
edit('rust/dialog-notation/src/analyze.rs', [
('''    /// Keep `tree`, the analyzed tree of a rule kept on a branch.''', '''    /// The relations a read of which holds one value a subject though the
    /// analyzed form reads it `(:many …)`: every concept and claim of a
    /// record whose name has no star, by attribute.
    pub(crate) fn functional(&self) -> std::collections::BTreeSet<String> {
        self.expander.relations.functional()
    }

    /// Keep `tree`, the analyzed tree of a rule kept on a branch.'''),
])
edit('rust/dialog-notation/src/phase/claim.rs', [
('''    /// The claims of the short name `name`, every signature.''', '''    /// The attribute of every claim whose name has no star: a relation
    /// that holds one value a subject, a concept or a claim of a record
    /// as much as an attribute (an unstarred relation elects one whole
    /// candidate a subject).
    pub fn functional(&self) -> std::collections::BTreeSet<String> {
        self.claims
            .values()
            .flatten()
            .filter(|claim| !claim.starred())
            .map(|claim| claim.the.clone())
            .collect()
    }

    /// The claims of the short name `name`, every signature.'''),
])
