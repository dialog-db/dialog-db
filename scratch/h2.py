def edit(p, pairs):
    s = open(p).read()
    for a, b in pairs:
        assert a in s, (p, a[:120])
        s = s.replace(a, b, 1)
    open(p, 'w').write(s)

edit('rust/dialog-notation/src/analyze.rs', [
('''    /// select of one is kept by.
    shapes: std::collections::BTreeMap<String, crate::view::shape::Shaped>,
}''', '''    /// select of one is kept by.
    shapes: std::collections::BTreeMap<String, crate::view::shape::Shaped>,
    /// The analyzed trees of the rules kept on a branch, which read what
    /// is stored of each relation they name: a relation one of them
    /// reads or writes is never kept as a shape after, which stores
    /// nothing.
    stored: Vec<crate::syntax::Syntax>,
}'''),
('''            shapes: std::collections::BTreeMap::new(),
        })''', '''            shapes: std::collections::BTreeMap::new(),
            stored: Vec::new(),
        })'''),
('''    /// Keep no shape of `relation`.''', '''    /// Keep `tree`, the analyzed tree of a rule kept on a branch.
    pub(crate) fn keep_stored(&mut self, tree: &crate::syntax::Syntax) {
        self.stored.push(tree.clone());
    }

    /// The first rule kept on a branch that reads or writes `relation`.
    pub(crate) fn stored_reading(&self, shaped: &crate::view::shape::Shaped) -> bool {
        let only = std::collections::BTreeMap::from([(shaped.name.clone(), shaped.clone())]);
        self.stored
            .iter()
            .any(|tree| crate::view::shape::reads(tree, &only).is_some())
    }

    /// Keep no shape of `relation`.'''),
])

edit('rust/dialog-notation/src/view/shape.rs', [
('''    /// A second rule of one document that keeps a relation as a shape.''', '''    /// A relation that a rule kept on a branch reads or writes, as
    /// stored, kept as a shape after it: nothing of a shape is stored,
    /// so that rule would read nothing.
    #[error(
        "{relation} is read or written as stored by a rule an earlier document kept on the \\
         branch, and a value kept as a shape is not stored, so that rule would read nothing: \\
         keep {relation} as a shape before a rule reads it, or retract that rule first"
    )]
    Stored {
        /// The relation.
        relation: String,
    },
    /// A second rule of one document that keeps a relation as a shape.'''),
('''            | ShapeError::Unrooted(_)
            | ShapeError::Redefined { .. }) => other,''', '''            | ShapeError::Unrooted(_)
            | ShapeError::Stored { .. }
            | ShapeError::Redefined { .. }) => other,'''),
])

edit('rust/dialog-notation/src/check.rs', [
('''    let mut steps = Vec::new();
    let mut forms = Vec::new();
    let mut analyzed = Vec::new();
    let mut failed: BTreeSet<usize> = BTreeSet::new();
    for (tree, origin) in analysis.analyzed.iter().zip(&analysis.origin) {
        let tree = described(tree, &checked.written, *origin);
        let compiled = compiled_under(&tree, &mut trial);''', '''    let mut steps = Vec::new();
    let mut forms = Vec::new();
    let mut analyzed = Vec::new();
    let mut failed: BTreeSet<usize> = BTreeSet::new();
    let described_trees: Vec<Syntax> = analysis
        .analyzed
        .iter()
        .zip(&analysis.origin)
        .map(|(tree, origin)| described(tree, &checked.written, *origin))
        .collect();
    let prior = foresee(described_trees.iter(), &mut trial);
    for (tree, origin) in described_trees.into_iter().zip(&analysis.origin) {
        let compiled = compiled_under(&tree, &mut trial, &prior);'''),
('''    if checked.refusals().next().is_none() {
        checked.analyzed = analyzed;
        checked.steps = steps;''', '''    if checked.refusals().next().is_none() {
        for (step, origin) in steps.iter().zip(&forms) {
            if matches!(step, Step::Deduce(_) | Step::Induce(_))
                && let Some(at) = analysis.origin.iter().position(|at| at == origin)
            {
                trial.keep_stored(&analyzed[at]);
            }
        }
        checked.analyzed = analyzed;
        checked.steps = steps;'''),
('''/// The steps `tree` compiles to under `analyzer`. A select of a shaped
/// rule's value is its subscription, and any other read or write of one
/// is refused: nothing of a shaped rule is stored for it to read. A
/// shaped rule is kept by `analyzer`, for the selects after it.
fn compiled_under(tree: &Syntax, analyzer: &mut Analyzer) -> Result<Vec<Step>, Error> {''', '''/// Keep under `analyzer` every shape the forms `trees` of one document
/// define, before any of them is compiled, so that what a form means
/// does not hang on where it is written: a select or a rule written
/// before the rule kept as a shape reads that shape, as one after it
/// does. Answers the shapes kept before, which a rule of the document
/// supersedes where it differs.
fn foresee<'t>(
    trees: impl Iterator<Item = &'t Syntax> + Clone,
    analyzer: &mut Analyzer,
) -> std::collections::BTreeMap<String, crate::view::shape::Shaped> {
    let prior = analyzer.shapes().clone();
    // A shape that calls another is laid out once that one is kept, so
    // the forms are passed over until no pass keeps another.
    let mut defined: BTreeSet<String> = BTreeSet::new();
    loop {
        let before = defined.len();
        for tree in trees.clone() {
            let Ok(steps) = crate::compile::compiled_with(tree, analyzer.policies(), analyzer.shapes())
            else {
                continue;
            };
            for step in steps {
                if let Step::Shaped(shaped) = step
                    && defined.insert(shaped.name.clone())
                    && !analyzer.stored_reading(&shaped)
                {
                    analyzer.keep_shape(&shaped);
                }
            }
        }
        if defined.len() == before {
            return prior;
        }
    }
}

/// The steps `tree` compiles to under `analyzer`. A select of a shaped
/// rule's value is its subscription, and any other read or write of one
/// is refused: nothing of a shaped rule is stored for it to read. A
/// shaped rule is kept by `analyzer`, for the selects after it; one of
/// a relation a rule kept on the branch reads or writes as stored is
/// refused ([`ShapeError::Stored`](crate::view::shape::ShapeError)).
/// `prior` holds the shapes kept before the document began, which a
/// rule of it supersedes where it differs.
fn compiled_under(
    tree: &Syntax,
    analyzer: &mut Analyzer,
    prior: &std::collections::BTreeMap<String, crate::view::shape::Shaped>,
) -> Result<Vec<Step>, Error> {'''),
('''        if let Some(kept) = analyzer.shapes().get(&shaped.name)
            && !kept.same_rule(shaped)
        {''', '''        if analyzer.stored_reading(shaped) {
            return Err(crate::view::shape::ShapeError::Stored {
                relation: shaped.name.clone(),
            }
            .into());
        }
        if let Some(kept) = prior.get(&shaped.name)
            && !kept.same_rule(shaped)
        {'''),
('''    let failed = checked.declare(&trees, analyzer, &refused);
    refused.extend(failed);
    let mut compiled: Vec<(usize, Syntax, Vec<Step>)> = Vec::new();
    for (tree, origin) in analysis.analyzed.iter().zip(&analysis.origin) {
        if refused.contains(origin) {
            continue;
        }
        let tree = described(tree, &checked.written, *origin);
        // The analyzer refused what no rule may write, so the tree is
        // compiled as `check` compiles it, and a refusal is said alike.
        match compiled_under(&tree, analyzer) {''', '''    let failed = checked.declare(&trees, analyzer, &refused);
    refused.extend(failed);
    let mut compiled: Vec<(usize, Syntax, Vec<Step>)> = Vec::new();
    let described_trees: Vec<(Syntax, usize)> = analysis
        .analyzed
        .iter()
        .zip(&analysis.origin)
        .filter(|(_, origin)| !refused.contains(origin))
        .map(|(tree, origin)| (described(tree, &checked.written, *origin), *origin))
        .collect();
    let prior = foresee(described_trees.iter().map(|(tree, _)| tree), analyzer);
    for (tree, origin) in described_trees {
        let origin = &origin;
        // The analyzer refused what no rule may write, so the tree is
        // compiled as `check` compiles it, and a refusal is said alike.
        match compiled_under(&tree, analyzer, &prior) {'''),
('''    // A shaped rule of a form refused is not kept for the selects after;
    // one of a form kept is, though a refused form named its relation too.
    for (origin, _, steps) in &compiled {
        if refused.contains(origin) {
            for step in steps {
                if let Step::Shaped(shaped) = step {
                    analyzer.forget_shape(&shaped.name);
                }
            }
        }
    }''', '''    // A shaped rule of a form refused is not kept for the selects after;
    // one of a form kept is, though a refused form named its relation too.
    for (origin, _, steps) in &compiled {
        if refused.contains(origin) {
            for step in steps {
                if let Step::Shaped(shaped) = step {
                    match prior.get(&shaped.name) {
                        Some(kept) => analyzer.keep_shape(kept),
                        None => analyzer.forget_shape(&shaped.name),
                    }
                }
            }
        }
    }
    for (origin, tree, steps) in &compiled {
        if !refused.contains(origin)
            && steps
                .iter()
                .any(|step| matches!(step, Step::Deduce(_) | Step::Induce(_)))
        {
            analyzer.keep_stored(tree);
        }
    }'''),
])
