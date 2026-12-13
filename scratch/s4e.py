p='rust/dialog-notation/src/phase/view.rs'
s=open(p).read()
s=s.replace('''    let path = vec![Segment::Item(from + at)];
    let lowered = events(markup).map_err(|error| (path.clone(), error))?;
    commands(&lowered, relations).map_err(|error| (path, error))?;
''','''    let lowered = events(markup).map_err(|error| (vec![Segment::Item(from + at)], error))?;
''')
s=s.replace('''/// Every event `markup` binds posts a command of `relations`, with every
/// field of it and no other.
fn commands(markup: &Syntax, relations: &Relations) -> Result<(), Error> {
    let node''','''/// Whether every event the markup of `tree`, a view [`shaped`], binds
/// posts a command of `relations`, with every field of it and no other:
/// asked once the document's commands are declared.
pub(crate) fn commands(tree: &Syntax, relations: &Relations) -> Result<(), Refusal> {
    let at = |error| (vec![Segment::Item(0)], error);
    let Some((_, _, value)) = tree
        .operand()
        .and_then(|operand| operand.items.first())
        .and_then(fact_parts)
    else {
        return Ok(());
    };
    let Syntax::Map(entries) = &value else {
        return Ok(());
    };
    match entries.iter().find(|(key, _)| member(key) == Some("html")) {
        Some((_, markup)) => posted(markup, relations).map_err(at),
        None => Ok(()),
    }
}

/// Every event `markup` binds posts a command of `relations`, with every
/// field of it and no other.
fn posted(markup: &Syntax, relations: &Relations) -> Result<(), Error> {
    let node''')
open(p,'w').write(s)
p='rust/dialog-notation/src/phase/document.rs'
s=open(p).read()
s=s.replace('''    // A view kept as a shape is declared as it is read, so a view after
    // it that places its markup calls it.
    for at in 0..trees.len() {''','''    // A view kept as a shape is declared as it is read, so a view after
    // it that places its markup calls it.
    let mut kept = Vec::new();
    for at in 0..trees.len() {''')
s=s.replace('''                trees[at] = shaped;
            }''','''                trees[at] = shaped;
                kept.push(at);
            }''')
s=s.replace('''    for (at, refusal) in declare_with(&trees, relations, rules) {
        phased.refuse(at, &written[at], refusal);
    }
''','''    for (at, refusal) in declare_with(&trees, relations, rules) {
        phased.refuse(at, &written[at], refusal);
    }
    // Its handlers post commands the document declares.
    for at in kept {
        if phased.refused.contains_key(&at) {
            continue;
        }
        if let Err(refusal) = super::view::commands(&trees[at], relations) {
            phased.refuse(at, &written[at], refusal);
        }
    }
''')
open(p,'w').write(s)
