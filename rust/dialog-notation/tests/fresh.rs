//! A tree the analyzer made in another process, compiled in this one:
//! nothing in it is a hash, so it compiles wherever it is given.

#![cfg(not(target_arch = "wasm32"))]

use anyhow::Result;
use dialog_notation::{Parameters, Step, Syntax, compile, parse};

/// A rule that derives `list/label`, as an analyzer of an earlier release
/// wrote it and an embedder may hold it,
/// built here by hand as that embedder would rebuild it:
/// compiled in a process that analyzed nothing, it derives.
#[test]
fn it_compiles_an_analyzed_tree_it_did_not_analyze() -> Result<()> {
    let head = Syntax::Application(
        Box::new(Syntax::Reference("dialog.n.c/list/label".into())),
        Parameters {
            items: vec![Syntax::Variable("l".into())],
            terms: [("is".to_string(), Syntax::Variable("n".into()))].into(),
        },
    );
    // The primitive read of `xyz.list/name` by its parameter name, built
    // as the head is: no document writes this tree, an analyzer does.
    let keyword = |name: &str| -> Result<Syntax> { Ok(parse(&format!(":{name}"))?.remove(0)) };
    let applied = |head: Syntax, items: Vec<Syntax>, terms: Vec<(&str, Syntax)>| {
        Syntax::Application(
            Box::new(head),
            Parameters {
                items,
                terms: terms
                    .into_iter()
                    .map(|(name, term)| (name.to_string(), term))
                    .collect(),
            },
        )
    };
    let text = applied(keyword("text")?, vec![Syntax::Variable("n".into())], vec![]);
    let premise = applied(
        Syntax::Reference("xyz.list".into()),
        vec![Syntax::Variable("l".into())],
        vec![("name", applied(keyword("one")?, vec![text], vec![]))],
    );
    let rule = Syntax::Application(
        Box::new(Syntax::Reference("rule".into())),
        Parameters {
            items: vec![head, premise],
            terms: Default::default(),
        },
    );
    let steps = compile(&rule)?;
    assert!(matches!(steps.as_slice(), [Step::Deduce(_)]), "{steps:?}");
    Ok(())
}
