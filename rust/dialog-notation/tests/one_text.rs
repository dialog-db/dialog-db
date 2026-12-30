//! One rule text is one stored rule, whatever rules the program that submits
//! it knows (#2415): a rule that reads what another rule builds is stored as
//! it is by a program that never saw that other one.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Result, bail};
use dialog_corpus::Selector;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step};
use futures_util::TryStreamExt as _;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

mod support {
    pub mod session;
}
use support::session::Notebook;

const CLAIMS: &str = "(concept :list/name :the app.list/name :as text)
    (concept :item/list :the app.item/list :as entity)
    (concept :item/title :the app.item/title :as text)
    (concept :list/shape :the app.list/shape :as any)
    (concept :list/read :the app.list/read :as any)
    (concept :list/over :the app.list/over :as any)
    (concept :list/copy :the app.list/copy :as any)";

/// What a rule builds of the titles `?t` of a list named `?n`.
const BUILT: [&str; 8] = [
    "{:r [... (distinct ?t)]}",
    "{:r (distinct ?t)}",
    "{:r (count ?t)}",
    "{:n ?n :r [... (distinct {:t ?t})]}",
    "{:r [... (distinct {:title ?t :of ?i})]}",
    "[... (distinct ?t)]",
    "{:html [:ul ... (distinct [:li ?t])]}",
    "{:r ?n}",
];

/// What another builds of it, `?v`, beside the name `?m`.
const READ: [&str; 11] = [
    "?v",
    "{:got ?v}",
    "{:m ?m :got ?v}",
    "{:got {:in ?v}}",
    "[?v]",
    "{:got [... (distinct ?v)]}",
    "{:got (distinct ?v)}",
    "{:got (count ?v)}",
    "{:m ?m :got [... (distinct {:in ?v})]}",
    "{:html [:p ?v]}",
    "{:html [:p ?m]}",
];

fn building(value: &str) -> String {
    format!(
        "(rule (deduce (?l :list/shape {value}))
           (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))"
    )
}

/// A program that knows the concepts and `known`.
fn program(known: &[&str]) -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    for known in [CLAIMS].iter().chain(known) {
        let told = check(&analyzer, known);
        if let Some(refused) = told.refusals().next() {
            bail!("{known}: {}", refused.message);
        }
        analyzer.applied(&told);
    }
    Ok(analyzer)
}

/// The rules `analyzer` stores `text` as, or why it refuses it.
fn stored(analyzer: &Analyzer, text: &str) -> Result<Result<BTreeSet<String>, String>> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        return Ok(Err(refused.message.clone()));
    }
    let mut rules = BTreeSet::new();
    for step in checked.steps() {
        match step {
            Step::Shaped(shaped) => {
                rules.extend(shaped.stored.iter().map(|rule| rule.this().to_string()));
            }
            Step::Deduce(rule) => {
                rules.insert(rule.this().to_string());
            }
            Step::Induce(rule) => {
                rules.insert(rule.this().to_string());
            }
            other => bail!("{text}: {other:?}"),
        }
    }
    Ok(Ok(rules))
}

#[dialog_common::test]
fn it_stores_a_text_as_one_rule_whatever_the_program_knows() -> Result<()> {
    let over = "(rule (deduce (?l :list/over {:of ?v})) (?l :list/read ?v))";
    let bare = program(&[])?;
    let over_alone = stored(&bare, over)?;
    let mut apart = Vec::new();
    let mut accepted = 0;
    // A program that knows none of the rules says one thing of a text.
    let mut alone = BTreeMap::new();
    for built in BUILT {
        let first = building(built);
        let knows = program(&[&first])?;
        for read in READ {
            for part in ["?v", "{:r ?v}"] {
                let texts = [
                    format!(
                        "(rule (deduce (?l :list/read {read})) (?l :list/name ?m) \
                         (?l :list/shape {part}))"
                    ),
                    format!(
                        "(rule (assert (?l :list/copy {read})) (?l :list/name ?m) \
                         (?l :list/shape {part}))"
                    ),
                ];
                for text in &texts {
                    if !alone.contains_key(text) {
                        alone.insert(text.clone(), stored(&bare, text)?);
                    }
                    let beside = stored(&knows, text)?;
                    // A page that would draw a whole record or a set as text is
                    // refused by a program that sees it would: none is stored.
                    let page = beside.is_err() && read.starts_with("{:html");
                    match (&alone[text], &beside) {
                        (Ok(alone), Ok(beside)) if alone == beside => accepted += 1,
                        (Ok(_), Err(_)) if page => (),
                        (Err(_), Err(_)) => (),
                        (alone, _) => {
                            apart.push(format!("{text}\n  over {built}: {beside:?}, {alone:?}"));
                        }
                    }
                }
                // One that reads this one in turn.
                if stored(&knows, &texts[0])?.is_ok() {
                    let known = program(&[&first, &texts[0]])?;
                    if stored(&known, over)? != over_alone {
                        apart.push(format!("{over}\n  over {}\n  over {built}", texts[0]));
                    }
                }
            }
        }
    }
    assert!(accepted > 200, "{accepted}");
    assert!(apart.is_empty(), "{}:\n{}", apart.len(), apart.join("\n"));
    Ok(())
}

/// A rule that builds a list beside a form, and one that reads the form: where
/// it builds a list or a page itself, one that names a part of the form, and
/// where it holds the form as it is.
#[dialog_common::test]
fn it_stores_a_read_of_a_form_as_one_rule() -> Result<()> {
    let first = "(rule (deduce (?l :list/shape {:r [... (distinct ?t)] :f `(app/a ?n)}))
        (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))";
    let (bare, knows) = (program(&[])?, program(&[first])?);
    for (read, form) in [
        ("{:all [... (distinct ?x)]}", "{:f `(app/a ?x)}"),
        ("{:all (count ?x)}", "{:f `(app/a ?x)}"),
        ("{:html [:p ?x]}", "{:f `(app/a ?x)}"),
        ("{:got ?x}", "{:f `(app/a ?x)}"),
        ("{:all [... (distinct ?x)]}", "{:f ?x}"),
        ("{:got ?x}", "{:f ?x}"),
    ] {
        let text = format!(
            "(rule (deduce (?l :list/read {read})) (?l :list/name _) (?l :list/shape {form}))"
        );
        let alone = stored(&bare, &text)?;
        assert!(alone.is_ok(), "{text}: {alone:?}");
        assert_eq!(stored(&knows, &text)?, alone, "{text}");
    }
    Ok(())
}

/// A rule that concludes of `_`, no entity, is refused by both programs.
#[dialog_common::test]
fn it_refuses_a_rule_of_no_entity_whatever_the_program_knows() -> Result<()> {
    let text = "(rule (deduce (_ :list/read {:got ?v})) (l:1 :list/shape ?v))";
    let first = building(BUILT[0]);
    let mut said = Vec::new();
    for known in [&[][..], &[&*first]] {
        let checked = check(&program(known)?, text);
        let refused: Vec<_> = checked.refusals().collect();
        assert_eq!(refused.len(), 1, "{known:?}: {refused:?}");
        said.push(refused[0].message.clone());
    }
    assert_eq!(said[0], said[1]);
    Ok(())
}

/// Every rule stored.
async fn rules<E: dialog_notation::apply::Writer>(
    notebook: &Notebook<E>,
) -> Result<BTreeSet<String>> {
    let sources = Selector::new().the("dialog.rule/source".parse()?);
    let claims = notebook.branch.claims().select(sources);
    let found = claims.perform(&notebook.operator).await?;
    let found: Vec<_> = found.try_collect().await?;
    let mut rules = BTreeSet::new();
    for fact in found {
        rules.insert(fact.to_owned()?.of.to_string());
    }
    Ok(rules)
}

/// A program started again, which knows the concepts alone, stores no second
/// rule of the text, and to uninstall the one takes its answer away.
#[dialog_common::test]
async fn it_stores_no_second_rule_from_a_program_started_again() -> Result<()> {
    let text = "(rule (deduce (?l :list/read {:got ?v})) (?l :list/name _) (?l :list/shape ?v))";
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(&building(BUILT[0])).await?;
    let before = rules(&notebook).await?;
    notebook.submit(text).await?;
    let after = rules(&notebook).await?;
    let own: Vec<_> = after.difference(&before).collect();
    assert_eq!(own.len(), 1, "{own:?}");
    notebook
        .submit("(assert (l:1 :list/name \"Corner\")) (assert (i:1 :item/list l:1 :item/title \"Milk\"))")
        .await?;

    notebook.reopen(&[CLAIMS])?;
    notebook.submit(text).await?;
    assert_eq!(rules(&notebook).await?, after);
    let select = "(select (l:1 :list/read ?v))";
    assert_eq!(notebook.submit(select).await?.0.len(), 1);
    notebook.submit(&format!("(uninstall {})", own[0])).await?;
    assert_eq!(notebook.submit(select).await?.0.len(), 0);
    Ok(())
}
