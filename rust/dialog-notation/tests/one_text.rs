//! One rule text is one stored rule, whatever rules the program that submits
//! it knows (#2415): a rule that reads what another rule builds is stored as
//! it is by a program that never saw that other one.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Result, anyhow, bail};
use dialog_corpus::Selector;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error, Step};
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
    (concept :list/under :the app.list/under :as entity)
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
    // What is gathered is of each that is held, so its name has a star.
    for (read, form) in [
        ("{:all [... (distinct ?x)]}", "* {:f `(app/a ?x)}"),
        ("{:all (count ?x)}", "* {:f `(app/a ?x)}"),
        ("{:html [:p ?x]}", "{:f `(app/a ?x)}"),
        ("{:got ?x}", "{:f `(app/a ?x)}"),
        ("{:all [... (distinct ?x)]}", "* {:f ?x}"),
        ("{:got ?x}", "{:f ?x}"),
    ] {
        let text = format!(
            "(rule (deduce (?l :list/read {read})) (?l :list/name _) (?l :list/shape {form}))"
        )
        .replace(":list/shape * ", ":list/shape* ");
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

/// The rule of `:list/shape` whose value is `value`, of a list named `?n` that
/// `premises` hold of.
fn shaping(value: &str, premises: &str) -> String {
    format!("(rule (deduce (?l :list/shape {value})) (?l :list/name ?n) {premises})")
}

/// The one of `:list/over`, the same.
fn over(value: &str, premises: &str) -> String {
    shaping(value, premises).replacen(":list/shape", ":list/over", 1)
}

/// What a program may know of `:list/shape` as its rule is edited: no rule, a
/// page, a list, and each beside a rule that reads it and one that reads that.
fn known_before() -> [Vec<String>; 6] {
    let page = shaping("{:html [:p ?n]}", "");
    let list = building("{:r [... (distinct ?t)]}");
    let holds = over("{:m ?n :of ?v}", "(?l :list/shape ?v)");
    let gathers = over(
        "{:all [... (distinct ?v)]}",
        "(?k :list/under ?l) (?k :list/shape ?v)",
    );
    let copies = "(rule (deduce (?l :list/copy {:c ?v})) (?l :list/over ?v))".to_string();
    [
        vec![],
        vec![page.clone()],
        vec![list.clone()],
        vec![page.clone(), holds.clone()],
        vec![list, holds, copies.clone()],
        vec![page, gathers, copies],
    ]
}

/// A rule edited until it reads its own value, directly or through another
/// rule, is the rule its text says: the one written before it, which stays in
/// force beside it, is put in nowhere. Checked again it is the same.
///
/// A list that a rule known before builds of the value, and that it comes to
/// read, would be built of itself, which is refused.
#[dialog_common::test]
fn it_stores_a_rule_that_reads_itself_as_one_rule() -> Result<()> {
    let under = "(?l :list/under ?k) (?k :list/shape ?v)";
    let through = shaping("{:n ?n :over ?v}", "(?l :list/over ?v)");
    let back = over("{:m ?n :of ?v}", "(?l :list/shape ?v)");
    for text in [
        shaping("{:n ?n :old ?v}", "(?l :list/shape ?v)"),
        shaping("{:n ?n :old ?v}", under),
        shaping("{:n ?n :old ?v}", "(?l :list/shape {:n ?v})"),
        shaping("{:n ?n}", "(?l :list/shape _)"),
        format!("{through} {back}"),
        format!("{back} {through}"),
    ] {
        let alone = stored(&program(&[])?, &text)?;
        assert!(alone.is_ok(), "{text}: {alone:?}");
        for known in known_before() {
            let known: Vec<&str> = known.iter().map(String::as_str).collect();
            let mut program = program(&known)?;
            let mut pages = Vec::new();
            let gathers = |rule: &&str| rule.contains("{:all [") && text.contains(&through);
            if known.iter().any(gathers) {
                let refused = check(&program, &text);
                let refused: Vec<_> = refused.refusals().map(|it| &it.refusal).collect();
                let own = |it: &&Option<Error>| {
                    matches!(it, Some(Error::Shape(ShapeError::Recursive { .. })))
                };
                assert!(refused.iter().any(own), "{text}\n  after {known:?}");
                continue;
            }
            for _ in 0..3 {
                assert_eq!(stored(&program, &text)?, alone, "{text}\n  after {known:?}");
                let checked = check(&program, &text);
                program.applied(&checked);
                let shaped = checked.steps().iter().filter_map(|step| match step {
                    Step::Shaped(shaped) => Some((shaped.name.clone(), shaped.value.clone())),
                    _ => None,
                });
                pages.push(shaped.collect::<Vec<_>>());
            }
            assert_eq!(pages[0], pages[1], "{text}\n  after {known:?}");
            assert_eq!(pages[1], pages[2], "{text}\n  after {known:?}");
        }
    }
    Ok(())
}

/// One that builds a count, a list or a page of its own value is refused by
/// every program as reading its own, whatever it knows of the relation.
#[dialog_common::test]
fn it_refuses_a_rule_built_of_its_own_value_whatever_the_program_knows() -> Result<()> {
    let under = "(?k :list/under ?l) (?k :list/shape ?v)";
    let gathers = over(
        "{:all [... (distinct ?v)]}",
        "(?k :list/under ?l) (?k :list/shape ?v)",
    );
    let through = shaping("{:n ?n :over ?v}", "(?l :list/over ?v)");
    for text in [
        shaping("{:n (count ?v)}", under),
        shaping("{:n ?n :all [... (distinct ?v)]}", under),
        shaping("{:html [:div ?n ?v]}", "(?l :list/shape {:html ?v})"),
        format!("{through} {gathers}"),
        format!("{gathers} {through}"),
    ] {
        for known in known_before() {
            let known: Vec<&str> = known.iter().map(String::as_str).collect();
            let checked = check(&program(&known)?, &text);
            let refusals: Vec<_> = checked.refusals().map(|it| &it.refusal).collect();
            let own = |it: &&Option<Error>| {
                matches!(it, Some(Error::Shape(ShapeError::Recursive { .. })))
            };
            assert!(
                refusals.iter().any(own),
                "{text}\n  after {known:?}: {refusals:?}"
            );
        }
    }
    Ok(())
}

/// The edited rule answers what it does for a program that never knew the one
/// before it, which answers beside it. A read finds one value of each subject.
#[dialog_common::test]
async fn it_answers_a_rule_edited_to_read_itself_as_any_program_does() -> Result<()> {
    let text = shaping("{:n ?n}", "(?l :list/under ?k) (?k :list/shape _)");
    let facts = "(assert (l:0 :list/shape {:n \"Top\"}))
        (assert (l:1 :list/name \"Home\" :list/under l:0))
        (assert (l:2 :list/name \"Work\" :list/under l:1))";
    let expected = ["{:n \"Home\"}", "{:n \"Work\"}"];
    let alone = stored(&program(&[])?, &text)?.map_err(|refused| anyhow!(refused))?;
    for known in known_before() {
        let mut notebook = Notebook::open().await?;
        for text in [CLAIMS, facts]
            .into_iter()
            .chain(known.iter().map(String::as_str))
        {
            notebook.submit(text).await?;
        }
        // The author's rule of the relation, which stays.
        let before = known.first().map(|first| notebook.check(first));
        let before = before.iter().flat_map(|checked| checked.steps());
        let before: Vec<String> = before
            .filter_map(|step| match step {
                Step::Shaped(shaped) => Some(shaped.rule()?.this().to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(before.len(), known.len().min(1));
        assert!(before.iter().all(|rule| !alone.contains(rule)));
        notebook.submit(&text).await?;
        let left = rules(&notebook).await?;
        assert!(left.is_superset(&alone), "after {known:?}: {left:?}");
        assert!(before.iter().all(|rule| left.contains(rule)), "{known:?}");

        for (of, expected) in ["l:1", "l:2"].into_iter().zip(expected) {
            let select = format!("(select ({of} :list/shape ?v))");
            let query = notebook.select(&select)?;
            let mut standing = Live::new(notebook.branch.clone()).standing(&query)?;
            let kept = standing.poll(&notebook.operator).await?.unwrap_or_default();
            let kept: Vec<String> = kept.iter().map(ToString::to_string).collect();
            let (once, _) = notebook.submit(&select).await?;
            assert_eq!(once, kept, "{of} after {known:?}");
            assert_eq!(once.len(), 1, "{of} after {known:?}: {once:?}");
            let all = format!("(select ({of} :list/shape* ?v))");
            let (all, _) = notebook.submit(&all).await?;
            assert!(
                all.iter().any(|row| row.contains(expected)),
                "{of} after {known:?}: {all:?}"
            );
        }
    }
    Ok(())
}

/// Every fact of the rules stored, as it is written.
async fn rule_facts<E: dialog_notation::apply::Writer>(
    notebook: &Notebook<E>,
) -> Result<BTreeSet<String>> {
    let mut facts = BTreeSet::new();
    for rule in rules(notebook).await? {
        let claims = Selector::new().of(rule.parse()?);
        let claims = notebook.branch.claims().select(claims);
        let found = claims.perform(&notebook.operator).await?;
        let found: Vec<_> = found.try_collect().await?;
        for fact in found {
            let fact = fact.to_owned()?;
            facts.insert(format!("{} {} {:?}", fact.of, fact.the, fact.is));
        }
    }
    Ok(facts)
}

/// A rule with a variable of it renamed is the same rule: a program that saves
/// it over the one it knows leaves what is stored as a program started again
/// does, and the rule answers.
#[dialog_common::test]
async fn it_keeps_a_rule_whose_variable_is_renamed() -> Result<()> {
    for [before, after] in [
        ["{:r [... (distinct ?t)]}", "{:r [... (distinct ?title)]}"],
        ["{:r (distinct ?t)}", "{:r (distinct ?title)}"],
        [
            "{:html [:ul ... (distinct [:li ?t])]}",
            "{:html [:ul ... (distinct [:li ?title])]}",
        ],
    ] {
        let renamed = building(after).replace(":item/title ?t)", ":item/title ?title)");
        let mut left = Vec::new();
        for again in [false, true] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            notebook
                .submit("(assert (l:1 :list/name \"Corner\")) (assert (i:1 :item/list l:1 :item/title \"Milk\"))")
                .await?;
            notebook.submit(&building(before)).await?;
            let stored = rules(&notebook).await?;
            assert!(!stored.is_empty());
            if again {
                notebook.reopen(&[CLAIMS])?;
            }
            notebook.submit(&renamed).await?;
            assert_eq!(
                rules(&notebook).await?,
                stored,
                "{after}, started again: {again}"
            );
            let select = "(select (l:1 :list/shape ?v))";
            let (rows, _) = notebook.submit(select).await?;
            assert_eq!(rows.len(), 1, "{after}, started again: {again}");
            left.push((rule_facts(&notebook).await?, rows));
        }
        assert_eq!(left[0], left[1], "{after}");
    }
    Ok(())
}
