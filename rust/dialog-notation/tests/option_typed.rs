//! A value read through a fact-level `(option …)` keeps its type (#1077).
//!
//! The read is compiled with its value typed as the claim reads it, and
//! the check compares that type with the value's other reads, as it does
//! a record's member that may be missing. A read whose type no other
//! read of the value shares is refused at the check, by the variant
//! #1076 gives the pair; one that agrees answers as before, whether the
//! fact is there or not.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :a/t :the xyz.a/t :as text)
(concept :a/n :the xyz.a/n :as natural)
(concept :a/i :the xyz.a/i :as integer)
(concept :b/n :the xyz.b/n :as natural)
(concept :b/t :the xyz.b/t :as text)
(concept :a/b :the xyz.a/b :as boolean)
(concept :dst/any :the xyz.dst/any :as any)
(concept :app/page :the xyz.app/page :as {:html any})"#;

/// z:1 has a text and a natural `3`; z:2 has a text and no natural; y:1
/// has the natural `3` under `:b/n`, y:2 the text "one" under `:b/t`.
const FACTS: &str = r#"
(assert (z:1 :a/t "one"))
(assert (z:1 :a/n 3))
(assert (z:2 :a/t "two"))
(assert (y:1 :b/n 3))
(assert (y:2 :b/t "one"))"#;

/// The refusals of `document` checked after [`CLAIMS`].
fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new().expect("an analyzer");
    let landed = check(&analyzer, CLAIMS);
    assert!(landed.refusals().next().is_none());
    analyzer.applied(&landed);
    check(&analyzer, document)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CLAIMS).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    notebook.submit(FACTS).await?;
    Ok(notebook)
}

/// Every entity `x:…`, `y:…` or `z:…` named in `rows`, each once.
fn named(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .flat_map(|row| {
            row.split(|c: char| c.is_whitespace() || "(){}[]".contains(c))
                .filter(|word| ["x:", "y:", "z:"].iter().any(|at| word.starts_with(at)))
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .collect()
}

fn set(subjects: &[&str]) -> BTreeSet<String> {
    subjects.iter().map(|subject| subject.to_string()).collect()
}

/// The rows `read` answers, none refused.
async fn answered(notebook: &mut Notebook, read: &str) -> Result<Vec<String>> {
    let (rows, said) = notebook.submit(read).await?;
    assert!(
        said.iter().all(|said| said.refusal.is_none()),
        "{read}: {said:?}"
    );
    Ok(rows)
}

/// An `option` read whose type no other read of the value holds is
/// refused at the check as `Refused`, no value being both (a natural and
/// an integer meet at the naturals, #1078). In a select and a rule, joined by one variable or
/// by `=`, with the option read before or after the other. Before, the
/// check skipped the option read: by one variable the engine refused the
/// pair naming a variable of its own (`c0`) and its type bits; tied by
/// `=` the text pair was refused so in a select and accepted, answering
/// nothing, in a rule.
#[dialog_common::test]
fn it_refuses_an_option_read_disjoint_from_another_read() {
    let mut wrong = Vec::new();
    for (premises, refused_as) in [
        (
            "(?p :a/t ?t) (?p :a/n (option ?v)) (?q :b/t (some ?v))",
            "refused",
        ),
        (
            "(?q :b/t (some ?v)) (?p :a/t ?t) (?p :a/n (option ?v))",
            "refused",
        ),
        (
            "(?p :a/t ?t) (?p :a/n (option ?v)) (?q :b/t ?w) ((some ?v) = ?w)",
            "refused",
        ),
    ] {
        for document in [
            format!("(select {premises})"),
            format!("(rule (deduce (?p :dst/any ?t)) {premises})"),
        ] {
            let refused = refusals(&document);
            let fits = match refused_as {
                "refused" => matches!(
                    refused.as_slice(),
                    [Error::Refused(why)] if why.contains("no value is both")
                ),
                _ => matches!(refused.as_slice(), [Error::Unsupported(_)]),
            };
            if !fits {
                wrong.push(format!("{document}: {refused:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// A document holding such a read is refused whole: the fact it asserts
/// beside it is not written. (Its rule could not be installed either:
/// Dialog-DB's inference refuses a value typed as two such types.)
#[dialog_common::test]
async fn it_keeps_nothing_of_a_document_whose_option_read_it_refuses() -> Result<()> {
    let mut notebook = notebook().await?;
    let submitted = notebook
        .submit(
            "(assert (x:9 :a/n 9))\n\
             (rule (deduce (?p :dst/any ?t)) (?p :a/t ?t) (?p :a/n (option ?v)) (?q :b/t (some ?v)))",
        )
        .await;
    assert!(
        matches!(
            submitted
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Refused(_)))
        ),
        "{submitted:?}"
    );
    let rows = answered(&mut notebook, "(select (x:9 :a/n ?v))").await?;
    assert!(rows.is_empty(), "{rows:?}");
    let rows = answered(&mut notebook, "(select (?p :dst/any ?v))").await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// An `option` read that agrees with the value's other reads answers as
/// before, the fact there or not: a rule keeps z:2, which has no natural,
/// and joined with another natural read keeps only z:1, whose natural is
/// there and equal; a concept of it answers both, z:2 without the
/// member; and a view drawing what the rule reads draws the same.
#[dialog_common::test]
async fn it_answers_an_option_read_that_agrees_with_the_values_other_reads() -> Result<()> {
    let mut notebook = notebook().await?;
    answered(
        &mut notebook,
        "(rule (deduce (?p :dst/any ?t)) (?p :a/t ?t) (?p :a/n (option ?n)))",
    )
    .await?;
    let rows = answered(&mut notebook, "(select (?p :dst/any ?v))").await?;
    assert_eq!(named(&rows), set(&["z:1", "z:2"]), "{rows:?}");

    let mut notebook = self::notebook().await?;
    answered(
        &mut notebook,
        "(rule (deduce (?p :dst/any ?t)) (?p :a/t ?t) (?p :a/n (option ?n)) (?q :b/n (some ?n)))",
    )
    .await?;
    let rows = answered(&mut notebook, "(select (?p :dst/any ?v))").await?;
    assert_eq!(rows, [r#"(z:1 :dst/any "one")"#], "{rows:?}");

    answered(
        &mut notebook,
        "(rule (deduce (?p :app.c/o {:t ?t :n (option ?n)})) (?p :a/t ?t) (?p :a/n (option ?n)))",
    )
    .await?;
    let mut rows = answered(&mut notebook, "(select (?p :app.c/o ?v))").await?;
    rows.sort();
    assert_eq!(
        rows,
        [
            r#"(z:1 :app.c/o {:n 3 :t "one"})"#,
            r#"(z:2 :app.c/o {:t "two"})"#
        ],
        "{rows:?}"
    );
    let rows = answered(&mut notebook, "(select (?p :app.c/o {:n ?n}) (?q :b/n ?n))").await?;
    assert_eq!(named(&rows), set(&["z:1"]), "{rows:?}");

    answered(
        &mut notebook,
        "(rule (deduce (?p :app/page {:html [:p ?t]})) (?p :a/t ?t) (?p :a/n (option ?n)) (?q :b/n (some ?n)))",
    )
    .await?;
    let mut page = notebook
        .page(
            "(select (?p :app/page {:html ?h}))",
            dialog_html::StringHost::default(),
        )
        .await?;
    notebook.frame(&mut page).await?;
    let html = page.html.host().html();
    assert!(html.contains("one") && !html.contains("two"), "{html}");
    // z:2's natural arrives, equal to y:1's: the view draws it too.
    notebook.submit("(assert (z:2 :a/n 3))").await?;
    notebook.frame(&mut page).await?;
    let html = page.html.host().html();
    assert!(html.contains("one") && html.contains("two"), "{html}");
    Ok(())
}

/// The one rule `text` compiles to under [`CLAIMS`], as stored.
fn compiled(text: &str) -> Result<dialog_query::DeductiveRule> {
    use dialog_notation::Step;
    use dialog_notation::phase;
    let mut relations = phase::Relations::new();
    let refused = phase::declare(&phase::read(&format!("{CLAIMS}\n{text}"))?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    let mut stored = None;
    for form in phase::read(text)? {
        let Some(core) = phase::expand(&form).map_err(|(_, error)| error)? else {
            continue;
        };
        let primitive = phase::resolve(&core, &relations)
            .map_err(|(_, error)| error)?
            .primitive;
        for step in phase::compile(&primitive)?.steps {
            if let Step::Deduce(rule) = step {
                stored = Some(*rule);
            }
        }
    }
    stored.ok_or_else(|| anyhow::anyhow!("no rule compiled"))
}

/// A rule stored before this change keeps its spelling and its answers,
/// and the same rule compiled now is a new rule: its option read's value
/// is typed, which changes the body and so the identity. The older
/// spelling, the type taken out, landed as a peer's rule arrives,
/// answers what the rule compiled now answers.
#[dialog_common::test]
async fn it_keeps_a_stored_rules_answers_and_gives_a_recompiled_one_a_new_identity() -> Result<()> {
    let text =
        "(rule (deduce (?p :dst/any ?t)) (?p :a/t ?t) (?p :a/n (option ?n)) (?q :b/n (some ?n)))";
    // It is stored without the mark.
    let now = compiled(&text.replace("(some ?n)", "?n"))?;
    let json = serde_json::to_string(&now)?;
    let typed = r#"{"?":{"name":"?n","type":{"type":{"uint":{}}}}}"#;
    anyhow::ensure!(json.contains(typed), "{json}");
    // The option read's value, as the compile wrote it before: untyped.
    // The required read of `:b/n` keeps its type.
    let at = json
        .find(r#""symbol:":"xyz.a/n""#)
        .ok_or_else(|| anyhow::anyhow!("{json}"))?;
    let (head, tail) = json.split_at(at);
    let tail = tail.replacen(typed, r#"{"?":{"name":"?n"}}"#, 1);
    let before: dialog_query::DeductiveRule = serde_json::from_str(&format!("{head}{tail}"))?;
    assert_ne!(before.this(), now.this());

    let mut notebook = notebook().await?;
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        before.clone().assert(&mut changes);
    }
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let stored = answered(&mut notebook, "(select (?p :dst/any ?v))").await?;
    assert_eq!(stored, [r#"(z:1 :dst/any "one")"#], "{stored:?}");

    let mut notebook = self::notebook().await?;
    answered(&mut notebook, text).await?;
    let local = answered(&mut notebook, "(select (?p :dst/any ?v))").await?;
    assert_eq!(local, stored);
    Ok(())
}

/// Reads that all may be missing, of one value, are not
/// refused whatever their types: a missing value matches a missing value,
/// so they answer where every one is missing (`optional.rs`: "both
/// absent, or both the same"). z:2 has neither a natural nor a boolean.
/// Two names that `=` ties are compared, which takes two values.
#[dialog_common::test]
async fn it_answers_option_reads_of_no_common_type_where_all_are_missing() -> Result<()> {
    let mut notebook = notebook().await?;
    let body = "(?p :a/t ?t) (?p :a/n (option ?v)) (?p :a/b (option ?v))";
    for document in [
        format!(
            "(concept :c/x :the demo.c/x :as {{:t text}}) (rule (deduce (?p :c/x {{:t ?t}})) {body})"
        ),
        format!("(rule (deduce (?p :dst/any ?t)) {body})"),
    ] {
        let refused = refusals(&document);
        assert!(refused.is_empty(), "{document}: {refused:?}");
        answered(&mut notebook, &document).await?;
    }
    let rows = answered(&mut notebook, "(select (?p :c/x ?r))").await?;
    assert_eq!(rows, [r#"(z:2 :c/x {:t "two"})"#], "{rows:?}");
    let rows = answered(&mut notebook, "(select (?p :dst/any ?v))").await?;
    assert_eq!(rows, [r#"(z:2 :dst/any "two")"#], "{rows:?}");
    let tied = "(select (?p :a/t ?t) (?p :a/n (option ?v)) (?p :a/b (option ?w)) (?v = ?w))";
    let refused = refusals(tied);
    assert!(
        matches!(
            &refused[..],
            [Error::WritesUnmarked(_), Error::WritesUnmarked(_)]
        ),
        "{tied}: {refused:?}"
    );
    Ok(())
}
