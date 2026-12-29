//! What only `(option ?x)` reads may be missing, so a record that holds it
//! says so too: one a rule concludes, asserts, retracts or builds, and the one
//! a command a rule sends holds. A plain `?x` there is refused, with what to
//! write in its place, and that is taken and answers.

use anyhow::{Context, Result};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step, phase};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CONCEPTS: &str = "\
(concept :item/name :the demo.item/name :as text)
(concept :item/note :the demo.item/note :as (option text))
(concept :item/size :the demo.item/size :as (option natural))
(concept :item/card :the demo.item/card :as {:name text :note (option text)})
(concept :item/kept :the demo.item/kept :as {:name text :note (option text)})
(concept :item/any :the demo.item/any :as any)
(concept :item/label :the demo.item/label :as text)
(concept :item/told :the demo.item/told :as text)
(concept :item/share :the demo.item/share :as {:item entity :note (option text)})
(concept :item/print :the demo.item/print :as {:item entity :note text})
(concept :item/go :the demo.item/go :as {:item entity})";

const FACTS: &str = r#"
(assert (i:1 :item/name "Milk" :item/note "oat" :item/card {:name "Milk" :note "oat"}))
(assert (i:2 :item/name "Eggs" :item/card {:name "Eggs"}))"#;

/// What a document of `text` is refused for, each with the text it is at.
fn refusals(text: &str) -> Result<Vec<(Error, String)>> {
    let mut analyzer = Analyzer::new()?;
    let concepts = check(&analyzer, CONCEPTS);
    assert_eq!(concepts.refusals().next(), None);
    analyzer.applied(&concepts);
    let checked = check(&analyzer, text);
    let refusals = checked.refusals().filter_map(|diagnostic| {
        let span = diagnostic.span?;
        let at = text.get(span.start.column as usize..span.end.column as usize)?;
        Some((diagnostic.refusal.clone()?, at.to_string()))
    });
    Ok(refusals.collect())
}

/// The premises that read a note which may be missing.
const READ: &str = "(?i :item/name ?name) (?i :item/note (option ?note))";

/// Each place a record is written, with its member at `%`.
const TAKES: &[&str] = &[
    "(rule (deduce (?i :item/kept {:name ?name :note %})) READ)",
    "(rule (deduce (?i :item/any {:name ?name :note %})) READ)",
    "(rule (deduce (?i :item/any {:name ?name :in {:note %}})) READ)",
    "(rule (_ :item/go! {:item ?i}) READ (assert (?i :item/kept {:name ?name :note %})))",
    "(rule (_ :item/go! {:item ?i}) READ (retract (?i :item/kept {:name ?name :note %})))",
    "(rule (_ :item/go! {:item ?i}) READ (assert (:item/share! {:item ?i :note %})))",
    "(rule (deduce (?i :item/any ?card)) READ (?card = {:name ?name :note %}))",
    "(rule (deduce (?i :item/any ?card)) READ ({:name ?name :note %} = ?card))",
    "(select READ (?card = {:name ?name :note %}))",
    // One that is built, and then used in another, tied or given to a formula,
    // is built all the same.
    "(rule (deduce (?i :item/any ?card)) READ (?in = {:note %}) (?card = {:name ?name :in ?in}))",
    "(rule (deduce (?i :item/any ?card)) READ (?card = {:name ?name :in ?in}) (?in = {:note %}))",
    "(rule (deduce (?i :item/any ?card)) READ (?in = {:name ?name :note %}) (?card = ?in))",
    "(rule (_ :item/go! {:item ?i}) READ (?in = {:name ?name :note %}) (?card = {:in ?in})
       (assert (?i :item/any ?card)))",
    "(select READ (?in = {:note %}) (?card = {:name ?name :in ?in}))",
    "(rule (deduce (?i :item/any ?card)) READ (?i :item/label (option ?label))
       (?in = {:note %}) ({:source (option ?label) :fallback ?in} coalesce ?card))",
];

fn filled(text: &str, member: &str) -> String {
    text.replace("READ", READ).replace('%', member)
}

#[dialog_common::test]
fn it_refuses_a_plain_variable_that_may_be_missing_in_a_record() -> Result<()> {
    let mut wrong = Vec::new();
    for form in TAKES {
        let text = filled(form, "?note");
        let found = refusals(&text)?;
        let said = "write `:note (option ?note)`";
        if !matches!(&found[..], [(error @ Error::WritesUnmarked(_), _)]
            if error.to_string().contains(said))
        {
            wrong.push(format!("{text}: {found:?}"));
        }
        // What it says to write is taken, and so is a plain one that
        // another premise says is there, or that nothing marks.
        let marked = filled(form, "(option ?note)");
        let kept = filled(form, "?note").replace("(option ?note)", "(option ?note)) (text ?note");
        let plain = filled(form, "?name");
        for text in [marked, kept, plain] {
            let found = refusals(&text)?;
            if !found.is_empty() {
                wrong.push(format!("{text}: {found:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A command that needs the member is not sent for an item without one, so
/// the refusal says how to ask for those that have it, and not to mark it.
#[dialog_common::test]
fn it_says_what_to_write_where_the_member_is_needed() -> Result<()> {
    let rule = |read: &str| {
        format!(
            "(rule (_ :item/go! {{:item ?i}}) (?i :item/note (option ?note)) {read}\
             (assert (:item/print! {{:item ?i :note ?note}})))"
        )
    };
    let found = refusals(&rule(""))?;
    let [(error @ Error::WritesUnmarked(_), at)] = &found[..] else {
        anyhow::bail!("{found:?}");
    };
    assert_eq!(at, "(:item/print! {:item ?i :note ?note})");
    assert_eq!(
        error.to_string(),
        "(:item/print! {:item ?i :note ?note}) needs :note, and ?note may have no value, since \
         only an `(option …)` reads it: write `:note (some ?note)`, which skips the whole \
         where there is none, or declare :note as `(option text)` and write `:note (option ?note)`"
    );
    assert_eq!(refusals(&rule("(text ?note) "))?, vec![]);
    Ok(())
}

/// What may be missing is only what no other premise asks a value of.
#[dialog_common::test]
fn it_takes_a_plain_variable_that_is_there() -> Result<()> {
    let wrong: Vec<_> = [
        // A plain condition that finds nothing does not match.
        "(?i :item/label ?note)",
        "(?i :item/note (option ?note)) (?i :item/label (some ?note))",
        "(?i :item/note (option ?n)) ({:source (option ?n) :fallback \"none\"} coalesce ?note)",
        "(?i :item/card ?card) (?card = {:note (option ?note) ... _}) (text ?note)",
        "(?i :item/any {:note ?note ... _})",
        // Nor does a record that is taken apart, however it is come by.
        "(?i :item/note (option ?note)) (?i :item/any ?card) (?in = {:note (some ?note)}) (?card = {:in ?in})",
        "(?i :item/note (option ?note)) (?i :item/any ?card) (?in = {:note (some ?note)}) (?in = ?card)",
        "(?i :item/note (option ?note)) (?in = {:note ?name}) (?in = {:note (some ?note)})",
        "(?i :item/note (option ?note)) (?in = {:note ?name}) (?in = ?card) (?card = {:note (some ?note)})",
    ]
    .into_iter()
    .map(|read| {
        format!(
            "(rule (deduce (?i :item/kept {{:name ?name :note ?note}})) \
             (?i :item/name ?name) {read})"
        )
    })
    .filter_map(|text| match refusals(&text) {
        Ok(found) if found.is_empty() => None,
        found => Some(format!("{text}: {found:?}")),
    })
    .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // A `coalesce` leaves its source as it is, and an equality says of what may
    // be missing that it is there.
    for read in [
        "(?i :item/note (option ?note)) ({:source (option ?note) :fallback \"none\"} coalesce ?shown) \
         (?i :item/label ?shown)",
        "(?i :item/note (option ?n)) (?n = ?note)",
        "(?i :item/note (option ?n)) (?note = ?n)",
    ] {
        let text = format!(
            "(rule (deduce (?i :item/kept {{:name ?name :note ?note}})) (?i :item/name ?name) \
             {read})"
        );
        let found = refusals(&text)?;
        assert!(
            matches!(&found[..], [(Error::WritesUnmarked(_), _)]),
            "{text}: {found:?}"
        );
        let marked = match read.contains("(?n = ") || read.contains(" = ?n)") {
            true => text
                .replace("(?n = ", "((some ?n) = ")
                .replace(" = ?n)", " = (some ?n))"),
            false => text.replace(":note ?note}", ":note (option ?note)}"),
        };
        assert_eq!(refusals(&marked)?, vec![], "{marked}");
    }
    Ok(())
}

/// A record read whole and taken apart is read as one taken apart where it is
/// read: a member that its concept types `(option …)` takes the mark.
#[dialog_common::test]
fn it_refuses_a_plain_member_of_a_record_taken_apart() -> Result<()> {
    for form in [
        "(rule (deduce (?i :item/label ?note)) (?i :item/card ?card) %)",
        "(rule (_ :item/go! {:item ?i}) (?i :item/card ?card) % (assert (?i :item/told ?note)))",
        "(select (?i :item/card ?card) %)",
    ] {
        for record in ["{:note % ... _}", "{:name _ :note %}"] {
            for equality in ["(?card = RECORD)", "(RECORD = ?card)"] {
                let premise = equality.replace("RECORD", record);
                let text = form.replace('%', &premise.replace('%', "?note"));
                let found = refusals(&text)?;
                // One written with the record first is said at the whole form.
                let place = match equality.starts_with("(RECORD") {
                    true => text.clone(),
                    false => premise.replace('%', "?note"),
                };
                assert!(
                    matches!(&found[..], [(error @ Error::ReadUnmarked(_), at)]
                        if *at == place && error.to_string().contains("write `(option ?note)`")),
                    "{text}: {found:?}"
                );
                let marked = format!("{} (text ?note)", premise.replace('%', "(option ?note)"));
                assert_eq!(refusals(&form.replace('%', &marked))?, vec![], "{text}");
            }
        }
    }
    Ok(())
}

/// The spelling a refusal names answers with a row for the item without a
/// note, and sends its command.
#[dialog_common::test]
async fn it_answers_what_the_refusal_says_to_write() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPTS).await?;
    notebook.submit(FACTS).await?;
    notebook.submit(&filled(TAKES[0], "(option ?note)")).await?;
    notebook
        .submit(
            "(rule (_ :item/share! {:item ?i :note (option ?note)}) (?i :item/name ?name) \
             (assert (?i :item/told ?name)))",
        )
        .await?;
    notebook
        .submit(
            "(rule (_ :item/go! {:item ?i}) (?i :item/note (option ?note)) \
             (assert (:item/share! {:item ?i :note (option ?note)})))",
        )
        .await?;
    notebook.submit("(:item/go! {:item i:1})").await?;
    notebook.submit("(:item/go! {:item i:2})").await?;
    let mut kept = notebook.submit("(select (?i :item/kept ?kept))").await?.0;
    kept.sort();
    assert_eq!(
        kept,
        [
            r#"(i:1 :item/kept {:name "Milk" :note "oat"})"#,
            r#"(i:2 :item/kept {:name "Eggs"})"#
        ]
    );
    let mut told = notebook.submit("(select (?i :item/told ?name))").await?.0;
    told.sort();
    assert_eq!(
        told,
        [r#"(i:1 :item/told "Milk")"#, r#"(i:2 :item/told "Eggs")"#]
    );
    Ok(())
}

/// A rule stored before this was refused, or by a peer, holds a plain
/// variable where its value may be missing. It answers as it did, by whoever
/// pulls it: the member is left out where there is none.
#[dialog_common::test]
async fn a_stored_rule_that_writes_plainly_still_answers() -> Result<()> {
    let mut relations = phase::Relations::new();
    assert_eq!(
        phase::declare(&phase::read(CONCEPTS)?, &mut relations),
        vec![]
    );
    let form = phase::read(&filled(TAKES[0], "?note"))?.remove(0);
    let core = phase::expand(&form)
        .map_err(|(_, error)| error)?
        .context("a rule")?;
    let primitive = phase::resolve(&core, &relations)
        .map_err(|(_, error)| error)?
        .primitive;
    let compiled = phase::compile(&primitive)?;
    let [Step::Deduce(rule)] = &compiled.steps[..] else {
        anyhow::bail!("{primitive:?} is no rule that concludes");
    };

    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPTS).await?;
    notebook.submit(FACTS).await?;
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        (**rule).clone().assert(&mut changes);
    }
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let mut kept = notebook.submit("(select (?i :item/kept ?kept))").await?.0;
    kept.sort();
    assert_eq!(
        kept,
        [
            r#"(i:1 :item/kept {:name "Milk" :note "oat"})"#,
            r#"(i:2 :item/kept {:name "Eggs"})"#
        ]
    );
    Ok(())
}
