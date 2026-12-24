//! An `unless` drops the rows it drops however many rows it is asked of.
//! Over many, the engine reads what the `unless` names once, for all of
//! them; over few, once for each. The layer a row is read in decides what
//! a read answers, so the one read is given it too, and a value a row has
//! absent is matched by nothing in either; one number is one number in
//! both, whatever type it is read as (#1437).

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::live::Live;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Things to answer: 15 are checked one by one, 16 and more by one read.
const COUNTS: [usize; 4] = [15, 16, 17, 60];

const CLAIMS: &str = "(claim (:g/a natural) :xyz.g/a) (claim (:g/mark text) :xyz.g/mark)
    (claim (:g/next* entity) :xyz.g/next) (claim (:g/none text) :xyz.g/none)
    (claim (:g/one any) :xyz.g/one) (claim (:g/two any) :xyz.g/two)
    (claim (:d/marked* text) :xyz.d/marked) (claim (:d/plain* text) :xyz.d/plain)
    (claim (:d/reach* entity) :xyz.d/reach)";

/// The rows `select` answers over `rules`, of `count` things `e:0` on.
/// Each has its number under `:g/a`, in memory and in the session. In
/// turn, a thing is marked in the session, in both layers, or in neither;
/// one that is marked holds its number under `:g/two` too.
///
/// The read is kept from before the facts, and polled before the marks and
/// after them: it holds the rows a fresh read answers.
async fn answered(rules: &str, select: &str, count: usize) -> Result<BTreeSet<String>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(rules).await?;
    let (mut numbers, mut marks) = (String::new(), String::new());
    for at in 0..count {
        numbers += &format!("(assert (e:{at} :g/a {at})) (assert (e:{at} :g/a {at} :in :session))");
        numbers += &format!("(assert (e:{at} :g/one {at}))");
        if at % 3 != 2 {
            marks += &format!("(assert (e:{at} :g/two {at}))");
            marks += &format!(
                r#"(assert (e:{at} :g/mark "x" :in :session)) (assert (e:{at} :g/next* e:{at} :in :session))"#
            );
        }
        if at % 3 == 1 {
            marks += &format!(r#"(assert (e:{at} :g/mark "x"))"#);
        }
    }

    let query = notebook.select(select)?;
    let mut kept = Live::new(notebook.branch.clone()).standing(query)?;
    let mut held = BTreeSet::new();
    for facts in ["", &numbers, &marks] {
        notebook.submit(facts).await?;
        if let Some(rows) = kept.poll(&notebook.operator).await? {
            held = rows.iter().map(|row| row.to_string()).collect();
        }
    }
    let fresh: BTreeSet<String> = notebook.submit(select).await?.0.into_iter().collect();
    assert_eq!(held, fresh, "{select} of {count}, kept and fresh");
    Ok(fresh)
}

/// Asserts that `select` over `rules` answers `row` of each thing `kept`
/// keeps, by its number, however many things there are.
async fn answers(
    rules: &str,
    select: &str,
    row: impl Fn(usize) -> String,
    kept: impl Fn(usize) -> bool,
) -> Result<()> {
    for count in COUNTS {
        let expected: BTreeSet<String> = (0..count).filter(|at| kept(*at)).map(&row).collect();
        assert_eq!(
            answered(rules, select, count).await?,
            expected,
            "{rules} {select} of {count}"
        );
    }
    Ok(())
}

const MARKED: &str = r#"(deduce (?x :d/marked* "x") (?x :g/mark _ :in _))"#;

fn shown(at: usize) -> String {
    format!("(e:{at} :k/row* {{:v {at}}})")
}

fn numbered(at: usize) -> String {
    format!("(e:{at} :g/a {at})")
}

/// What a rule deduces from a premise read in every layer, under the
/// `unless` of a concept that names no layer.
#[dialog_common::test]
async fn it_drops_what_a_rule_reading_every_layer_deduces() -> Result<()> {
    let rules = format!(
        "{MARKED} (concept (?x :k/row* {{:v ?v}}) (?x :g/a ?v) (unless (?x :d/marked* _)))"
    );
    answers(&rules, "(select (?x :k/row* ?r))", shown, |at| at % 3 == 2).await
}

/// Below a second `unless`, a row that is not dropped where it should be
/// drops another that should be kept.
#[dialog_common::test]
async fn it_keeps_what_an_unless_below_another_drops() -> Result<()> {
    let rules = format!(
        r#"{MARKED} (deduce (?x :d/plain* "y") (?x :g/a _) (unless (?x :d/marked* _)))
           (concept (?x :k/row* {{:v ?v}}) (?x :g/a ?v) (unless (?x :d/plain* _)))"#
    );
    answers(&rules, "(select (?x :k/row* ?r))", shown, |at| at % 3 != 2).await
}

/// What a rule that reads itself reaches through every layer.
#[dialog_common::test]
async fn it_drops_what_a_recursive_rule_reaches() -> Result<()> {
    let rules = "(deduce (?x :d/reach* ?y) (?x :g/next* ?y :in _))
                 (deduce (?x :d/reach* ?z) (?x :d/reach* ?y) (?y :g/next* ?z :in _))
                 (concept (?x :k/row* {:v ?v}) (?x :g/a ?v) (unless (?x :d/reach* _)))";
    answers(rules, "(select (?x :k/row* ?r))", shown, |at| at % 3 == 2).await
}

/// An `unless` that reads in the layer each row was read in drops a row
/// only for what that layer answers, and for all it answers: a value two
/// layers hold drops the rows of both, and what a rule deduces from every
/// layer drops the rows of each. A row says no layer, so a thing is
/// answered while either of its rows is kept.
#[dialog_common::test]
async fn it_drops_in_the_layer_each_row_is_read_in() -> Result<()> {
    let stored = "(select (?x :g/a ?v :in ?l) (unless (?x :g/mark _ :in ?l)))";
    answers("", stored, numbered, |at| at % 3 != 1).await?;
    let deduced = "(select (?x :g/a ?v :in ?l) (unless (?x :d/marked* _ :in ?l)))";
    answers(MARKED, deduced, numbered, |at| at % 3 == 2).await
}

/// A value that is absent is matched by nothing, also where it is absent
/// in every row: the `unless` drops no row for it.
#[dialog_common::test]
async fn it_drops_nothing_for_a_value_absent_in_every_row() -> Result<()> {
    let absent = "(select (?x :g/a ?v) (?x :g/none (option ?o)) (unless (?x :g/mark ?o)))";
    answers("", absent, numbered, |_| true).await?;
    let absent = "(select (?x :g/a ?v) (?x :g/none (option ?o)) (unless (?x :g/mark ?o :in _)))";
    answers("", absent, numbered, |_| true).await
}

/// A number an `unless` reads by a type is the row's own number, held as
/// another type.
#[dialog_common::test]
async fn it_drops_a_number_read_as_another_type() -> Result<()> {
    let row = |at: usize| format!("(e:{at} :g/one {at})");
    for kind in ["?v", "(natural ?v)", "(integer ?v)", "(float ?v)"] {
        let read = format!("(select (?x :g/one ?v) (unless (?x :g/two {kind})))");
        answers("", &read, row, |at| at % 3 == 2).await?;
    }
    Ok(())
}
