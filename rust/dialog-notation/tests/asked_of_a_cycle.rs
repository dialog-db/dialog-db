//! A relation derived on a cycle of rules does not keep on its rows whether
//! one was deduced, so a rule asking for it, `:deduced true`, has no answer
//! (#1429). It is refused where it is saved, with nothing written, whichever
//! of the reader and the rule closing the cycle comes last. Where a pull
//! brings the two together, no save can refuse either: the reader is set
//! aside and reported, and every other read answers. A member of the cycle
//! itself that asks this, or for one value by an order, is treated the same.
//! A layer is not among what is asked: what a rule derives is in none, so a
//! read binding one finds the stored facts. Run on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::apply::Writer;
use dialog_repository::Branch;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What pulls one branch into another: a peer of either provider.
trait Pulls {
    /// `branch` pulls `from`.
    async fn pulls(&self, branch: &Branch, from: &Branch) -> Result<()>;
}

macro_rules! pulls {
    ($operator:ty) => {
        impl Pulls for $operator {
            async fn pulls(&self, branch: &Branch, from: &Branch) -> Result<()> {
                branch.set_upstream(from).perform(self).await?;
                branch
                    .pull(dialog_repository::Download::MinimalRanges)
                    .perform(self)
                    .await?;
                Ok(())
            }
        }
    };
}

pulls!(dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>);
#[cfg(not(target_arch = "wasm32"))]
pulls!(dialog_peer::Peer<dialog_storage::provider::storage::NativeSpace, dialog_peer::Session>);

const BASE: &str = "(claim (:c/n* integer) :xyz.c/n) (claim (:c/up entity) :xyz.c/up)
(claim (:k/r* any) :app.k/r) (claim (:out/in* any) :app.out/in)
(assert (p:1 :c/n* 5)) (assert (p:2 :c/up p:1))
(concept (?x :k/r* ?v) (?x :c/n* ?v))";
/// Closes the cycle: `:k/r*` of an entity is its parent's as well.
const CLOSER: &str = "(concept (?x :k/r* ?v) (?x :c/up ?y) (?y :k/r* ?v))";
/// Asks for what was deduced.
const READER: &str = "(deduce (?x :out/in* ?v)
  (_ claim/many {:the :app.k/r :of ?x :is ?v :deduced true}))";
/// Names the layer: the relation is read as a bare read reads it.
const CONSTANT: &str = "(deduce (?x :out/in* ?v) (?x :k/r* ?v :in :memory))";
/// Picks one value of the relation, from outside its cycle.
const PICK: &str = "(deduce (?x :out/in* ?v) (?x :k/r* (max ?v)))";
const RELATION: &str = "(select (?x :k/r* ?v))";
const OUT: &str = "(select (?x :out/in* ?v))";
const ERRORS: &str = "(claim (:rule/error* text) :dialog.rule/error) (select (?r :rule/error* ?v))";
const ONE: &str = "(p:1 :k/r* 5)";
const BOTH: [&str; 2] = [ONE, "(p:2 :k/r* 5)"];

/// What refuses or reports the reader names the relation and what is asked of
/// it.
fn names_the_read(said: &str) {
    for part in ["app.k/r", "deduced", "cycle"] {
        assert!(said.contains(part), "`{part}` is not in: {said}");
    }
}

/// `last` is refused where it is saved after `first`, and writes nothing:
/// the replica answers and reports as before it.
async fn refuses_the_last<E: Writer>(
    mut notebook: Notebook<E>,
    first: &str,
    last: &str,
    relation: &[&str],
) -> Result<()> {
    notebook.submit(&format!("{BASE} {first}")).await?;
    let out = notebook.submit(OUT).await?.0;
    // Not `submit`: a commit that refuses a rule names it by its identity.
    match notebook.submitted(last).await {
        Ok(answered) => panic!("{last} after {first} is accepted: {answered:?}"),
        Err(error) => names_the_read(&format!("{error:#}")),
    }
    assert_eq!(notebook.submit(RELATION).await?.0, relation);
    assert_eq!(notebook.submit(OUT).await?.0, out);
    assert_eq!(notebook.submit(ERRORS).await?.0, Vec::<String>::new());
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_asking_a_cycle_what_was_deduced_at_the_save() -> Result<()> {
    refuses_the_last(Notebook::open().await?, CLOSER, READER, &BOTH).await
}

#[dialog_common::test]
async fn it_refuses_the_rule_closing_a_cycle_a_stored_rule_asks() -> Result<()> {
    refuses_the_last(Notebook::open().await?, READER, CLOSER, &[ONE]).await
}

#[dialog_common::test]
async fn it_refuses_both_in_one_document() -> Result<()> {
    for both in [format!("{CLOSER} {READER}"), format!("{READER} {CLOSER}")] {
        refuses_the_last(Notebook::open().await?, "", &both, &[ONE]).await?;
    }
    Ok(())
}

/// `:in :memory` finds what is derived, and a pick outside the cycle is made
/// once it is derived, so each is accepted, and answers.
#[dialog_common::test]
async fn it_accepts_a_named_layer_of_a_cycle_and_a_pick() -> Result<()> {
    for reader in [CONSTANT, PICK] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!("{BASE} {CLOSER} {reader}"))
            .await?;
        assert_eq!(
            notebook.submit(OUT).await?.0,
            ["(p:1 :out/in* 5)", "(p:2 :out/in* 5)"],
            "{reader}"
        );
        assert_eq!(notebook.submit(ERRORS).await?.0, Vec::<String>::new());
    }
    Ok(())
}

/// A one-valued relation a thing takes from its parent (#1448) is on a cycle
/// too: asked what was deduced it is refused, and it answers as before.
#[dialog_common::test]
async fn it_refuses_asking_whether_a_value_taken_from_a_parent_was_deduced() -> Result<()> {
    let base = "(claim (:p/lo integer) :app.p/lo) (claim (:p/up entity) :app.p/up)
        (claim (:k/a integer) :app.k/a) (claim (:k/in* any) :app.k/in)
        (assert (p:1 :p/lo 3)) (assert (p:2 :p/up p:1))
        (deduce (?p :k/a ?t) (?p :p/lo ?t))";
    let step = "(deduce (?p :k/a ?t) (?p :p/up ?q) (?q :k/a ?t))";
    let reader = "(deduce (?p :k/in* ?t)
        (_ claim/many {:the :app.k/a :of ?p :is ?t :deduced true}))";
    let values = "(select (?p :k/a ?v))";
    for (first, last, rows) in [
        (step, reader, &["(p:1 :k/a 3)", "(p:2 :k/a 3)"][..]),
        (reader, step, &["(p:1 :k/a 3)"]),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(&format!("{base} {first}")).await?;
        match notebook.submitted(last).await {
            Ok(answered) => panic!("{last} after {first} is accepted: {answered:?}"),
            Err(error) => {
                let said = format!("{error:#}");
                assert!(
                    said.contains("app.k/a") && said.contains("deduced"),
                    "{said}"
                );
            }
        }
        assert_eq!(notebook.submit(values).await?.0, rows);
        assert_eq!(notebook.submit(ERRORS).await?.0, Vec::<String>::new());
    }
    Ok(())
}

/// One branch saves `ours` and the other `theirs`, each sound alone, and
/// ours pulls theirs.
async fn sets_the_reader_aside<E: Writer + Pulls>(
    mut here: Notebook<E>,
    mut there: Notebook<E>,
    ours: &str,
    theirs: &str,
) -> Result<()> {
    here.submit(&format!("{BASE} {ours}")).await?;
    there.submit(&format!("{BASE} {theirs}")).await?;
    here.operator.pulls(&here.branch, &there.branch).await?;
    assert_eq!(here.submit(RELATION).await?.0, BOTH);
    let (rows, diagnostics) = here.submit(OUT).await?;
    assert_eq!(rows, Vec::<String>::new());
    let [left_out] = diagnostics.as_slice() else {
        panic!("the select says which rule it left out: {diagnostics:?}");
    };
    names_the_read(&left_out.message);
    let errors = here.submit(ERRORS).await?.0;
    let [error] = errors.as_slice() else {
        panic!("the reader alone is set aside: {errors:?}");
    };
    names_the_read(error);
    Ok(())
}

#[dialog_common::test]
async fn it_sets_a_rule_asking_a_cycle_a_pull_brings_aside() -> Result<()> {
    for (ours, theirs) in [(CLOSER, READER), (READER, CLOSER)] {
        let (here, there) = Notebook::open_two().await?;
        sets_the_reader_aside(here, there, ours, theirs).await?;
    }
    Ok(())
}

const LINKS: &str = "(claim (:d/link* entity) :app.d/link) (claim (:o/reach* entity) :app.o/reach)
(claim (:o/via* entity) :app.o/via)
(assert (n:1 :d/link* n:2)) (assert (n:2 :d/link* n:3))
(deduce (?x :o/reach* ?v) (?x :d/link* ?v))";
const REACH: &str = "(select (?x :o/reach* ?v))";
/// What the rule of `LINKS` gives alone, and with a recursive one.
const HOPS: [&str; 2] = ["(n:1 :o/reach* n:2)", "(n:2 :o/reach* n:3)"];
const PATHS: [&str; 3] = [HOPS[0], "(n:1 :o/reach* n:3)", HOPS[1]];

/// The members that ask of a relation, `reach` or `via`, what the rows of
/// a cycle do not keep: one value by an order, or whether it was deduced. A cause is not spelled in the notation. `claim/one` never failed
/// a read: it is set aside as an absence test is, and its refusal is one with
/// theirs (#1563).
fn asking(relation: &str) -> Vec<String> {
    vec![
        format!("(?x :d/link* ?y) (?y :o/{relation}* (max ?v))"),
        format!(
            "(?x :d/link* ?y) (_ claim/many {{:the :app.o/{relation} :of ?y :is ?v :deduced true}})"
        ),
    ]
}

/// Each asking member is refused in the rule that closes its own cycle, and
/// nothing is written: the relation answers and reports as before.
#[dialog_common::test]
async fn it_refuses_a_member_asking_its_own_cycle_what_no_row_keeps() -> Result<()> {
    let mut wrong = Vec::new();
    for body in asking("reach") {
        let mut notebook = Notebook::open().await?;
        notebook.submit(LINKS).await?;
        match notebook
            .submitted(&format!("(deduce (?x :o/reach* ?v) {body})"))
            .await
        {
            Ok(_) => wrong.push(format!("{body} is accepted")),
            Err(error) => {
                let said = format!("{error:#}");
                if !said.contains("o/reach") || !said.contains("cycle") {
                    wrong.push(format!("{body}: {said}"));
                }
            }
        }
        match notebook.submit(REACH).await {
            Ok((rows, _)) if rows == HOPS => {}
            other => wrong.push(format!("{body}, read after: {other:?}")),
        }
        let errors = notebook.submit(ERRORS).await?.0;
        if !errors.is_empty() {
            wrong.push(format!("{body}, reported: {errors:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A member of the cycle that asks for nothing answers every path. One that
/// reads the stored facts alone, as `:deduced false` or by binding a layer,
/// which nothing derived is in, reads no row of the cycle.
#[dialog_common::test]
async fn it_accepts_a_member_of_a_cycle_that_asks_for_nothing() -> Result<()> {
    for (member, rows) in [
        ("(?y :o/reach* ?v)", &PATHS[..]),
        ("(?y :o/reach* ?v :in _)", &PATHS),
        ("(?y :o/reach* ?v :in :memory)", &PATHS),
        ("(?y :o/reach* ?v :in ?l)", &HOPS),
        ("(?y :o/reach* ?v :in :session)", &HOPS),
        ("(?y :o/reach* (max ?v) :in :session)", &HOPS),
        ("(_ claim/many {:the :app.o/reach :of ?y :is ?v})", &PATHS),
        (
            "(_ claim/many {:the :app.o/reach :of ?y :is ?v :deduced false})",
            &HOPS,
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!(
                "{LINKS} (deduce (?x :o/reach* ?v) (?x :d/link* ?y) {member})"
            ))
            .await?;
        assert_eq!(notebook.submit(REACH).await?.0, rows, "{member}");
        assert_eq!(notebook.submit(ERRORS).await?.0, Vec::<String>::new());
    }
    Ok(())
}

/// A member that binds whether a fact was deduced, for the head to conclude,
/// is refused at the save or answers: what is accepted never fails a read.
#[dialog_common::test]
async fn it_never_fails_a_read_for_whether_a_fact_was_deduced() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&LINKS.replace("(:o/reach* entity)", "(:o/reach* any)"))
        .await?;
    let saved = notebook
        .submitted(
            "(deduce (?x :o/reach* ?d) (?x :d/link* ?y)
               (_ claim/many {:the :app.o/reach :of ?y :is ?v :deduced ?d}))",
        )
        .await;
    let read = notebook.submit(REACH).await;
    let Ok((rows, _)) = &read else {
        panic!("saved as {saved:?}, read as {read:?}");
    };
    if saved.is_err() {
        assert_eq!(rows, &HOPS);
    } else {
        assert!(
            rows.contains(&"(n:1 :o/reach* true)".to_string()),
            "{rows:?}"
        );
    }
    Ok(())
}

const VIA: &str = "(deduce (?x :o/via* ?v) (?x :o/reach* ?v))";

/// What is wrong once `here`, which saved `ours`, pulls `there`, which saved
/// `theirs`: the rule whose member asks is set aside and reported, and the
/// relation answers what the others give.
async fn wrong_after_a_pull<E: Writer + Pulls>(
    mut here: Notebook<E>,
    mut there: Notebook<E>,
    ours: &str,
    theirs: &str,
) -> Result<Vec<String>> {
    let mut wrong = Vec::new();
    here.submit(&format!("{LINKS} {ours}")).await?;
    there.submit(&format!("{LINKS} {theirs}")).await?;
    here.operator.pulls(&here.branch, &there.branch).await?;
    match here.submit(REACH).await {
        Ok((rows, _)) if rows == HOPS => {}
        other => wrong.push(format!("{ours} pulling {theirs}: {other:?}")),
    }
    let errors = here.submit(ERRORS).await?.0;
    if errors.len() != 1 {
        wrong.push(format!("{ours} pulling {theirs}, reported: {errors:?}"));
    }
    Ok(wrong)
}

/// Two rules, each sound where it is saved, close a cycle once pulled
/// together, whichever side held the one that asks.
#[dialog_common::test]
async fn it_sets_a_member_asking_its_cycle_aside_after_a_pull() -> Result<()> {
    let mut wrong = Vec::new();
    for body in asking("via") {
        let asks = format!("(deduce (?x :o/reach* ?v) {body})");
        for (ours, theirs) in [(VIA, asks.as_str()), (asks.as_str(), VIA)] {
            let (here, there) = Notebook::open_two().await?;
            wrong.extend(wrong_after_a_pull(here, there, ours, theirs).await?);
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_sets_a_member_asking_its_cycle_aside_after_a_pull` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_a_member_asking_its_cycle_aside_on_the_filesystem() -> Result<()> {
    let mut wrong = Vec::new();
    for body in asking("via") {
        let asks = format!("(deduce (?x :o/reach* ?v) {body})");
        for (ours, theirs) in [(VIA, asks.as_str()), (asks.as_str(), VIA)] {
            let root = tempfile::tempdir()?;
            let (session, opened) =
                support::filesystem::branches(root.path(), &["here", "there"]).await?;
            let [here, there] = <[_; 2]>::try_from(opened).expect("two branches");
            let here = Notebook::on(session.clone(), here)?;
            let there = Notebook::on(session, there)?;
            wrong.extend(wrong_after_a_pull(here, there, ours, theirs).await?);
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Native only: the filesystem provider is not built for the web, where the
/// tests above cover the same on the volatile one.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_and_sets_aside_the_same_on_the_filesystem() -> Result<()> {
    for (first, last, relation) in [(CLOSER, READER, &BOTH[..]), (READER, CLOSER, &[ONE][..])] {
        let root = tempfile::tempdir()?;
        let (session, branch) = support::filesystem::branch(root.path()).await?;
        refuses_the_last(Notebook::on(session, branch)?, first, last, relation).await?;
    }
    for (ours, theirs) in [(CLOSER, READER), (READER, CLOSER)] {
        let root = tempfile::tempdir()?;
        let (session, opened) =
            support::filesystem::branches(root.path(), &["here", "there"]).await?;
        let [here, there] = <[_; 2]>::try_from(opened).expect("two branches");
        let here = Notebook::on(session.clone(), here)?;
        sets_the_reader_aside(here, Notebook::on(session, there)?, ours, theirs).await?;
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
