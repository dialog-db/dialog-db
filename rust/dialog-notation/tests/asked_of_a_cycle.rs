//! A relation derived on a cycle of rules does not keep on its rows whether
//! one was deduced, so a rule of the cycle asking for it, `:deduced true`, or
//! for one value by an order, has no answer (#1429). It is refused where it
//! is saved, with nothing written, whichever of it and the rule closing the
//! cycle comes last. Where a pull brings the two together, no save can refuse
//! either: the last saved is set aside and reported, and every other read
//! answers. Run on the volatile and the filesystem providers.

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

const BASE: &str =
    "(concept :c/n :the xyz.c/n :as integer) (concept :c/up :the xyz.c/up :as entity)
(concept :k/r :the app.k/r :as any) (concept :out/in :the app.out/in :as any)
(assert (p:1 :c/n* 5)) (assert (p:2 :c/up p:1))
(rule (deduce (?x :k/r* ?v)) (?x :c/n* ?v))";
/// Closes the cycle: `:k/r*` of an entity is its parent's as well.
const CLOSER: &str = "(rule (deduce (?x :k/r* ?v)) (?x :c/up ?y) (?y :k/r* ?v))";
/// Asks for what was deduced, from outside the cycle.
const READER: &str = "(rule (deduce (?x :out/in* ?v))
  (_ claim-many {:the :app.k/r :of ?x :is ?v :deduced true}))";
/// Names the layer: the relation is read as a bare read reads it.
const CONSTANT: &str = "(rule (deduce (?x :out/in* ?v)) (?x :k/r* ?v :in :memory))";
/// Picks one value of the relation, from outside its cycle.
const PICK: &str = "(rule (deduce (?x :out/in* ?v)) (?x :k/r* ?v-each) (?v = (max ?v-each)))";
const RELATION: &str = "(select (?x :k/r* ?v))";
const OUT: &str = "(select (?x :out/in* ?v))";
const ERRORS: &str =
    "(concept :rule/error :the dialog.rule/error :as text) (select (?r :rule/error* ?v))";
const BOTH: [&str; 2] = ["(p:1 :k/r* 5)", "(p:2 :k/r* 5)"];

/// A rule outside the cycle that asks is saved, whichever comes last, and the
/// relation it asks of answers.
#[dialog_common::test]
async fn it_keeps_a_rule_asking_a_cycle_from_outside() -> Result<()> {
    for (first, last) in [(CLOSER, READER), (READER, CLOSER)] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(&format!("{BASE} {first}")).await?;
        notebook.submit(last).await?;
        assert_eq!(notebook.submit(RELATION).await?.0, BOTH);
        assert_eq!(notebook.submit(ERRORS).await?.0, Vec::<String>::new());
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

const LINKS: &str =
    "(concept :d/link :the app.d/link :as entity) (concept :o/reach :the app.o/reach :as entity)
(concept :o/via :the app.o/via :as entity)
(assert (n:1 :d/link* n:2)) (assert (n:2 :d/link* n:3))
(rule (deduce (?x :o/reach* ?v)) (?x :d/link* ?v))";
const REACH: &str = "(select (?x :o/reach* ?v))";
/// What the rule of `LINKS` gives alone, and with a recursive one.
const HOPS: [&str; 2] = ["(n:1 :o/reach* n:2)", "(n:2 :o/reach* n:3)"];
const PATHS: [&str; 3] = [HOPS[0], "(n:1 :o/reach* n:3)", HOPS[1]];

/// The members that ask of a relation, `reach` or `via`, what the rows of
/// a cycle do not keep: one value by an order, or whether it was deduced. A cause is not spelled in the notation. `claim-one` never failed
/// a read: it is set aside as an absence test is, and its refusal is one with
/// theirs (#1563).
fn asking(relation: &str) -> Vec<String> {
    vec![
        format!("(?x :d/link* ?y) (?y :o/{relation}* ?v-each) (?v = (max ?v-each))"),
        format!(
            "(?x :d/link* ?y) (_ claim-many {{:the :app.o/{relation} :of ?y :is ?v :deduced true}})"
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
            .submitted(&format!("(rule (deduce (?x :o/reach* ?v)) {body})"))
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

/// So is the rule that closes the cycle over a stored one that asks, and both
/// in one document. Where one is stored, the refusal says how to take it out.
#[dialog_common::test]
async fn it_refuses_the_rule_closing_a_cycle_a_stored_member_asks() -> Result<()> {
    for body in asking("via") {
        let asks = format!("(rule (deduce (?x :o/reach* ?v)) {body})");
        let both = format!("{asks} {VIA}");
        for (first, last) in [(asks.as_str(), VIA), ("", both.as_str())] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(&format!("{LINKS} {first}")).await?;
            let said = match notebook.submitted(last).await {
                Ok(answered) => panic!("{last} after {first} is accepted: {answered:?}"),
                Err(error) => format!("{error:#}"),
            };
            assert!(said.contains("o/via") && said.contains("cycle"), "{said}");
            assert_eq!(notebook.submit(REACH).await?.0, HOPS, "{last}");
            assert_eq!(notebook.submit(ERRORS).await?.0, Vec::<String>::new());
            // What it says to submit takes the stored one out, and then the
            // rule is accepted.
            if first.is_empty() {
                continue;
            }
            let at = said.find("(uninstall deduce:").expect("it says how");
            let form = &said[at..=at + said[at..].find(')').expect("it is closed")];
            notebook.submit(form).await?;
            notebook.submit(last).await?;
        }
    }
    Ok(())
}

/// A member of the cycle that asks for nothing answers every path, also
/// where it binds the layer. One that reads the stored facts alone, by
/// `:deduced false`, or a layer the cycle concludes nothing in, reads no row
/// of the cycle.
#[dialog_common::test]
async fn it_accepts_a_member_of_a_cycle_that_asks_for_nothing() -> Result<()> {
    for (member, rows) in [
        ("(?y :o/reach* ?v)", &PATHS[..]),
        ("(?y :o/reach* ?v :in _)", &PATHS),
        ("(?y :o/reach* ?v :in :memory)", &PATHS),
        ("(?y :o/reach* ?v :in ?l)", &PATHS),
        ("(?y :o/reach* ?v :in :session)", &HOPS),
        (
            "(?y :o/reach* ?v-each :in :session) (?v = (max ?v-each))",
            &HOPS,
        ),
        ("(_ claim-many {:the :app.o/reach :of ?y :is ?v})", &PATHS),
        (
            "(_ claim-many {:the :app.o/reach :of ?y :is ?v :deduced false})",
            &HOPS,
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!(
                "{LINKS} (rule (deduce (?x :o/reach* ?v)) (?x :d/link* ?y) {member})"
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
            "(rule (deduce (?x :o/reach* ?d)) (?x :d/link* ?y)
               (_ claim-many {:the :app.o/reach :of ?y :is ?v :deduced ?d}))",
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

const VIA: &str = "(rule (deduce (?x :o/via* ?v)) (?x :o/reach* ?v))";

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
        let asks = format!("(rule (deduce (?x :o/reach* ?v)) {body})");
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
        let asks = format!("(rule (deduce (?x :o/reach* ?v)) {body})");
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

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
