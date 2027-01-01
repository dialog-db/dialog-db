//! What a new entry of a list costs a live query that shows a part of the
//! list: the rows of the one message it names, however long the list is and
//! however much of it is shown.
//!
//! A change of an entry is answered by asking for the message's row again,
//! and that asks under which keys the list holds the message. The claims of
//! the list answer it, and so do the claims of the message, which are few.

use anyhow::{Context as _, Result};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::attribute::query::only::AttributeQueryOnly;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::Output as _;
use dialog_query::{Any, Cardinality, Entity, Statement as _, Term, Value};
use dialog_repository::{LayerDeclaration, LayerType};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CONCEPTS: &str = "
    (concept :l/log :the eg.l.log :as {text entity})
    (concept :m/text :the eg.m/text :as text)
    (concept :m/number :the eg.m/number :as integer)
    (concept :p/from :the eg.p/from :as text)
    (concept :o/row :the xyz.o/row :as {:t text :n integer})
";

/// The messages of the list from the key that a fact holds, as a page keeps
/// the place it was scrolled to.
const SHOWN: &str = "
    (rule (deduce (?m :o/row* {:t ?t :n ?n}))
      (page:1 :p/from ?from)
      (log:0 :l/log {?key ?m})
      (?key >= ?from)
      (?m :m/text ?t)
      (?m :m/number ?n))
";

/// The facts of a message, and its entry in the list.
fn message(at: usize) -> String {
    format!(
        r#"(assert (m:{at} :m/text "t{at}")) (assert (m:{at} :m/number {at}))
           (assert (log:0 :l/log {{"k{at:05}" m:{at}}}))"#
    )
}

/// The rows that a live query reads for each of three new messages, where it
/// shows the last `shown` of `listed`.
async fn reads(listed: usize, shown: usize) -> Result<Vec<usize>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPTS).await?;
    for start in (0..listed).step_by(200) {
        let messages: Vec<String> = (start..listed.min(start + 200)).map(message).collect();
        notebook.submit(&messages.join("\n")).await?;
    }
    let from = listed - shown;
    notebook
        .submit(&format!(
            r#"(assert (page:1 :p/from "k{from:05}")) {SHOWN}"#
        ))
        .await?;

    let asked = format!("{CONCEPTS} (select (?m :o/row* {{:t ?t :n ?n}}))");
    let checked = check(&Analyzer::new()?, &asked);
    assert_eq!(checked.refusals().next(), None);
    let query = checked.steps().iter().find_map(|step| match step {
        Step::Query(query) => Some((**query).clone()),
        _ => None,
    });
    let query = query.context("a select")?;
    for rule in query.laid.iter().chain(&query.rule) {
        notebook.branch.overlay().assert(rule)?;
    }
    let mut live = notebook.branch.subscribe(query.select.clone()).counting();
    live.poll(&notebook.operator).await?;
    assert_eq!(live.results().len(), shown);

    let mut reads = Vec::new();
    for new in 0..3 {
        notebook.submit(&message(listed + new)).await?;
        let before = live.rows_read().context("counted")?;
        live.poll(&notebook.operator).await?;
        reads.push(live.rows_read().context("counted")? - before);
        assert_eq!(live.results().len(), shown + new + 1);
    }
    Ok(reads)
}

/// Before the claims of the message were read beside those of the list, each
/// new message read every entry of the list: 405 rows for the first of these.
///
/// Of a window that is few entries long the list is read, a few rows, and of a
/// longer one the claims of the message, once so many entries were read: never
/// more, however long the list or the window.
#[dialog_common::test]
async fn it_reads_the_same_rows_for_a_new_entry_whatever_a_live_window_holds() -> Result<()> {
    for (listed, shown, rows) in [
        (400, 2, [7, 8, 9]),
        (1_600, 2, [7, 8, 9]),
        (400, 100, [73, 73, 73]),
        (400, 300, [73, 73, 73]),
    ] {
        assert_eq!(reads(listed, shown).await?, rows, "{shown} of {listed}");
    }
    Ok(())
}

/// Which keys a list holds a message under, through a stack: what a read of
/// every entry says of that message, after each write into the primary, the
/// session or a layer beside it, and after each retraction there.
#[dialog_common::test]
async fn it_finds_an_entry_by_its_message_in_every_layer() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    branch
        .transact(async |transaction| {
            let layer = LayerDeclaration::new("memory:a".parse()?, LayerType::Branch);
            Ok::<_, anyhow::Error>(transaction.assert(layer))
        })
        .perform(&env)
        .await?;
    branch.refresh(&env).await?;
    let stack = branch.stack().perform(&env).await?;

    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut below = |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 11) % bound
    };
    let message = |at: u64| Ok::<_, anyhow::Error>(Value::Entity(format!("m:{at}").parse()?));
    let entry = |key: u64, at: u64, cardinality| {
        Ok::<_, anyhow::Error>(AttributeStatement {
            the: format!("eg.l.log/k{key:03}").parse()?,
            of: "log:0".parse()?,
            is: message(at)?,
            cardinality: Some(cardinality),
        })
    };
    let places = [None, Some("session:state"), Some("memory:a")];
    let mut told: Vec<(AttributeStatement, Option<Entity>)> = Vec::new();
    let (mut found, mut gone) = (0, 0);
    for round in 0..16 {
        let mut writes = stack.transaction();
        // Many entries first, more than are read before the message's claims.
        for _ in 0..if round == 0 { 240 } else { 12 } {
            let back = round > 0 && below(2) == 0;
            let (fact, place) = if back {
                gone += 1;
                told.swap_remove(below(told.len() as u64) as usize)
            } else {
                let cardinality = [Cardinality::One, Cardinality::Many][below(2) as usize];
                let place = places[below(3) as usize].map(str::parse).transpose()?;
                (entry(below(200), below(40), cardinality)?, place)
            };
            writes = match (back, place.clone()) {
                (true, None) => writes.retract(fact.clone()),
                (true, Some(place)) => writes.retract(fact.clone().at(place)),
                (false, None) => writes.assert(fact.clone()),
                (false, Some(place)) => writes.assert(fact.clone().at(place)),
            };
            if !back {
                told.push((fact, place));
            }
        }
        writes.commit().publish().perform(&env).await?;

        for layer in [None, Some("session:state"), Some("memory:a")] {
            let read = async |is: Term<Any>| {
                let mut query = AttributeQueryOnly::new(
                    Term::var("the"),
                    Term::from("log:0".parse::<Entity>()?),
                    is,
                    Term::blank(),
                );
                if let Some(layer) = layer {
                    query = query.with_layer(Term::from(layer.parse::<Entity>()?));
                }
                let rows = stack.query().select(query).perform(&env).try_vec().await?;
                Ok::<_, anyhow::Error>(rows)
            };
            let every = read(Term::var("is")).await?;
            for at in 0..41 {
                let is = message(at)?;
                let expected: Vec<_> = (every.iter())
                    .filter(|claim| *claim.is() == is)
                    .map(|claim| claim.the().clone())
                    .collect();
                let answered: Vec<_> = (read(Term::Constant(is)).await?.iter())
                    .map(|claim| claim.the().clone())
                    .collect();
                assert_eq!(answered, expected, "m:{at} in {layer:?} after {round}");
                found += answered.len();
            }
        }
    }
    assert!(
        found > 1_000 && gone > 40,
        "{found} found, {gone} taken back"
    );
    Ok(())
}
