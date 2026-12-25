//! A read that says which layer it answers from, joined on its value.
//!
//! `(t:3 s/v ?k) :in ?l` answers one winner for each layer that holds the
//! cell, in the order the layers' first claims of it are met, and a merge
//! join steps through its inputs in the order of the variable they share.
//! A layer that holds a claim its winner beats is met at the beaten one,
//! so the winners came out of order, and whether the next premise found
//! both hung on whether the two were merged. The sizes of their ranges
//! decide that: facts that have nothing to do with the query changed its
//! answer (#1334).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::Entity;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::optional::OptionalAttributeQuery;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeQuery, Cardinality, Premise, Proposition, Statement as _, Term, the};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{LayerDeclaration, LayerType, Stack, session_layer};

/// How many facts that no premise reads each layer is given, one by one.
const UNRELATED: u64 = 57;

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

fn fact(the: Relation, of: &str, is: &str) -> AttributeStatement {
    AttributeStatement {
        the,
        of: entity(of),
        is: dialog_corpus::Value::Entity(entity(is)),
        cardinality: Some(Cardinality::One),
    }
}

/// `(t:3 s/v ?k) :in ?l`, one value.
fn chosen() -> Premise {
    Premise::Assert(Proposition::Attribute(Box::new(
        AttributeQuery::new(
            Term::from(the!("s/v")),
            Term::from(entity("t:3")),
            Term::var("k"),
            Term::blank(),
            Some(Cardinality::One),
        )
        .with_layer(Term::var("l")),
    )))
}

/// `(?k p/b ?o)`, required or not.
fn held(optional: bool, cardinality: Cardinality) -> Premise {
    let the = Term::from(the!("p/b"));
    let (of, is) = (Term::var("k"), Term::var("o"));
    Premise::Assert(if optional {
        Proposition::OptionalAttribute(Box::new(OptionalAttributeQuery::new(
            the,
            of,
            is,
            Term::blank(),
            Some(cardinality),
        )))
    } else {
        Proposition::Attribute(Box::new(AttributeQuery::new(
            the,
            of,
            is,
            Term::blank(),
            Some(cardinality),
        )))
    })
}

/// Every spelling of the query: the second premise required or optional,
/// of one value or of many, the premises in either order.
fn spellings() -> Result<Vec<(String, PremiseQuery)>> {
    let mut spellings = Vec::new();
    for optional in [false, true] {
        for cardinality in [Cardinality::One, Cardinality::Many] {
            for swapped in [false, true] {
                let mut premises = vec![chosen(), held(optional, cardinality)];
                if swapped {
                    premises.reverse();
                }
                spellings.push((
                    format!("optional {optional}, {cardinality:?}, swapped {swapped}"),
                    PremiseQuery::new(premises, ["k", "o"])?,
                ));
            }
        }
    }
    Ok(spellings)
}

fn told(rows: &[PremiseRow]) -> Vec<String> {
    let mut told: Vec<String> = rows
        .iter()
        .map(|row| format!("{:?} {:?}", row.get("k"), row.get("o")))
        .collect();
    told.sort();
    told
}

/// `s/v` of `t:3` is `t:3` in `memory:notes`, which also holds the claim
/// of `t:1` that it beats where `beats` says so, and another in
/// `session:`.
async fn scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    unrelated_in: &Entity,
    beats: bool,
) -> Result<()> {
    let notes = entity("memory:notes");
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes.clone(), LayerType::Branch))
        .assert(fact(the!("p/b"), "t:1", "o:1"))
        .assert(fact(the!("p/b"), "t:2", "o:2"))
        .assert(fact(the!("p/b"), "t:3", "o:3"))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let stack: Stack = branch.stack().perform(operator).await?;
    let mut claims = Vec::new();
    if beats {
        claims.push("t:1");
    }
    claims.push("t:3");
    for is in claims {
        let claim = AttributeStatement {
            cardinality: Some(Cardinality::Many),
            ..fact(the!("s/v"), "t:3", is)
        };
        stack
            .transaction()
            .assert(claim.at(notes.clone()))
            .commit()
            .publish()
            .perform(operator)
            .await?;
    }
    let (beside, held) = if beats {
        ("t:2", "o:2")
    } else {
        ("t:1", "o:1")
    };
    stack
        .transaction()
        .assert(fact(the!("s/v"), "t:3", beside).at(session_layer()))
        .commit()
        .publish()
        .perform(operator)
        .await?;

    let pair = |k: &str, o: &str| {
        let value = |text: &str| Some(dialog_corpus::Value::Entity(entity(text)));
        format!("{:?} {:?}", value(k), value(o))
    };
    let expected = vec![pair(beside, held), pair("t:3", "o:3")];
    let spellings = spellings()?;
    let mut lost = Vec::new();
    for unrelated in 0..=UNRELATED {
        if unrelated > 0 {
            let of = entity(&format!("u:{unrelated}"));
            stack
                .transaction()
                .assert(the!("u/u").of(of).is(unrelated).at(unrelated_in.clone()))
                .commit()
                .publish()
                .perform(operator)
                .await?;
        }
        for (spelling, query) in &spellings {
            let rows: Vec<PremiseRow> = stack
                .query()
                .select(query.clone())
                .perform(operator)
                .try_vec()
                .await?;
            if told(&rows) != expected {
                lost.push(format!("asked, {spelling}, {unrelated}: {:?}", told(&rows)));
            }
            let mut live = stack.subscribe(query.clone());
            stack.settle(operator).await?;
            let rows: Vec<PremiseRow> = live
                .poll()
                .into_iter()
                .flat_map(|delta| delta.asserted)
                .collect();
            if told(&rows) != expected {
                lost.push(format!("live, {spelling}, {unrelated}: {:?}", told(&rows)));
            }
        }
    }
    assert!(
        lost.is_empty(),
        "beats {beats}, unrelated facts in {unrelated_in}: {lost:#?}"
    );
    Ok(())
}

/// The layers the unrelated facts are written into.
fn layers() -> [Entity; 3] {
    [entity("memory:"), entity("memory:notes"), session_layer()]
}

#[dialog_common::test]
async fn it_keeps_each_layers_value_whatever_else_a_layer_holds() -> Result<()> {
    for layer in layers() {
        for beats in [false, true] {
            let (operator, peer) = test_session_with_peer().await;
            scenario(&operator, &peer, &layer, beats).await?;
        }
    }
    Ok(())
}

/// As the case above, on the filesystem provider. In the browser a peer
/// is kept in IndexedDB, and the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_each_layers_value_whatever_else_a_layer_holds_on_a_filesystem_branch()
-> Result<()> {
    for layer in layers() {
        for beats in [false, true] {
            let root = tempfile::tempdir()?;
            let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
            scenario(&operator, &peer, &layer, beats).await?;
        }
    }
    Ok(())
}
