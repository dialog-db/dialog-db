//! A cardinality-one write meets the claim a read elects, and no other
//! (#1426).
//!
//! A cell may hold several numbers. Writing the one the cell already answers
//! with changes nothing, whichever others stand beside it, and a write that
//! does change the cell takes no version of theirs. A `4.3` is not the number
//! 4, though a reader of whole numbers reads it so: a 4 written over it is
//! written.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use dialog_corpus::history::Version;
use dialog_corpus::{Entity, Selector, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::InductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, AttributeStatement, Cardinality, InductiveRule, Relation, Term,
};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, session_layer};

const SIZE: &str = "item/size";

/// The claim that `the` of the item is `is`.
fn claim(the: &str, is: Value, cardinality: Cardinality) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
        of: "id:item".parse()?,
        is,
        cardinality: Some(cardinality),
    })
}

/// A branch whose cell holds `values`, each written by a commit of its own:
/// a read elects the last.
async fn holding<S: PeerSpace>(
    (session, peer): &(Peer<S, Session>, Peer<S>),
    values: &[Value],
) -> Result<Branch> {
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    for value in values {
        write(&branch, session, value, Cardinality::Many).await?;
    }
    Ok(branch)
}

/// Write `value` to the cell in the primary, in a commit of its own.
async fn write<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    value: &Value,
    cardinality: Cardinality,
) -> Result<()> {
    branch
        .transaction()
        .assert(claim(SIZE, value.clone(), cardinality)?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// Every value the cell holds in the primary, with the versions it stands at.
async fn cell<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<BTreeMap<String, BTreeSet<Version>>> {
    let rows: Vec<_> = branch
        .claims()
        .select(Selector::new().the(SIZE.parse()?))
        .perform(session)
        .await?
        .try_collect()
        .await?;
    rows.into_iter()
        .map(|row| {
            let versions = row.versions().copied().collect();
            Ok((format!("{:?}", row.to_owned()?.is), versions))
        })
        .collect()
}

/// Writing the elected number changes nothing, and writing another takes no
/// version of a number that shares its whole part.
async fn meets_the_elected<S: PeerSpace>(peer: &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    let session = &peer.0;
    let (four, more, seven) = (
        Value::UnsignedInt(4),
        Value::Float(4.3),
        Value::UnsignedInt(7),
    );

    // The elected claim is the written number: nothing to write.
    for (values, written) in [
        ([&more, &four], &four),
        ([&four, &more], &more),
        // The same number in another type.
        ([&more, &four], &Value::Float(4.0)),
    ] {
        let branch = holding(peer, &values.map(Value::clone)).await?;
        let (head, before) = (branch.revision(), cell(&branch, session).await?);
        write(&branch, session, written, Cardinality::One).await?;
        assert_eq!(branch.revision(), head, "{values:?}, then {written:?}");
        assert_eq!(cell(&branch, session).await?, before);
    }

    // The elected claim is another number: it goes, and what stands beside
    // it stays as it was. The written number keeps the versions of its own
    // claim and takes none of its neighbour's.
    for (values, elected) in [
        (vec![&more, &four, &seven], &seven),
        (vec![&four, &more, &seven], &seven),
        (vec![&more, &seven, &seven], &seven),
        // A 4 is written over a 4.3, whether or not the cell holds a 4.
        (vec![&four, &more], &more),
        (vec![&more], &more),
    ] {
        let written: Vec<Value> = values.iter().copied().cloned().collect();
        let branch = holding(peer, &written).await?;
        let before = cell(&branch, session).await?;
        write(&branch, session, &four, Cardinality::One).await?;
        let head = branch.revision().expect("the branch has a head").version();
        let mut expected = before.clone();
        expected.remove(&format!("{elected:?}"));
        expected
            .entry(format!("{four:?}"))
            .or_default()
            .insert(head);
        assert_eq!(cell(&branch, session).await?, expected, "{values:?}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_meets_the_elected_number() -> Result<()> {
    meets_the_elected(&test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_meets_the_elected_number_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    meets_the_elected(&filesystem_session_with_peer(root.path()).await?).await
}

/// The same in a session layer: both numbers stay, as they were.
#[dialog_common::test]
async fn it_meets_the_elected_number_of_a_session_layer() -> Result<()> {
    let peer = test_session_with_peer().await;
    let session = &peer.0;
    let branch = holding(&peer, &[]).await?;
    let (four, more) = (Value::UnsignedInt(4), Value::Float(4.3));
    for (value, cardinality) in [
        (&more, Cardinality::Many),
        (&four, Cardinality::Many),
        (&four, Cardinality::One),
    ] {
        branch
            .transaction()
            .assert(claim(SIZE, value.clone(), cardinality)?.at(session_layer()))
            .commit()
            .publish()
            .perform(session)
            .await?;
    }
    let query = AttributeQuery::new(
        Term::from(Relation::from(SIZE.parse::<dialog_corpus::Relation>()?)),
        Term::<Entity>::var("item"),
        Term::<Any>::var("size"),
        Term::blank(),
        None,
    )
    .with_layer(Term::Constant(Value::Entity(session_layer())));
    let held: Vec<dialog_query::Claim> = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let held: BTreeSet<String> = held.iter().map(|claim| format!("{:?}", claim.is)).collect();
    assert_eq!(
        held,
        BTreeSet::from([format!("{four:?}"), format!("{more:?}")])
    );
    Ok(())
}

/// The same when a rule writes: it sets the size an item wants, which is
/// the one the cell answers with, and the claims stay as they were.
#[dialog_common::test]
async fn it_meets_the_elected_number_when_a_rule_writes() -> Result<()> {
    let peer = test_session_with_peer().await;
    let session = &peer.0;
    let (four, more) = (Value::UnsignedInt(4), Value::Float(4.3));
    let branch = holding(&peer, &[more, four.clone()]).await?;
    let rule: InductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "assert!": { "with": {
            "size": { "the": SIZE, "as": "natural:", "cardinality": "one" }
        } },
        "when": [{
            "assert": { "with": { "wants": { "the": "item/wants", "as": "natural:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "wants": { "?": { "name": "size" } }
            }
        }]
    }))?;
    let rule: InductiveRule = rule.compile()?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let before = cell(&branch, session).await?;
    for (wants, moves) in [(four, false), (Value::UnsignedInt(9), true)] {
        branch
            .transaction()
            .assert(claim("item/wants", wants, Cardinality::One)?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        // The second shows that the rule does write.
        assert_eq!(cell(&branch, session).await? != before, moves);
    }
    Ok(())
}
