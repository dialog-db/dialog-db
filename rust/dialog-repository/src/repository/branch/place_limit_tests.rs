//! A decimal past the place limit (`MAX_DECIMAL_PLACES`) is a number no
//! commit writes. A replica can still hold one a peer stored, and that
//! must not stop it from opening or reading. These tests store such a
//! number through the path a peer's data takes, as raw index entries past
//! every check a write makes, and pin what each read answers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{
    AttributeKey, Datum, Entity, EntityKey, Fact, Instruction, MAX_DECIMAL_PLACES, State, Value,
    ValueKey,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::descriptor::ConceptDescriptor;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::{AttributeStatement, InductiveRule, Parameters, Term, the};
use futures_util::stream;
use serde_json::json;

use crate::Branch;
use crate::helpers::test_repo;

/// `-0.4` followed by zeros and a final `1`, `places` places in all.
fn decimal(places: usize) -> Result<Value> {
    Ok(Value::Decimal(
        format!("-0.4{}1", "0".repeat(places - 2)).parse()?,
    ))
}

fn limit() -> Result<usize> {
    Ok(usize::try_from(MAX_DECIMAL_PLACES)?)
}

/// Stores `facts` as a peer would: raw index entries, past every check a
/// local write makes.
async fn store_as_peer<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    facts: Vec<Fact>,
) -> Result<()> {
    let manifest = dialog_search_tree::Manifest::default();
    let mut entries = Vec::new();
    for fact in facts {
        let datum = State::Added(Datum::for_fact(&fact));
        for key in [
            EntityKey::from_fact(&fact, &manifest).into_key(),
            AttributeKey::from_fact(&fact, &manifest).into_key(),
            ValueKey::from_fact(&fact, &manifest).into_key(),
        ] {
            entries.push((key, datum.clone()));
        }
    }
    branch
        .commit(stream::iter(Vec::<Instruction>::new()))
        .with_entries(entries)
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Stores `fact` as a peer would, as raw index entries, standing at the
/// version after the branch's head: the newest claim of its cell.
async fn store_newer_as_peer<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    fact: Fact,
) -> Result<()> {
    let manifest = dialog_search_tree::Manifest::default();
    let mut datum = Datum::for_fact(&fact);
    datum.absorb_versions([&super::undecodable_tests::next_version(branch)?]);
    let entries = [
        EntityKey::from_fact(&fact, &manifest).into_key(),
        AttributeKey::from_fact(&fact, &manifest).into_key(),
        ValueKey::from_fact(&fact, &manifest).into_key(),
    ]
    .into_iter()
    .map(|key| (key, State::Added(datum.clone())))
    .collect();
    branch
        .commit(stream::iter(Vec::<Instruction>::new()))
        .with_entries(entries)
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

/// The values a read of `the` declared `declared` (none for no type)
/// answers, read many.
async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    declared: Option<&str>,
) -> Result<Vec<Value>> {
    read_under(branch, session, the, declared, "many").await
}

/// [`read`] under `cardinality`.
async fn read_under<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    declared: Option<&str>,
    cardinality: &str,
) -> Result<Vec<Value>> {
    let mut field = json!({ "the": the, "cardinality": cardinality });
    if let Some(declared) = declared {
        field["as"] = declared.into();
    }
    let predicate: ConceptDescriptor =
        serde_json::from_value(json!({ "with": { "value": field } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    let rows = branch
        .query()
        .select(ConceptQuery { predicate, terms })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| row.source().value_of("value").cloned())
        .collect())
}

/// Whether `values` holds exactly the numbers `expected`, in any order.
fn same_numbers(values: &[Value], expected: &[Value]) -> bool {
    values.len() == expected.len()
        && expected
            .iter()
            .all(|number| values.iter().any(|value| value.same_number(number)))
}

/// A peer's decimal past the place limit leaves the replica open and its
/// other facts readable. Every decimal and integer read omits it,
/// `decimal:` among them, while one at the limit beside it reads exactly
/// (floored for `decimal:2` and `integer:`). A float read and a read
/// with no type still see it.
#[dialog_common::test]
async fn a_peer_decimal_past_the_place_limit_is_omitted_by_decimal_and_integer_reads() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    // A few places past the limit: one past it still adds within the
    // arithmetic work limit, which would hide a failing sum.
    let (past, at) = (decimal(limit()? + 5)?, decimal(limit()?)?);
    let price = Value::Decimal("4.369".parse()?);
    let fact = |the: &str, is: Value| -> Result<Fact> {
        Ok(Fact {
            the: the.parse()?,
            of: Entity::new()?,
            is,
        })
    };
    store_as_peer(
        &branch,
        &session,
        vec![
            fact("item/size", past.clone())?,
            fact("item/size", at.clone())?,
            fact("item/size", price.clone())?,
            fact("item/name", Value::String("Oat milk".into()))?,
        ],
    )
    .await?;

    // The replica opens again over it.
    let branch = repo.branch("main").open().perform(&session).await?;
    assert_eq!(
        read(&branch, &session, "item/name", Some("text:")).await?,
        vec![Value::String("Oat milk".into())],
        "an unrelated fact reads as before"
    );
    let floored = |text: &str| -> Result<Value> { Ok(Value::Decimal(text.parse()?)) };
    for (declared, expected) in [
        ("decimal:", vec![at.clone(), price.clone()]),
        ("decimal:2", vec![floored("-0.41")?, floored("4.36")?]),
        ("integer:", vec![Value::SignedInt(-1), Value::SignedInt(4)]),
    ] {
        let read = read(&branch, &session, "item/size", Some(declared)).await?;
        assert!(same_numbers(&read, &expected), "{declared}: {read:?}");
    }
    for declared in [Some("float:"), None] {
        let read = read(&branch, &session, "item/size", declared).await?;
        assert_eq!(read.len(), 3, "{declared:?} sees every number: {read:?}");
    }
    Ok(())
}

/// A rule that copies a peer's decimal past the place limit into a fact
/// of its own does not stop the replica committing: the commit that fires
/// it lands, the copy lands as a peer's number would, and a `decimal:`
/// read omits it while a read with no type sees it. Refusing the commit
/// instead would refuse every later one, since the peer's fact stays in
/// the induction lag. A later, unrelated commit lands too.
#[dialog_common::test]
async fn a_rule_copying_a_peer_decimal_past_the_place_limit_does_not_block_commits() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let copy: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "n": { "the": "copy/n", "cardinality": "many" } } },
        "when": [
            {
                "assert": { "with": { "item": { "the": "cmd/item", "as": "entity:" } } },
                "where": { "item": { "?": { "name": "this" } } }
            },
            {
                "assert": { "with": { "n": { "the": "source/n", "cardinality": "many" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "n": { "?": { "name": "n" } }
                }
            }
        ]
    }))?;
    branch
        .transaction()
        .assert(copy)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    let (far, near) = (Entity::new()?, Entity::new()?);
    let source = |of: &Entity, is: Value| -> Result<Fact> {
        Ok(Fact {
            the: "source/n".parse()?,
            of: of.clone(),
            is,
        })
    };
    store_as_peer(
        &branch,
        &session,
        vec![
            source(&far, decimal(limit()? + 5)?)?,
            source(&near, decimal(limit()?)?)?,
        ],
    )
    .await?;
    let fire = |item: &Entity| -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            the: the!("cmd/item"),
            of: Entity::new()?,
            is: Value::Entity(item.clone()),
            cardinality: None,
        })
    };

    for item in [&far, &near] {
        branch
            .transaction()
            .assert(fire(item)?)
            .commit()
            .publish()
            .perform(&session)
            .await?;
    }
    branch.refresh(&session).await?;
    let copied = read(&branch, &session, "copy/n", None).await?;
    assert!(
        same_numbers(&copied, &[decimal(limit()? + 5)?, decimal(limit()?)?]),
        "{copied:?}"
    );
    let read_as_decimal = read(&branch, &session, "copy/n", Some("decimal:")).await?;
    assert!(
        same_numbers(&read_as_decimal, &[decimal(limit()?)?]),
        "{read_as_decimal:?}"
    );
    branch
        .transaction()
        .assert(AttributeStatement {
            the: the!("item/name"),
            of: Entity::new()?,
            is: Value::String("Eggs".into()),
            cardinality: None,
        })
        .commit()
        .publish()
        .perform(&session)
        .await?;
    Ok(())
}

/// Under cardinality one, a read elects the newest claim it can read. A
/// peer's newest claim past the place limit is omitted by a `decimal:`,
/// `decimal:2` and `integer:` read, so the older claim at the limit beneath
/// it answers there, as `natural:8` passes over a newest `300`. A `float:`
/// read and a read with no type elect the newest claim.
#[dialog_common::test]
async fn a_newest_peer_claim_past_the_place_limit_leaves_the_older_claim_to_answer() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let item = Entity::new()?;
    let (past, at) = (decimal(limit()? + 5)?, decimal(limit()?)?);
    branch
        .transaction()
        .assert(AttributeStatement {
            the: the!("item/size"),
            of: item.clone(),
            is: at.clone(),
            cardinality: None,
        })
        .commit()
        .publish()
        .perform(&session)
        .await?;
    store_newer_as_peer(
        &branch,
        &session,
        Fact {
            the: "item/size".parse()?,
            of: item,
            is: past.clone(),
        },
    )
    .await?;

    let floored = |text: &str| -> Result<Value> { Ok(Value::Decimal(text.parse()?)) };
    for (declared, expected) in [
        ("decimal:", at.clone()),
        ("decimal:2", floored("-0.41")?),
        ("integer:", Value::SignedInt(-1)),
    ] {
        let read = read_under(&branch, &session, "item/size", Some(declared), "one").await?;
        assert!(same_numbers(&read, &[expected]), "{declared}: {read:?}");
    }
    for declared in [Some("float:"), None] {
        let read = read_under(&branch, &session, "item/size", declared, "one").await?;
        assert_eq!(read.len(), 1, "{declared:?}: {read:?}");
        assert!(
            !read[0].same_number(&at),
            "{declared:?} elects the newest claim: {read:?}"
        );
    }
    Ok(())
}
