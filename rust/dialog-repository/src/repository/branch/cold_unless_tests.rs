//! What an `unless` over many rows costs a replica that holds little of the
//! tree. From some number of rows on it reads its relation once for all of
//! them, which is the cheaper way where both have to be fetched. A replica
//! that has just read a fact of each entity often holds the one the `unless`
//! asks for beside it, and then asking for each costs no round trip.

use anyhow::Result;
use dialog_capability::Provider;
use dialog_corpus::{Changes, Entity, FetchBudget, Speculation, Statement as _, Value};
use dialog_peer::helpers::Seed;
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::{Negation, Premise, Proposition, the};
use serde_json::{Value as Json, json};

use super::cold_lookup_tests::{fact, replica_of};
use crate::helpers::Order;
use crate::{CommitError, LayerDeclaration, LayerType};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// How many documents upstream holds.
const DOCUMENTS: usize = 600;

/// Where the facts the `unless` asks for are, seen from the document's kind.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Seen {
    /// In the leaf that holds the kind.
    Beside,
    /// In another leaf: the listed documents hold many facts between the two.
    Apart,
    /// In another layer.
    Layer,
}

/// What the replica read before the count begins.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Held {
    /// Nothing: the rule reads each listed document's kind first.
    Kinds,
    /// The kinds of every other listed document, and the rule reads none.
    Half,
}

fn document(at: usize) -> String {
    format!("doc:{at:0>5}")
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `the` of `this`, a text or an entity.
fn read(the: &str, kind: &str, this: Json, value: Json) -> Result<Proposition> {
    Ok(serde_json::from_value(json!({
        "assert": { "with": { "value": { "the": the, "as": kind, "cardinality": "many" } } },
        "where": { "this": this, "value": value }
    }))?)
}

/// The listed documents, but those whose kind was seen where `unless`.
fn listed(held: Held, unless: bool) -> Result<PremiseQuery> {
    let item = read("list/item", "entity:", json!("list:1"), var("this"))?;
    let mut premises = vec![Premise::Assert(item)];
    let mut kind = json!("kind");
    if held == Held::Kinds {
        kind = var("kind");
        let own = read("doc/kind", "text:", var("this"), kind.clone())?;
        premises.push(Premise::Assert(own));
    }
    if unless {
        let seen = read("log/seen", "text:", var("this"), kind)?;
        premises.push(Premise::Unless(Negation(seen)));
    }
    Ok(PremiseQuery::new(premises, ["this"])?)
}

/// The kind of the document `at`.
fn kind(at: usize) -> Result<PremiseQuery> {
    let own = read("doc/kind", "text:", json!(document(at)), var("kind"))?;
    Ok(PremiseQuery::new(vec![Premise::Assert(own)], ["kind"])?)
}

/// The round trips of the read over `count` documents, the first time and
/// again, and its rows.
async fn trips(
    (count, seen, held): (usize, Seen, Held),
    unless: bool,
    budget: FetchBudget,
    order: Order,
) -> Result<(Vec<usize>, usize, usize)> {
    let layer: Entity = "memory:one".parse()?;
    let step = DOCUMENTS / count;
    let (env, branch) = replica_of(&Seed::new(1441), async |upstream, operator| {
        let mut facts = Vec::new();
        for at in 0..DOCUMENTS {
            let of = document(at);
            facts.push(fact("doc/body", &of, Value::String(format!("{at:0>300}")))?);
            facts.push(fact("doc/kind", &of, Value::String("kind".into()))?);
            if at % step == 0 && at / step < count {
                let item = Value::Entity(of.parse()?);
                facts.push(fact("list/item", "list:1", item)?);
                for note in 0..(if seen == Seen::Apart { 400 } else { 0 }) {
                    let note = Value::String(format!("{note:0>300}"));
                    facts.push(fact("doc/note", &of, note)?);
                }
            }
            if seen != Seen::Layer && (at / step).is_multiple_of(2) {
                facts.push(fact("log/seen", &of, Value::String("kind".into()))?);
            }
        }
        let facts = facts.into_iter().collect::<Changes>();
        let written = upstream.transaction().integrate(facts).commit();
        written.publish().perform(operator).await?;
        if seen == Seen::Layer {
            upstream
                .transact(|transaction| {
                    let declared = LayerDeclaration::new(layer.clone(), LayerType::Branch);
                    async move { Ok::<_, CommitError>(transaction.assert(declared)) }
                })
                .perform(operator)
                .await?;
            upstream.refresh(operator).await?;
            let stack = upstream.stack().perform(operator).await?;
            let mut transaction = stack.transaction();
            for at in (0..DOCUMENTS).filter(|at| (at / step).is_multiple_of(2)) {
                let of: Entity = document(at).parse()?;
                let seen = the!("log/seen").of(of).is("kind".to_string());
                transaction = transaction.assert(seen.at(layer.clone()));
            }
            transaction.commit().publish().perform(operator).await?;
        }
        Ok(())
    })
    .await?;
    Provider::<Speculation>::execute(&env, ())
        .await
        .set_budget(budget);
    let stack = branch.stack().perform(&env).await?;
    if held == Held::Half {
        for at in (0..count).step_by(2) {
            let source = stack.query();
            source
                .select(kind(at * step)?)
                .perform(&env)
                .try_vec()
                .await?;
        }
    }
    let source = stack.query();
    let read = source.select(listed(held, unless)?).perform(&env).try_vec();
    let (rows, rounds) = env.rounds(order, read).await;
    let rows = rows?.len();
    let read = source.select(listed(held, unless)?).perform(&env).try_vec();
    let (again, repeated) = env.rounds(order, read).await;
    assert_eq!(again?.len(), rows, "the same rows again");
    Ok((rounds, repeated.len(), rows))
}

/// The most round trips and blocks `case` takes, of every order its blocks
/// can be answered in.
async fn most(
    case: (usize, Seen, Held),
    unless: bool,
    budget: FetchBudget,
) -> Result<(usize, usize)> {
    let (mut trips_most, mut blocks_most) = (0, 0);
    for order in Order::ALL {
        let (rounds, again, rows) = trips(case, unless, budget, order).await?;
        assert_eq!(again, 0, "{case:?} asked again fetches nothing");
        let kept = if unless { case.0 / 2 } else { case.0 };
        assert_eq!(rows, kept, "{case:?} unless={unless}");
        trips_most = trips_most.max(rounds.len());
        blocks_most = blocks_most.max(rounds.iter().sum());
    }
    Ok((trips_most, blocks_most))
}

/// The leaves that say each document's kind say whether it was seen, so the
/// `unless` asks for nothing: from the number of rows on where it would read
/// its relation once, as below it. Reading the relation once takes 1 to 2
/// trips more.
#[dialog_common::test]
async fn it_asks_an_unless_of_what_it_holds() -> Result<()> {
    for budget in [FetchBudget::ZERO, FetchBudget::default()] {
        for count in [15, 16, 40, 200] {
            let case = (count, Seen::Beside, Held::Kinds);
            assert_eq!(
                most(case, true, budget).await?,
                most(case, false, budget).await?,
                "{case:?} {budget:?}"
            );
        }
    }
    Ok(())
}

/// Where a document's leaf does not say whether it was seen, or only some of
/// the leaves are held, the relation is read once for all the rows. The trips
/// are of the whole read, and the same as without looking first.
#[dialog_common::test]
async fn it_reads_the_relation_of_an_unless_once_where_a_row_is_not_held() -> Result<()> {
    for (count, seen, held, on_demand, ahead) in [
        (16, Seen::Apart, Held::Kinds, 5, 5),
        (16, Seen::Apart, Held::Half, 3, 3),
        (40, Seen::Layer, Held::Kinds, 5, 4),
        (40, Seen::Layer, Held::Half, 2, 2),
        (40, Seen::Beside, Held::Half, 2, 2),
    ] {
        for (budget, allowed) in [
            (FetchBudget::ZERO, on_demand),
            (FetchBudget::default(), ahead),
        ] {
            let case = (count, seen, held);
            let (taken, blocks) = most(case, true, budget).await?;
            assert!(
                taken <= allowed,
                "{case:?} {budget:?}: {taken} trips, {blocks} blocks"
            );
        }
    }
    Ok(())
}

/// What was said of whether the document in place `at` was seen, the older
/// first, and whether it is kept: the newer value is the one that counts, of
/// whatever type it is.
fn said(at: usize) -> (Option<Value>, Option<Value>, bool) {
    let kind = || Some(Value::String("kind".into()));
    match at % 5 {
        0 => (kind(), None, false),
        1 => (None, None, true),
        2 => (kind(), Some(Value::UnsignedInt(1)), true),
        3 => (Some(Value::UnsignedInt(1)), kind(), false),
        _ => (Some(Value::String("other".into())), None, true),
    }
}

/// An `unless` looks its rows up or reads its relation once, by how many they
/// are and by what the replica holds. It keeps the same rows either way,
/// under the number from which the relation is read once and from it on.
#[dialog_common::test]
async fn it_keeps_the_same_rows_however_an_unless_is_read() -> Result<()> {
    let one = |the: &str, this: Json, value: Json| -> Result<Proposition> {
        Ok(serde_json::from_value(json!({
            "assert": { "with": { "value": { "the": the, "cardinality": "one" } } },
            "where": { "this": this, "value": value }
        }))?)
    };
    for count in [15, 16, 200] {
        for relation_held in [false, true] {
            let (env, branch) = replica_of(&Seed::new(1441), async |upstream, operator| {
                let (mut older, mut newer) = (Vec::new(), Vec::new());
                for at in 0..count {
                    let of = document(at);
                    let item = Value::Entity(of.parse()?);
                    older.push(fact("list/item", "list:1", item)?);
                    older.push(fact("doc/body", &of, Value::String(format!("{at:0>300}")))?);
                    older.push(fact("doc/kind", &of, Value::String("kind".into()))?);
                    let (first, then, _) = said(at);
                    for (value, facts) in [(first, &mut older), (then, &mut newer)] {
                        if let Some(value) = value {
                            facts.push(fact("log/seen", &of, value)?);
                        }
                    }
                }
                for facts in [older, newer] {
                    let facts = facts.into_iter().collect::<Changes>();
                    let written = upstream.transaction().integrate(facts).commit();
                    written.publish().perform(operator).await?;
                }
                Ok(())
            })
            .await?;
            let stack = branch.stack().perform(&env).await?;
            let source = stack.query();
            if relation_held {
                let seen = Premise::Assert(one("log/seen", var("this"), var("value"))?);
                let seen = PremiseQuery::new(vec![seen], ["this"])?;
                source.select(seen).perform(&env).try_vec().await?;
            }
            let query = PremiseQuery::new(
                vec![
                    Premise::Assert(read("list/item", "entity:", json!("list:1"), var("this"))?),
                    Premise::Assert(one("doc/kind", var("this"), var("kind"))?),
                    Premise::Unless(Negation(one("log/seen", var("this"), var("kind"))?)),
                ],
                ["this"],
            )?;
            let rows = source.select(query).perform(&env).try_vec().await?;
            let mut kept: Vec<String> = Vec::new();
            for row in &rows {
                match row.get("this") {
                    Some(Value::Entity(of)) => kept.push(of.to_string()),
                    other => panic!("a row of no document: {other:?}"),
                }
            }
            kept.sort();
            let expected: Vec<String> = (0..count).filter(|at| said(*at).2).map(document).collect();
            assert_eq!(kept, expected, "{count} rows, held: {relation_held}");
        }
    }
    Ok(())
}
