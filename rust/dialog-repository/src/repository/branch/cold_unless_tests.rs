//! What an `unless` over many rows costs a replica that holds little of the
//! tree. From some number of rows on it reads its relation once for all of
//! them, which is the cheaper way where both have to be fetched. A replica
//! that has just read a fact of each entity often holds the one the `unless`
//! asks for beside it, and then asking for each costs no round trip.

use anyhow::Result;
use dialog_capability::Provider;
use dialog_corpus::{Changes, Composite, Entity, FetchBudget, Speculation, Statement as _, Value};
use dialog_peer::helpers::Seed;
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::{ConceptQuery, Negation, Parameters, Pattern, Premise, Proposition, Term, the};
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

/// What the document in place `at` holds of whether it was seen.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Whole {
    /// The value.
    Plain,
    /// A list of the value alone.
    List,
    /// A map with the value under `v`.
    Map,
}

impl Whole {
    fn of(self, value: Value) -> Result<Value> {
        Ok(match self {
            Self::Plain => value,
            Self::List => Value::Composite(Composite::list([value])?),
            Self::Map => Value::Composite(Composite::map([(Value::String("v".into()), value)])?),
        })
    }

    /// `log/seen` of `?this`, whose value is one of these with `?kind` in it.
    fn read(self) -> Result<Proposition> {
        let kind = || Pattern::Term(Term::var("kind"));
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        match self {
            Self::Plain => terms.insert("value".into(), Term::var("kind")),
            Self::List => terms.set("value".into(), Pattern::list([kind()])),
            Self::Map => terms.set("value".into(), Pattern::map([("v".to_string(), kind())])?),
        };
        Ok(Proposition::Concept(ConceptQuery {
            predicate: serde_json::from_value(json!({
                "with": { "value": { "the": "log/seen", "cardinality": "one" } }
            }))?,
            terms,
        }))
    }
}

/// What was said of whether the document in place `at` was seen, the older
/// first, and whether it is kept: the newer value is the one that counts, of
/// whatever type it is. A list or a map counts among its like alone, so a
/// plain value written after one takes nothing from it.
fn said(at: usize, whole: Whole) -> Result<(Vec<Value>, bool)> {
    let text = |text: &str| Value::String(text.into());
    let (values, kept) = match at % 6 {
        0 => (vec![text("kind")], false),
        1 => (vec![], true),
        2 => (vec![text("kind"), Value::UnsignedInt(1)], true),
        3 => (vec![Value::UnsignedInt(1), text("kind")], false),
        4 => (vec![text("other")], true),
        _ => {
            let values = vec![whole.of(text("kind"))?, text("plain")];
            return Ok((values, whole == Whole::Plain));
        }
    };
    let values = values.into_iter().map(|value| whole.of(value));
    Ok((values.collect::<Result<_>>()?, kept))
}

/// An `unless` looks its rows up or reads its relation once, by how many they
/// are and by what the replica holds. It keeps the same rows either way,
/// under the number from which the relation is read once and from it on, also
/// where it takes a list or a map apart.
#[dialog_common::test]
async fn it_keeps_the_same_rows_however_an_unless_is_read() -> Result<()> {
    let one = |the: &str, value: &str| -> Result<Premise> {
        Ok(Premise::Assert(serde_json::from_value(json!({
            "assert": { "with": { "value": { "the": the, "cardinality": "one" } } },
            "where": { "this": var("this"), "value": var(value) }
        }))?))
    };
    let cases = [Whole::Plain, Whole::List, Whole::Map]
        .into_iter()
        .flat_map(|whole| [15, 16, 200].map(|count| (whole, count)));
    for (whole, count) in cases {
        for relation_held in [false, true] {
            let (env, branch) = replica_of(&Seed::new(1441), async |upstream, operator| {
                let mut commits = [Vec::new(), Vec::new()];
                for at in 0..count {
                    let of = document(at);
                    let item = Value::Entity(of.parse()?);
                    commits[0].push(fact("list/item", "list:1", item)?);
                    commits[0].push(fact("doc/body", &of, Value::String(format!("{at:0>300}")))?);
                    commits[0].push(fact("doc/kind", &of, Value::String("kind".into()))?);
                    for (facts, value) in commits.iter_mut().zip(said(at, whole)?.0) {
                        facts.push(fact("log/seen", &of, value)?);
                    }
                }
                for facts in commits {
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
                let seen = PremiseQuery::new(vec![one("log/seen", "value")?], ["this"])?;
                source.select(seen).perform(&env).try_vec().await?;
            }
            let query = PremiseQuery::new(
                vec![
                    Premise::Assert(read("list/item", "entity:", json!("list:1"), var("this"))?),
                    one("doc/kind", "kind")?,
                    Premise::Unless(Negation(whole.read()?)),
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
            let mut expected: Vec<String> = Vec::new();
            for at in 0..count {
                if said(at, whole)?.1 {
                    expected.push(document(at));
                }
            }
            let case = format!("{count} rows, {whole:?}, relation held: {relation_held}");
            assert_eq!(kept, expected, "{case}");
        }
    }
    Ok(())
}

/// A bound written in the type of what an `unless` reads holds however it is
/// read (#1255): each row looked up or the relation read once, under the
/// number from which it is read once and from it on. What denies is the newest
/// value where it lies within the bound, and a newest value outside it denies
/// nothing, also over an older one within. A replica that holds the rows
/// fetches nothing more for the bound.
#[dialog_common::test]
async fn it_holds_the_bound_of_an_unless_however_it_is_read() -> Result<()> {
    // The older value first, and whether the newest is at least five.
    let said = |at: usize| match at % 4 {
        0 => (vec![7u128], true),
        1 => (vec![3], false),
        2 => (vec![7, 3], false),
        _ => (vec![3, 7], true),
    };
    let least = json!({ "?": { "type": { "int": {} }, ">=": 5 } });
    let reading = |the: &str, value: Json| -> Result<Proposition> {
        Ok(serde_json::from_value(json!({
            "assert": { "with": { "value": { "the": the, "cardinality": "one" } } },
            "where": { "this": var("this"), "value": value }
        }))?)
    };
    let asked = |unless: bool| -> Result<PremiseQuery> {
        let mut premises = vec![
            Premise::Assert(read("list/item", "entity:", json!("list:1"), var("this"))?),
            Premise::Assert(reading("doc/kind", var("kind"))?),
        ];
        if unless {
            let least = json!({ "?": { "type": { "int": {} }, ">=": 5 } });
            premises.push(Premise::Unless(Negation(reading("log/seen", least)?)));
        }
        Ok(PremiseQuery::new(premises, ["this"])?)
    };
    assert!(
        matches!(reading("log/seen", least)?, Proposition::Concept(_)),
        "the bound is read back"
    );
    for (count, beside) in [(15, true), (16, true), (40, true), (15, false), (16, false)] {
        let mut taken = Vec::new();
        for unless in [false, true] {
            let (env, branch) = replica_of(&Seed::new(1441), async |upstream, operator| {
                let mut commits = [Vec::new(), Vec::new()];
                for at in 0..count {
                    let of = document(at);
                    let item = Value::Entity(of.parse()?);
                    commits[0].push(fact("list/item", "list:1", item)?);
                    commits[0].push(fact("doc/kind", &of, Value::String("kind".into()))?);
                    for note in 0..(if beside { 0 } else { 400 }) {
                        let note = Value::String(format!("{note:0>300}"));
                        commits[0].push(fact("doc/note", &of, note)?);
                    }
                    for (facts, value) in commits.iter_mut().zip(said(at).0) {
                        facts.push(fact("log/seen", &of, Value::UnsignedInt(value))?);
                    }
                }
                for facts in commits {
                    let facts = facts.into_iter().collect::<Changes>();
                    let written = upstream.transaction().integrate(facts).commit();
                    written.publish().perform(operator).await?;
                }
                Ok(())
            })
            .await?;
            Provider::<Speculation>::execute(&env, ())
                .await
                .set_budget(FetchBudget::ZERO);
            let stack = branch.stack().perform(&env).await?;
            let source = stack.query();
            let read = source.select(asked(unless)?).perform(&env).try_vec();
            let (rows, rounds) = env.rounds(Order::ALL[0], read).await;
            let mut kept: Vec<String> = Vec::new();
            for row in &rows? {
                match row.get("this") {
                    Some(Value::Entity(of)) => kept.push(of.to_string()),
                    other => panic!("a row of no document: {other:?}"),
                }
            }
            kept.sort();
            let expected: Vec<String> = (0..count)
                .filter(|at| !(unless && said(*at).1))
                .map(document)
                .collect();
            assert_eq!(kept, expected, "{count} rows, beside: {beside}, {unless}");
            taken.push(rounds);
        }
        // The rows are at hand where they lie beside, and are not elsewhere.
        assert_eq!(
            taken[0] == taken[1],
            beside,
            "{count} rows, beside: {beside}: {taken:?}"
        );
    }
    Ok(())
}
