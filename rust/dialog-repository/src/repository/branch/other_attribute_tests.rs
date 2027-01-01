//! A read of a number through its claim's type looks for it in a range, `4`
//! as an `integer` from 4 up to 5, and the value index holds every other
//! attribute's numbers in that range as well. What the read waits for and
//! fetches follows from its own attribute, not from them (#1889).

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Statement as _, Value};
use dialog_peer::helpers::Seed;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, Parameters, Term};
use futures_util::TryStreamExt as _;
use serde_json::json;

use super::cold_lookup_tests::{Env, REPLICA, entity, fact, replica_of};
use crate::Branch;
use crate::helpers::Order;
use crate::{LayerDeclaration, LayerType, memory_layer};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// How many facts of another attribute lie beside the one read.
const BESIDE: usize = 16_000;

/// Reads `cell/n` as an `integer` tied to 4.
fn tied() -> Result<DeductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "cell/four", "cardinality": "many" },
            "of": var("this"),
            "is": var("n")
        }],
        "when": [
            {
                "assert": { "with": { "n": {
                    "the": "cell/n", "as": "integer:", "cardinality": "many"
                } } },
                "where": { "this": var("this"), "n": var("n") }
            },
            { "assert": "==", "where": { "this": var("n"), "is": 4 } }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// A replica that holds nothing of 2,000 entities, one of whose `cell/n` is
/// `stored`, beside [`BESIDE`] facts of `other` that hold a 4, if named.
async fn replica(stored: &Value, other: Option<&str>) -> Result<(Env, Branch)> {
    replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut facts = Vec::new();
        for at in 0..2_000 {
            let is = match at {
                7 => stored.clone(),
                at => Value::UnsignedInt(at as u128 + 100),
            };
            facts.push(fact("cell/n", &entity(at), is)?);
        }
        for at in 0..BESIDE {
            if let Some(other) = other {
                facts.push(fact(other, &entity(at), Value::UnsignedInt(4))?);
            }
        }
        upstream
            .transaction()
            .assert(&tied()?)
            .integrate(facts.into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    })
    .await
}

/// 16,000 facts of 4 in an attribute sorted before the one read, or after
/// it, are a level more of the tree and the ends of their run. Read through,
/// they were 44 blocks.
#[dialog_common::test]
async fn it_fetches_no_numbers_of_another_attribute() -> Result<()> {
    for (stored, found) in [(Value::Float(4.3), 1), (Value::UnsignedInt(99), 0)] {
        let mut counted = Vec::new();
        for other in [None, Some("aside/n"), Some("other/n")] {
            let (env, branch) = replica(&stored, other).await?;
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("four".into(), Term::var("four"));
            let predicate = serde_json::from_value(json!({ "with": { "four": {
                "the": "cell/four", "as": "integer:", "cardinality": "many"
            } } }))?;
            let query = ConceptQuery { predicate, terms };
            let source = branch.query();
            let read = source.select(query).perform(&env);
            let (rows, rounds) = env
                .rounds(Order::ALL[0], read.try_collect::<Vec<_>>())
                .await;
            assert_eq!(rows?.len(), found, "{stored:?} beside {other:?}");
            counted.push((rounds.len(), rounds.iter().sum::<usize>()));
        }
        let (trips, blocks) = counted[0];
        assert!(
            counted
                .iter()
                .all(|it| it.0 <= trips + 2 && it.1 <= blocks + 4),
            "trips and blocks reading for {stored:?}, beside nothing, before and after: {counted:?}"
        );
    }
    Ok(())
}

/// The trips and the blocks of a cold read of `cell/n`, an `integer`, for 4:
/// over `layers` layers that hold [`BESIDE`] entities between them, each with
/// an `other/n` of 4 that lies in the range, and, where `below`, a `below/n`
/// of 1, which parts the range from the rules in the index. The `cell/n` of
/// one entity is `stored` and those of the others are past the range.
async fn cold_range(stored: &Value, below: bool, layers: usize) -> Result<(usize, usize, usize)> {
    let names: Vec<Entity> = [memory_layer(), "memory:one".parse()?, "memory:two".parse()?]
        .into_iter()
        .take(layers)
        .collect();
    let holds = |the: &str, at: usize, is: Value, cardinality: Cardinality| {
        let fact = Fact {
            the: the.parse()?,
            of: entity(at).parse()?,
            is,
        };
        anyhow::Ok(Instruction::Assert(fact, cardinality))
    };
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        for layer in &names[1..] {
            upstream
                .transaction()
                .assert(LayerDeclaration::new(layer.clone(), LayerType::Branch))
                .commit()
                .publish()
                .perform(operator)
                .await?;
        }
        upstream.refresh(operator).await?;
        let stack = upstream.stack().perform(operator).await?;
        for (nth, layer) in names.iter().enumerate() {
            let mut facts = Vec::new();
            for at in (nth..BESIDE).step_by(layers) {
                let is = match at {
                    7 => stored.clone(),
                    at => Value::UnsignedInt(at as u128 + 100),
                };
                facts.push(holds("cell/n", at, is, Cardinality::One)?);
                let four = Value::UnsignedInt(4);
                facts.push(holds("other/n", at, four, Cardinality::Many)?);
                if below {
                    let one = Value::UnsignedInt(1);
                    facts.push(holds("below/n", at, one, Cardinality::Many)?);
                }
            }
            let facts = facts.into_iter().collect::<Changes>().at(layer.clone());
            stack
                .transaction()
                .assert(facts)
                .commit()
                .publish()
                .perform(operator)
                .await?;
        }
        Ok(())
    })
    .await?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("n".into(), Term::Constant(Value::UnsignedInt(4)));
    let predicate = serde_json::from_value(json!({ "with": { "n": {
        "the": "cell/n", "as": "integer:", "cardinality": "one"
    } } }))?;
    let stack = branch.stack().perform(&env).await?;
    let source = stack.query();
    let read = source.select(ConceptQuery { predicate, terms });
    let (rows, rounds) = env
        .rounds(Order::Together, read.perform(&env).try_collect::<Vec<_>>())
        .await;
    Ok((rows?.len(), rounds.len(), rounds.iter().sum()))
}

/// The range a number is looked for in begins in one block and ends in
/// another, past the numbers of other attributes. Both are asked for at once,
/// beside the rules that derive the attribute: one trip for the three, and
/// others for the cell of what it found.
#[dialog_common::test]
async fn it_asks_for_a_range_at_once() -> Result<()> {
    let nothing = cold_range(&Value::UnsignedInt(99), true, 1).await?;
    assert_eq!(nothing, (0, 1, 3), "rows, trips and blocks");
    let fraction = cold_range(&Value::Float(4.3), true, 1).await?;
    assert_eq!(fraction, (1, 2, 4), "rows, trips and blocks");
    Ok(())
}

/// The rules of each layer are in the block its range begins in, and the
/// layer that holds the 4 has its first row there. It asks for the rest of
/// its range beside the other layers, and not after them.
#[dialog_common::test]
async fn it_asks_every_layer_for_the_rest_of_its_range_at_once() -> Result<()> {
    let found = cold_range(&Value::UnsignedInt(4), false, 3).await?;
    assert_eq!(found, (1, 2, 9), "rows, trips and blocks");
    Ok(())
}
