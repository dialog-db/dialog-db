//! What a loop over the fields of an entity costs a replica that holds no
//! block of the tree, where the fields lie in blocks of their own (#1649): the
//! blocks of one entity are asked for together, whichever step of the loop
//! reads them, and not each a round trip after the one before it.

use anyhow::Result;
use dialog_capability::Provider;
use dialog_corpus::{Cardinality, Changes, Fact, FetchBudget, Instruction, Speculation, Value};
use dialog_peer::helpers::Seed;
use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
use futures_util::TryStreamExt as _;
use serde_json::json;

use super::cold_lookup_tests::{Env, REPLICA, replica_of};
use crate::Branch;
use crate::helpers::Order;

/// How many entities the database holds.
const ENTITIES: usize = 1000;

/// The fields a loop reads of an entity, in the order it reads them.
const FIELDS: [&str; 3] = ["a", "n", "z"];

/// What the entities of a database are like.
#[derive(Debug, Clone, Copy)]
struct Held {
    /// How many have the state that is asked for.
    asked: usize,
    /// How many of those have so many facts between one field and the next
    /// that each field is in a block of its own.
    wide: usize,
    /// How many of those have no field `a`.
    lacking: usize,
}

fn fact(the: &str, of: &str, is: Value) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: of.parse()?,
            is,
        },
        Cardinality::Many,
    ))
}

/// The entity at `at`, no two beside each other in the tree.
fn entity(at: usize) -> String {
    format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761))
}

/// A replica of a database that holds `held`, with no block of its tree.
async fn cold(held: Held) -> Result<(Env, Branch)> {
    replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut facts = Vec::new();
        for at in 0..ENTITIES {
            let of = entity(at);
            let state = match at < held.asked {
                true => "asked".to_string(),
                false => format!("state {at:0>6}"),
            };
            facts.push(fact("cell/state", &of, Value::String(state))?);
            for field in FIELDS {
                if field == "a" && at < held.lacking {
                    continue;
                }
                let text = Value::String(format!("{at:0>60}"));
                facts.push(fact(&format!("cell/{field}"), &of, text)?);
            }
            if at < held.wide {
                for filler in 0..400 {
                    for half in ["cell/g", "cell/s"] {
                        let text = Value::String(format!("{filler:0>100}"));
                        facts.push(fact(&format!("{half}{filler:0>4}"), &of, text)?);
                    }
                }
            }
        }
        upstream
            .transaction()
            .integrate(facts.into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    })
    .await
}

/// A read of `fields` of the entity `this`, or of each that has the state
/// asked for.
fn loops(cardinality: &str, fields: &[&str], this: Option<&str>) -> Result<ConceptQuery> {
    let field = |the: &str| json!({ "the": the, "as": "text:", "cardinality": cardinality });
    let mut with = serde_json::Map::new();
    let mut terms = Parameters::new();
    match this {
        Some(this) => terms.insert("this".into(), Term::Constant(Value::Entity(this.parse()?))),
        None => {
            with.insert("state".into(), field("cell/state"));
            let asked = Term::Constant(Value::String("asked".into()));
            terms.insert("state".into(), asked);
            terms.insert("this".into(), Term::var("this"))
        }
    };
    for name in fields {
        with.insert(name.to_string(), field(&format!("cell/{name}")));
        terms.insert(name.to_string(), Term::var(*name));
    }
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": with }))?;
    Ok(ConceptQuery { predicate, terms })
}

/// The rows, the round trips and the blocks of a read of `fields`, of one
/// entity named where `pinned`, fetching `ahead` of what is read or not.
async fn cost(
    held: Held,
    cardinality: &str,
    fields: &[&str],
    pinned: bool,
    ahead: bool,
) -> Result<(usize, usize, usize)> {
    let (env, branch) = cold(held).await?;
    if ahead {
        let queue = Provider::<Speculation>::execute(&env, ()).await;
        queue.set_budget(FetchBudget::default());
    }
    let first = entity(0);
    let source = branch.query();
    let query = loops(cardinality, fields, pinned.then_some(&first))?;
    let read = source.select(query).perform(&env).try_collect::<Vec<_>>();
    let (rows, rounds) = env.rounds(Order::Together, read).await;
    Ok((rows?.len(), rounds.len(), rounds.iter().sum()))
}

/// The loops measured: of two fields and of three, of the last value of each
/// and of every one.
fn shapes() -> impl Iterator<Item = (&'static str, &'static [&'static str])> {
    let fields: [&'static [&'static str]; 2] = [&["a", "z"], &FIELDS];
    let shapes = ["many", "one"].map(|cardinality| fields.map(|fields| (cardinality, fields)));
    shapes.into_iter().flatten()
}

/// The blocks of one entity are read in one round: naming it, a loop takes
/// the trips of the tree's depth, and looking it up by a value one more,
/// however many blocks its fields are in, and asks for no block it does not
/// read.
#[dialog_common::test]
async fn it_reads_the_blocks_of_an_entity_in_one_round() -> Result<()> {
    for wide in [0, 1] {
        let held = Held {
            asked: 1,
            wide,
            lacking: 0,
        };
        for (cardinality, fields) in shapes() {
            // A block for each field where they lie apart, beside the two
            // above the leaves.
            let blocks = match wide {
                0 => 3,
                _ => 2 + fields.len(),
            };
            for ahead in [false, true] {
                let case = format!("{held:?} {cardinality} {fields:?} ahead {ahead}");
                let named = cost(held, cardinality, fields, true, ahead).await?;
                assert_eq!(named, (1, 3, blocks), "{case}");
                let (rows, trips, _) = cost(held, cardinality, fields, false, ahead).await?;
                assert_eq!((rows, trips), (1, 4), "{case}, by value");
            }
        }
    }
    Ok(())
}

/// Many entities whose fields lie apart take as many trips for three fields as
/// for two, and fewer where the replica fetches ahead.
#[dialog_common::test]
async fn it_reads_the_blocks_of_many_entities_beside_each_other() -> Result<()> {
    let held = Held {
        asked: 40,
        wide: 40,
        lacking: 0,
    };
    for (cardinality, fields) in shapes() {
        for (ahead, most) in [(false, 8), (true, 6)] {
            let (rows, trips, _) = cost(held, cardinality, fields, false, ahead).await?;
            let case = format!("{cardinality} {fields:?} ahead {ahead}");
            assert_eq!(rows, 40, "{case}");
            assert!(trips <= most, "{case}: {trips} trips");
        }
    }
    Ok(())
}

/// Entities that lack the field a loop reads first are asked for the others
/// all the same: blocks nobody reads, and no trip more.
#[dialog_common::test]
async fn it_waits_no_longer_where_entities_lack_a_field() -> Result<()> {
    let held = Held {
        asked: 40,
        wide: 40,
        lacking: 40,
    };
    for (cardinality, fields) in shapes() {
        for (ahead, most) in [(false, 8), (true, 6)] {
            let (rows, trips, _) = cost(held, cardinality, fields, false, ahead).await?;
            let case = format!("{cardinality} {fields:?} ahead {ahead}");
            assert_eq!(rows, 0, "{case}");
            assert!(trips <= most, "{case}: {trips} trips");
        }
    }
    Ok(())
}
