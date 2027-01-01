//! A replica that holds none of the tree and fetches nothing ahead looks up
//! the rows a read already holds together, not one after another. A lookup
//! asked for so belongs to the read that holds the row: what a reader that
//! stops early leaves is made by nobody.

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, FetchBudget, Instruction, Relation as CorpusRelation,
    Speculation, Statement as _, Value,
};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::rule::InduceDescriptor;
use dialog_query::{
    AttributeQuery, AttributeStatement, ConceptDescriptor, ConceptQuery, DeductiveRule,
    InductiveRule, Parameters, Relation, Term, the,
};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use futures_util::{StreamExt as _, TryStreamExt as _};
use serde_json::json;

use crate::helpers::{Counting, Order, connect};
use crate::layer::held_ahead;
use crate::{
    Branch, CommitError, Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _,
    SiteAddress, memory_layer,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// How many entities upstream holds.
const ENTITIES: usize = 1000;

/// The seed of the replica's keys.
pub(super) const REPLICA: u64 = 1510;

/// How many of them hold the text the reads ask for: few enough that their
/// other field is looked up entity by entity, and spread over the leaves.
const HELD: usize = 40;

/// The round trips a read of the entities that hold the text takes, in every
/// order its blocks can be answered in. Looked up one after another, their
/// leaves alone take 9.
const TRIPS: usize = 5;

/// The same for the commit whose effect reads them.
const COMMIT_TRIPS: usize = 6;

/// The round trips of an `unless` asked of 44 rows in three layers, each
/// holding a relation of 600 that the `unless` reads. Counted as one
/// relation of 1,800, it is too large to read once for all the rows, and
/// looking the rows up one by one after that takes 10.
const LAYERED_TRIPS: usize = 7;

pub(super) type Env = Counting<Peer<VolatileSpace, Session>>;

pub(super) fn fact(the: &str, of: &str, is: Value) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: of.parse()?,
            is,
        },
        Cardinality::Many,
    ))
}

/// On a command, writes the width of every entity that holds the text.
fn effect() -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, value: serde_json::Value| {
        json!({
            "assert": { "with": { "value": {
                "the": the, "as": "text:", "cardinality": "many"
            } } },
            "where": { "this": var("held"), "value": value }
        })
    };
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "when": [
            {
                "assert": { "with": { "target": {
                    "the": "cell.copy/target", "as": "entity:", "in": "channel:"
                } } },
                "where": { "this": { "?": {} }, "target": var("target") }
            },
            read("cell/state", json!("held")),
            read("cell/width", var("width")),
        ],
        "induce": { "assert": [{
            "attribute": { "the": "log/width", "as": "text:", "cardinality": "many" },
            "of": var("target"),
            "is": var("width")
        }] }
    }))?;
    Ok(descriptor.compile()?)
}

/// `cell/width` of every entity whose `cell/state` is the text asked for.
fn query(cardinality: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        "state": { "the": "cell/state", "as": "text:", "cardinality": cardinality },
        "width": { "the": "cell/width", "as": "text:", "cardinality": cardinality },
    } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("state".into(), Term::Constant(Value::String("held".into())));
    terms.insert("width".into(), Term::var("width"));
    Ok(ConceptQuery { predicate, terms })
}

/// A replica at the head of an upstream holding the entities and the effect.
async fn cold_replica() -> Result<(Env, Branch)> {
    replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut facts = Vec::new();
        for at in 0..ENTITIES {
            let of = entity(at);
            let state = match at < HELD {
                true => "held".to_string(),
                false => format!("state {at:0>6}"),
            };
            facts.push(fact("cell/state", &of, Value::String(state))?);
            facts.push(fact(
                "cell/width",
                &of,
                Value::String(format!("{at:0>60}")),
            )?);
        }
        upstream
            .transaction()
            .assert(&effect()?)
            .integrate(facts.into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    })
    .await
}

/// The entity `at`, spread over the tree.
pub(super) fn entity(at: usize) -> String {
    format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761))
}

/// A replica at the head of the upstream `write` writes, that holds none of
/// its blocks, each block it fetches counted, and that fetches nothing on a
/// guess. The replica's keys are those of the seed `keys`.
pub(super) async fn replica_of(
    keys: &Seed,
    write: impl AsyncFnOnce(&Branch, &Peer<VolatileSpace, Session>) -> Result<()>,
) -> Result<(Env, Branch)> {
    replica_in(keys, async |_, upstream, operator| {
        write(upstream, operator).await
    })
    .await
}

/// As [`replica_of`], of an upstream that `write` writes from other branches
/// of its repository too.
pub(super) async fn replica_in(
    keys: &Seed,
    write: impl AsyncFnOnce(
        &Repository<SignerCredential>,
        &Branch,
        &Peer<VolatileSpace, Session>,
    ) -> Result<()>,
) -> Result<(Env, Branch)> {
    let (env, branch) = tracking(keys, write).await?;
    branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the replica adopts the head")?;
    env.reset();
    Ok((env, branch))
}

/// As [`replica_in`], before the replica's first pull: its branch tracks the
/// upstream and holds nothing.
pub(super) async fn tracking(
    keys: &Seed,
    write: impl AsyncFnOnce(
        &Repository<SignerCredential>,
        &Branch,
        &Peer<VolatileSpace, Session>,
    ) -> Result<()>,
) -> Result<(Env, Branch)> {
    let seed = Seed::new(1396);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-lookup"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-lookup"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(Credential::Signer(repository.credential().clone()))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    write(&repository, &upstream, &operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let (session, peer) = keys.session_with_peer().await;
    Provider::<Speculation>::execute(&session, ())
        .await
        .set_budget(FetchBudget::ZERO);
    peer.access()
        .save(
            repository
                .access()
                .claim(&repository)
                .delegate(peer.did())
                .perform(&operator)
                .await?,
        )
        .perform(&session)
        .await?;
    let replica = peer
        .space(keys.name("replica"))
        .create()
        .with_credential(keys.signer("replica").await?)
        .perform(&session)
        .await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    Ok((Counting::new(session), branch))
}

#[dialog_common::test]
async fn it_looks_up_the_rows_a_read_holds_together() -> Result<()> {
    for cardinality in ["many", "one"] {
        for order in Order::ALL {
            let (env, branch) = cold_replica().await?;
            let source = branch.query();
            let read = source.select(query(cardinality)?).perform(&env);
            let (rows, rounds) = env.rounds(order, read.try_collect::<Vec<_>>()).await;
            assert_eq!(rows?.len(), HELD);
            assert_eq!(rounds.len(), TRIPS, "{cardinality}, {order:?}: {rounds:?}");
        }
    }
    Ok(())
}

/// Read again, with every block at hand, the same query fetches nothing, and
/// the env counts a fetch only where it asked a remote: a read of its own
/// store is none, however long it takes.
#[dialog_common::test]
async fn it_fetches_nothing_for_a_read_that_has_its_blocks() -> Result<()> {
    let (env, branch) = cold_replica().await?;
    for fetches in [true, false] {
        env.reset();
        let before = Provider::<Speculation>::execute(&env, ()).await.fetched();
        let rows: Vec<_> = branch
            .query()
            .select(query("many")?)
            .perform(&env)
            .try_collect()
            .await?;
        assert_eq!(rows.len(), HELD);
        assert_eq!(env.fetch_chain() > 0, fetches);
        let counted = Provider::<Speculation>::execute(&env, ()).await.fetched();
        assert_eq!(counted > before, fetches);
    }
    Ok(())
}

/// A subscription's first poll reads as a query does.
#[dialog_common::test]
async fn it_looks_up_the_rows_a_subscription_holds_together() -> Result<()> {
    for order in Order::ALL {
        let (env, branch) = cold_replica().await?;
        let mut subscription = branch.subscribe(query("many")?);
        let (delta, rounds) = env.rounds(order, subscription.poll(&env)).await;
        let delta = delta?.context("the first poll evaluates")?;
        assert_eq!(delta.asserted.len(), HELD);
        assert_eq!(rounds.len(), TRIPS, "{order:?}: {rounds:?}");
    }
    Ok(())
}

/// The reads an effect's rule makes as it commits are lookups of rows in
/// hand as well, and nothing else drives them.
#[dialog_common::test]
async fn it_looks_up_the_rows_an_effect_holds_together() -> Result<()> {
    for order in Order::ALL {
        let (env, branch) = cold_replica().await?;
        let commit = branch
            .transaction()
            .dispatch(AttributeStatement {
                the: Relation::from("cell.copy/target".parse::<CorpusRelation>()?),
                of: "id:command".parse()?,
                is: Value::Entity("id:log".parse()?),
                cardinality: Some(dialog_query::Cardinality::Many),
            })
            .commit()
            .publish()
            .perform(&env);
        let (committed, rounds) = env.rounds(order, commit).await;
        committed?;
        assert_eq!(rounds.len(), COMMIT_TRIPS, "{order:?}: {rounds:?}");
        let logged: Vec<_> = branch
            .claims()
            .select(
                dialog_corpus::Selector::new()
                    .the("log/width".parse()?)
                    .of("id:log".parse()?),
            )
            .to_owned()
            .perform(&env)
            .await?
            .try_collect()
            .await?;
        assert_eq!(logged.len(), HELD, "the effect wrote each width it read");
    }
    Ok(())
}

/// A reader that stops after a few rows has their lookups made beside those of
/// the rows held with them, in the round trips one row's take, and leaves
/// nothing for the next read, whoever makes it.
#[dialog_common::test]
async fn it_leaves_no_lookup_to_another_read_when_a_reader_stops() -> Result<()> {
    for order in Order::ALL {
        for taken in [1, 5] {
            let (env, branch) = cold_replica().await?;
            let source = branch.query();
            let read = source.select(query("many")?).perform(&env);
            let read = read.take(taken).try_collect::<Vec<_>>();
            let (rows, rounds) = env.rounds(order, read).await;
            assert_eq!(rows?.len(), taken);
            let (path, together) = rounds.split_at(3);
            assert_eq!(path, [1, 1, 2], "both fields' paths: {order:?}: {rounds:?}");
            assert_eq!(together.len(), 1, "{taken} rows, {order:?}: {rounds:?}");
            assert!(
                together[0] <= 16 + taken,
                "{taken} rows, {order:?}: {rounds:?}"
            );
            let queue = Provider::<Speculation>::execute(&env, ()).await;
            assert_eq!(queue.pending(), 0, "after {taken} rows");
        }
    }
    Ok(())
}

/// A relation three layers hold is as large to an `unless` that reads in
/// each row's layer as it is in one of them, so it is still read once for
/// all the rows.
#[dialog_common::test]
async fn it_reads_a_relation_of_several_layers_once_for_an_unless() -> Result<()> {
    const MARKED: usize = 600;
    let var = |name: &str| json!({ "?": { "name": name } });
    let field = |the: &str| {
        json!({ "with": { "v": {
            "the": the, "as": "text:", "cardinality": "many", "in": var("layer")
        } } })
    };
    let answer = json!({ "with": {
        "on": { "the": "cell/on", "as": "entity:", "cardinality": "many" }
    } });
    let rule: DeductiveRule = serde_json::from_value(json!({
        "deduce": answer.clone(),
        "when": [{
            "assert": field("cell/state"),
            "where": { "this": var("this"), "v": "held", "layer": var("on") }
        }],
        "unless": [{
            "assert": field("cell/mark"),
            "where": { "this": var("this"), "layer": var("on") }
        }]
    }))?;
    for order in Order::ALL {
        let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
            let layers = [memory_layer(), "memory:one".parse()?, "memory:two".parse()?];
            upstream
                .transact(|mut transaction| {
                    for layer in &layers[1..] {
                        transaction = transaction
                            .assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
                    }
                    async move { Ok::<_, CommitError>(transaction) }
                })
                .perform(operator)
                .await?;
            upstream.refresh(operator).await?;
            let stack = upstream.stack().perform(operator).await?;
            for (nth, layer) in layers.iter().enumerate() {
                let mut transaction = stack.transaction();
                for at in 0..MARKED {
                    let of: Entity = entity(at).parse()?;
                    let mark = the!("cell/mark").of(of.clone()).is(format!("{at:0>300}"));
                    transaction = transaction.assert(mark.at(layer.clone()));
                    // 40 rows in the first layer, two of them in each other.
                    let held = MARKED / HELD;
                    if at % held == 0 && (nth == 0 || at / held < 2) {
                        let state = the!("cell/state").of(of).is("held".to_string());
                        transaction = transaction.assert(state.at(layer.clone()));
                    }
                }
                transaction.commit().publish().perform(operator).await?;
            }
            Ok(())
        })
        .await?;
        let mut terms = Parameters::new();
        for name in ["this", "on"] {
            terms.insert(name.into(), Term::var(name));
        }
        let predicate: ConceptDescriptor = serde_json::from_value(answer.clone())?;
        let stack = branch.stack().perform(&env).await?;
        let source = stack.query().with(rule.clone());
        let read = source
            .select(ConceptQuery { predicate, terms })
            .perform(&env);
        let (rows, rounds) = env.rounds(order, read.try_collect::<Vec<_>>()).await;
        assert!(rows?.is_empty(), "each row is marked in its layer");
        assert!(
            rounds.len() <= LAYERED_TRIPS,
            "{order:?}: {} round trips, {rounds:?}",
            rounds.len()
        );
    }
    Ok(())
}

/// How a commit writes a number: itself, or by an effect of a command.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Way {
    Commit,
    Effect,
}

/// What a commit does to a cell: writes a number through an `integer` field,
/// retracts one through it, or retracts the 4.3 stored, through no type.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Act {
    Write(i64),
    Retract(i64),
    RetractStored,
}

/// The round trips of a commit that does `act` to the cells of `writes`
/// entities, each of which holds 4.3 in each of
/// `layers` layers, in the last of them. What the replica writes of its own
/// keys and line lands where those sort, and shares a block with what the
/// commit reads or does not: a trip more or less, so `replica` seeds them.
async fn number_trips(
    way: Way,
    act: Act,
    writes: usize,
    layers: usize,
    order: Order,
    replica: u64,
) -> Result<Vec<usize>> {
    let replica = Seed::new(replica);
    let layers: Vec<Entity> = [memory_layer(), "memory:one".parse()?, "memory:two".parse()?]
        .into_iter()
        .take(layers)
        .collect();
    let into = layers.last().context("a layer")?.clone();
    let mut attribute = json!({
        "the": "p/score", "as": "integer:", "cardinality": "one", "in": into.to_string()
    });
    let (set, is) = match act {
        Act::Write(is) => ("assert", json!(is)),
        Act::Retract(is) => ("retract", json!(is)),
        Act::RetractStored => {
            let attribute = attribute.as_object_mut().context("an attribute")?;
            attribute.remove("as");
            ("retract", json!(4.3))
        }
    };
    let field = json!({ "with": { "score": attribute } });
    let var = |name: &str| json!({ "?": { "name": name } });
    let effect: InduceDescriptor = serde_json::from_value(json!({
        "when": [
            {
                "assert": { "with": { "target": {
                    "the": "cell.copy/target", "as": "entity:", "in": "channel:"
                } } },
                "where": { "this": { "?": {} }, "target": var("target") }
            },
            {
                "assert": { "with": { "value": {
                    "the": "cell/state", "as": "text:", "cardinality": "many"
                } } },
                "where": { "this": var("held"), "value": "held" }
            },
        ],
        "induce": { set: [{ "attribute": attribute, "of": var("held"), "is": is }] }
    }))?;
    let effect = effect.compile()?;
    let (env, branch) = replica_of(&replica, async |upstream, operator| {
        let declared = &layers[1..];
        upstream
            .transact(|mut transaction| {
                for layer in declared {
                    transaction =
                        transaction.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
                }
                async move { Ok::<_, CommitError>(transaction) }
            })
            .perform(operator)
            .await?;
        upstream.refresh(operator).await?;
        let stack = upstream.stack().perform(operator).await?;
        for layer in &layers {
            let mut transaction = stack.transaction();
            for at in 0..ENTITIES {
                let of: Entity = entity(at).parse()?;
                let score = the!("p/score")
                    .of(of.clone())
                    .is(4.3f64)
                    .cardinality(dialog_query::Cardinality::One);
                transaction = transaction.assert(score.at(layer.clone()));
                if *layer == layers[0] && at < writes {
                    transaction =
                        transaction.assert(the!("cell/state").of(of).is("held".to_string()));
                }
            }
            if *layer == layers[0] {
                transaction = transaction.assert(&effect);
            }
            transaction.commit().publish().perform(operator).await?;
        }
        Ok(())
    })
    .await?;
    let _entropy = replica.entropy();
    let stack = branch.stack().perform(&env).await?;
    let mut transaction = stack.transaction();
    match way {
        Way::Commit => {
            let concept: ConceptDescriptor = serde_json::from_value(field)?;
            for at in 0..writes {
                let write = concept.edit(entity(at).parse()?);
                let write = match act {
                    Act::Write(is) | Act::Retract(is) => write.with("score", is),
                    Act::RetractStored => write.with("score", 4.3),
                }
                .build()?;
                transaction = match act {
                    Act::Write(_) => transaction.assert(write),
                    Act::Retract(_) | Act::RetractStored => transaction.retract(write),
                };
            }
        }
        Way::Effect => {
            transaction = transaction.dispatch(AttributeStatement {
                the: Relation::from("cell.copy/target".parse::<CorpusRelation>()?),
                of: "id:command".parse()?,
                is: Value::Entity("id:log".parse()?),
                cardinality: Some(dialog_query::Cardinality::Many),
            });
        }
    }
    let commit = transaction.commit().publish().perform(&env);
    let (committed, rounds) = env.rounds(order, commit).await;
    committed?;
    Ok(rounds)
}

/// A number is compared through the type it is written through with the
/// claims the write reads anyway. Replacing a 4.3 with a 5 takes the round
/// trips it took when a write was compared by the number stored. A 4, which
/// replaced it then, changes nothing and takes fewer.
#[dialog_common::test]
async fn it_writes_a_number_through_its_type_in_no_more_trips() -> Result<()> {
    // The writes, the layers, and the trips of a 4 and of a 5.
    for (way, writes, layers, held, replaced) in [
        (Way::Commit, 1, 1, 2, 3),
        (Way::Commit, HELD, 1, 2, 4),
        (Way::Commit, 1, 3, 2, 6),
        (Way::Commit, HELD, 3, 2, 8),
        (Way::Effect, 1, 1, 3, 4),
        (Way::Effect, HELD, 1, 5, 7),
        (Way::Effect, 1, 3, 4, 7),
        (Way::Effect, HELD, 3, 7, 12),
    ] {
        for (is, trips) in [(4, held), (5, replaced)] {
            for order in Order::ALL {
                let act = Act::Write(is);
                let rounds = number_trips(way, act, writes, layers, order, REPLICA).await?;
                assert!(
                    rounds.len() <= trips,
                    "{way:?} of {writes} {is}s in {layers} layers, {order:?}: {} round trips, {rounds:?}",
                    rounds.len()
                );
            }
        }
    }
    Ok(())
}

/// Taking a 4.3 out as the 4 its type reads takes the round trips that taking
/// it out as the 4.3 it is does: which fact goes is read where the
/// retraction reads anyway.
#[dialog_common::test]
async fn it_retracts_a_number_through_its_type_in_no_more_trips() -> Result<()> {
    let mut more = Vec::new();
    for way in [Way::Commit, Way::Effect] {
        for (writes, layers) in [(1, 1), (HELD, 1), (1, 3), (HELD, 3)] {
            for order in Order::ALL {
                let trips = async |act| -> Result<usize> {
                    let rounds = number_trips(way, act, writes, layers, order, REPLICA).await?;
                    Ok(rounds.len())
                };
                let (stored, through) = (
                    trips(Act::RetractStored).await?,
                    trips(Act::Retract(4)).await?,
                );
                if through > stored {
                    more.push(format!(
                        "{way:?} of {writes} in {layers} layers, {order:?}: {through} trips, not {stored}"
                    ));
                }
            }
        }
    }
    assert!(more.is_empty(), "{}", more.join("\n"));
    Ok(())
}

/// An effect that writes more cells than are read ahead at once takes the
/// same round trips each time: which are read first is not left to chance.
#[dialog_common::test]
async fn it_writes_many_cells_of_an_effect_in_the_same_trips_each_time() -> Result<()> {
    const MANY: usize = 200;
    for act in [Act::RetractStored, Act::Retract(4), Act::Write(5)] {
        let mut trips = Vec::new();
        for _ in 0..6 {
            let order = Order::Together;
            let rounds = number_trips(Way::Effect, act, MANY, 1, order, REPLICA).await?;
            trips.push(rounds.len());
        }
        let first = trips[0];
        assert!(
            trips.iter().all(|each| *each == first),
            "{act:?}: {trips:?}"
        );
    }
    Ok(())
}

/// The rows a read holds of layers it reads on while another is waited for
/// are few where their values are large: 8 MiB in all, a third for each of
/// three, and one row more a layer. A read that names no layer owns the rows
/// of each layer but the primary, values and all, so those count too.
#[dialog_common::test]
async fn it_holds_few_large_rows_of_the_layers_it_reads_on() -> Result<()> {
    const LARGE: usize = 1_024 * 1_024;
    const NOTES: usize = 12;
    // The primary's values are asked for in more than one go, so it is
    // waited for while the others have theirs.
    const FIRST: usize = 40;
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let layers = [memory_layer(), "memory:one".parse()?, "memory:two".parse()?];
        upstream
            .transact(|mut transaction| {
                for layer in &layers[1..] {
                    transaction =
                        transaction.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
                }
                async move { Ok::<_, CommitError>(transaction) }
            })
            .perform(operator)
            .await?;
        upstream.refresh(operator).await?;
        let stack = upstream.stack().perform(operator).await?;
        let mut transaction = stack.transaction();
        for (nth, layer) in layers.iter().enumerate() {
            let (notes, size) = if nth == 0 {
                (FIRST, 6_000)
            } else {
                (NOTES, LARGE)
            };
            for at in 0..notes {
                let of: Entity = entity(nth * FIRST + at).parse()?;
                let text = format!("{nth}{at:02}");
                let note = the!("cell/note")
                    .of(of)
                    .is(text.repeat(size / text.len() + 1));
                transaction = transaction.assert(note.at(layer.clone()));
            }
        }
        transaction.commit().publish().perform(operator).await?;
        Ok(())
    })
    .await?;
    let stack = branch.stack().perform(&env).await?;
    let query = AttributeQuery::from(
        Term::from(the!("cell/note"))
            .of(Term::<Entity>::var("of"))
            .is(Term::<String>::var("note")),
    );
    held_ahead::take();
    let session = stack.query();
    let read = session.select(query).perform(&env);
    // Answered in rounds, so that no layer answers first by chance.
    let (rows, _) = env
        .rounds(Order::Together, read.try_collect::<Vec<_>>())
        .await;
    assert_eq!(rows?.len(), FIRST + 2 * NOTES);
    let held = held_ahead::take();
    assert!((1..=6).contains(&held), "{held} rows of 1 MiB were held");
    Ok(())
}
