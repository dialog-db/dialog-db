//! What a commit tells of the values its transaction writes others in the
//! place of ([`Retractions::take_replaced`]), on the volatile and the
//! filesystem providers. What it costs a replica that holds none of them is
//! pinned in `cold_retract_tests`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update as _, Value, ValueDataType};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::DeductiveRule;
use dialog_query::rule::DeductiveRuleDescriptor;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, CommitError, LayerDeclaration, LayerType, Retractions, Stack, memory_layer};
use std::slice::from_ref;

/// The layers a write goes into: the primary, a durable layer and a session's.
const LAYERS: [&str; 3] = ["memory:", "memory:notes", "session:a"];

/// A write put among the others of a transaction.
type Write<'a> = &'a dyn Fn(&mut Changes);

fn text(is: &str) -> Value {
    Value::String(is.into())
}

/// `doc:1 doc/title is`, written into `at` under `cardinality`.
fn write(changes: &mut Changes, at: &str, is: Value, cardinality: Cardinality) {
    let the: Relation = "doc/title".parse().expect("a relation");
    let of: Entity = "doc:1".parse().expect("an entity");
    let at: Entity = at.parse().expect("a layer");
    match at == memory_layer() {
        true => changes.associate(the, of, is, cardinality),
        false => changes.associate_in(at, the, of, is, cardinality),
    }
}

fn one(at: &str, is: &str) -> Changes {
    let mut changes = Changes::new();
    write(&mut changes, at, text(is), Cardinality::One);
    changes
}

/// What `retractions` was told was replaced, one line a fact.
fn told(retractions: &Retractions) -> Vec<String> {
    let line = |crate::Replaced { layer, fact }| {
        let is = match fact.is {
            Value::String(is) => is,
            is => format!("{is:?}"),
        };
        format!("{layer} {} {} {is}", fact.of, fact.the)
    };
    retractions.take_replaced().into_iter().map(line).collect()
}

async fn fixture<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<(Branch, Stack)> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let notes = LayerDeclaration::new("memory:notes".parse()?, LayerType::Branch);
    let commit = branch.transaction().assert(notes).commit();
    commit.publish().perform(operator).await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    Ok((branch, stack))
}

/// Commit `changes` through `stack`, and what the commit told.
async fn commit<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    changes: Changes,
) -> Result<Vec<String>> {
    let retractions = Retractions::new();
    let transaction = stack.transaction().integrate(changes).tell(&retractions);
    transaction.commit().publish().perform(operator).await?;
    Ok(told(&retractions))
}

/// `doc/title` of a document that has a `doc/name` is that name.
fn named_rule() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "name": { "the": "doc/name", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "title" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// A write takes the place of what its own layer stores. What another layer
/// holds is not it, nor what a rule derives, though a read may show either.
async fn from_its_own_layer<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for rule in [false, true] {
        for held in LAYERS {
            for into in LAYERS {
                let (_, stack) = fixture(operator, peer).await?;
                if rule {
                    let mut name = Changes::new();
                    let derived = text("derived");
                    name.associate(
                        "doc/name".parse()?,
                        "doc:1".parse()?,
                        derived,
                        Cardinality::One,
                    );
                    let transaction = stack.transaction().assert(named_rule()?).integrate(name);
                    transaction.commit().publish().perform(operator).await?;
                }
                assert_eq!(commit(&stack, operator, one(held, "old")).await?, [""; 0]);
                let was = match held == into {
                    true => vec![format!("{into} doc:1 doc/title old")],
                    false => vec![],
                };
                assert_eq!(
                    commit(&stack, operator, one(into, "new")).await?,
                    was,
                    "held in {held}, written into {into}, a rule: {rule}"
                );
                // What it wrote is what the next one finds, the same value too.
                for is in ["new", "newer"] {
                    assert_eq!(
                        commit(&stack, operator, one(into, is)).await?,
                        [format!("{into} doc:1 doc/title new")],
                        "held in {held}, written into {into}, a rule: {rule}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// What stood before the commit is told, once, whatever else the transaction
/// does to the cell and in whatever order. A value added to many takes the
/// place of none, and one retracted is told as a retraction besides.
async fn whatever_the_order<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for at in LAYERS {
        let retract = |changes: &mut Changes| {
            let (the, of) = ("doc/title".parse(), "doc:1".parse());
            let layer: Entity = at.parse().expect("a layer");
            let (the, of) = (the.expect("a relation"), of.expect("an entity"));
            match layer == memory_layer() {
                true => changes.dissociate(the, of, text("old")),
                false => changes.dissociate_in(layer, the, of, text("old")),
            }
        };
        let first = |changes: &mut Changes| write(changes, at, text("a"), Cardinality::One);
        let second = |changes: &mut Changes| write(changes, at, text("b"), Cardinality::One);
        let beside = |changes: &mut Changes| write(changes, at, text("c"), Cardinality::Many);
        let orders: [&[Write]; 6] = [
            &[&first, &second],
            &[&second, &first],
            &[&retract, &first],
            &[&first, &retract],
            &[&beside, &first],
            &[&first, &beside],
        ];
        for (order, writes) in orders.into_iter().enumerate() {
            let (_, stack) = fixture(operator, peer).await?;
            commit(&stack, operator, one(at, "old")).await?;
            let mut changes = Changes::new();
            writes.iter().for_each(|write| write(&mut changes));
            assert_eq!(
                commit(&stack, operator, changes).await?,
                [format!("{at} doc:1 doc/title old")],
                "order {order}"
            );
        }
        let (_, stack) = fixture(operator, peer).await?;
        commit(&stack, operator, one(at, "old")).await?;
        let mut changes = Changes::new();
        beside(&mut changes);
        assert_eq!(commit(&stack, operator, changes).await?, [""; 0]);
    }
    Ok(())
}

/// A value of each kind takes the place of one of its kind, and a number read
/// through its type is told as it is stored.
async fn of_its_kind<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (_, stack) = fixture(operator, peer).await?;
    let mut changes = Changes::new();
    write(&mut changes, "memory:", text("old"), Cardinality::One);
    write(
        &mut changes,
        "memory:",
        Value::from(4.3f64),
        Cardinality::One,
    );
    assert_eq!(commit(&stack, operator, changes).await?, [""; 0]);
    let number = |is: Value| {
        let mut changes = Changes::new();
        changes.associate_through(
            "doc/title".parse().expect("a relation"),
            "doc:1".parse().expect("an entity"),
            is,
            Cardinality::One,
            Some(ValueDataType::SignedInt),
        );
        changes
    };
    let stored = format!("memory: doc:1 doc/title {:?}", Value::from(4.3f64));
    for is in [4i128, 5] {
        assert_eq!(
            commit(&stack, operator, number(Value::from(is))).await?,
            from_ref(&stored),
            "{is} is written"
        );
    }
    assert_eq!(
        commit(&stack, operator, one("memory:", "new")).await?,
        ["memory: doc:1 doc/title old"]
    );
    Ok(())
}

/// Each link of a staged chain tells what the links before it left, and a
/// transaction built again over a head another writer moved tells what that
/// writer left.
async fn by_the_try_that_landed<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for at in LAYERS {
        let (_, stack) = fixture(operator, peer).await?;
        let (first, second) = (Retractions::new(), Retractions::new());
        let link = stack.transaction().integrate(one(at, "a")).tell(&first);
        let batch = link.commit().perform(operator).await?;
        let link = batch.transaction().integrate(one(at, "b")).tell(&second);
        let batch = link.commit().perform(operator).await?;
        batch.publish().perform(operator).await?;
        assert_eq!(told(&first), [""; 0]);
        assert_eq!(told(&second), [format!("{at} doc:1 doc/title a")]);
    }

    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let other = repo.branch("main").open().perform(operator).await?;
    let retractions = Retractions::new();
    let mut tries = 0;
    branch
        .transact(|transaction| {
            tries += 1;
            let (first, other, retractions) = (tries == 1, &other, &retractions);
            async move {
                if first {
                    let commit = other.transaction().integrate(one("memory:", "theirs"));
                    commit.commit().publish().perform(operator).await?;
                }
                let transaction = transaction.integrate(one("memory:", "ours"));
                Ok::<_, CommitError>(transaction.tell(retractions))
            }
        })
        .perform(operator)
        .await?;
    assert_eq!(tries, 2, "the first try lost");
    assert_eq!(told(&retractions), ["memory: doc:1 doc/title theirs"]);
    Ok(())
}

macro_rules! on_both {
    ($scenario:ident, $volatile:ident, $filesystem:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (operator, peer) = test_session_with_peer().await;
            $scenario(&operator, &peer).await
        }

        /// Native only: the filesystem provider is the native one. In the
        /// browser the volatile run of the same scenario pins it.
        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
            $scenario(&operator, &peer).await
        }
    };
}

on_both!(
    from_its_own_layer,
    it_tells_what_a_write_replaced_in_its_own_layer,
    it_tells_what_a_write_replaced_in_its_own_layer_on_the_filesystem
);
on_both!(
    whatever_the_order,
    it_tells_what_stood_before_in_any_order,
    it_tells_what_stood_before_in_any_order_on_the_filesystem
);
on_both!(
    of_its_kind,
    it_tells_the_replaced_value_of_each_kind,
    it_tells_the_replaced_value_of_each_kind_on_the_filesystem
);
on_both!(
    by_the_try_that_landed,
    it_tells_what_the_try_that_landed_replaced,
    it_tells_what_the_try_that_landed_replaced_on_the_filesystem
);
