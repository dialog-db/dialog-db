//! What a commit tells of the facts its transaction retracts
//! ([`Transaction::tell`](crate::Transaction::tell)), on the volatile and
//! the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{DeductiveRule, InductiveRule};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{
    Branch, CommitError, LayerDeclaration, LayerType, Retractions, Stack, memory_layer,
    session_layer,
};

fn layer(name: &str) -> Entity {
    name.parse().expect("a layer")
}

/// `of doc/title is`, asserted into `layer` or retracted from it.
fn write(changes: &mut Changes, asserted: bool, at: &Entity, of: &str, the: &str, is: &str) {
    let the: Relation = the.parse().expect("a relation");
    let of: Entity = of.parse().expect("an entity");
    let is = Value::String(is.into());
    let primary = *at == memory_layer();
    match (asserted, primary) {
        (true, true) => changes.associate(the, of, is, Cardinality::Many),
        (true, false) => changes.associate_in(at.clone(), the, of, is, Cardinality::Many),
        (false, true) => changes.dissociate(the, of, is),
        (false, false) => changes.dissociate_in(at.clone(), the, of, is),
    }
}

fn asserted(at: &Entity, of: &str, the: &str, is: &str) -> Changes {
    let mut changes = Changes::new();
    write(&mut changes, true, at, of, the, is);
    changes
}

fn retracted(at: &Entity, of: &str, the: &str, is: &str) -> Changes {
    let mut changes = Changes::new();
    write(&mut changes, false, at, of, the, is);
    changes
}

/// What `retractions` was told, one line a fact: the layer, the fact and
/// whether it was held.
fn told(retractions: &Retractions) -> Vec<String> {
    retractions
        .take()
        .into_iter()
        .map(|retraction| {
            let Value::String(is) = &retraction.fact.is else {
                panic!("a text value")
            };
            format!(
                "{} {} {} {is} {}",
                retraction.layer, retraction.fact.of, retraction.fact.the, retraction.held
            )
        })
        .collect()
}

/// A branch declaring `memory:notes`, and a stack over it.
async fn fixture<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<(Branch, Stack)> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(
            layer("memory:notes"),
            LayerType::Branch,
        ))
        .commit()
        .publish()
        .perform(operator)
        .await?;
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
    stack
        .transaction()
        .integrate(changes)
        .tell(&retractions)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(told(&retractions))
}

/// `doc/loud` of a document is its `doc/title`.
fn loud_rule() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "loud": { "the": "doc/loud", "as": "text:", "cardinality": "many" } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "loud" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// A fact held in each layer, or nowhere, retracted from each: the primary
/// and a durable layer tell of what they store themselves, and a session
/// layer, whose retraction hides what is stored beneath it, of that too.
async fn from_each_layer<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let layers = ["memory:", "memory:notes", "session:a"];
    for (held, expected) in [
        (Some("memory:"), [true, false, true]),
        (Some("memory:notes"), [false, true, true]),
        (Some("session:a"), [false, false, true]),
        (None, [false, false, false]),
    ] {
        for (from, expected) in layers.iter().zip(expected) {
            let (_, stack) = fixture(operator, peer).await?;
            if let Some(held) = held {
                let hold = asserted(&layer(held), "doc:1", "doc/title", "x");
                assert!(commit(&stack, operator, hold).await?.is_empty());
            }
            let retract = retracted(&layer(from), "doc:1", "doc/title", "x");
            assert_eq!(
                commit(&stack, operator, retract).await?,
                [format!("{from} doc:1 doc/title x {expected}")],
                "held in {held:?}"
            );
            // Taken, or hidden, or not there: it is not there now.
            let again = retracted(&layer(from), "doc:1", "doc/title", "x");
            assert_eq!(
                commit(&stack, operator, again).await?,
                [format!("{from} doc:1 doc/title x false")],
                "held in {held:?}, retracted again"
            );
        }
    }
    Ok(())
}

/// A fact a rule derives is not stored in any layer; stored beside its
/// derivation, it is.
async fn derived<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for from in ["memory:", "memory:notes", "session:a"] {
        let (_, stack) = fixture(operator, peer).await?;
        stack
            .transaction()
            .assert(loud_rule()?)
            .integrate(asserted(&memory_layer(), "doc:1", "doc/title", "x"))
            .commit()
            .publish()
            .perform(operator)
            .await?;
        let retract = || retracted(&layer(from), "doc:1", "doc/loud", "x");
        assert_eq!(
            commit(&stack, operator, retract()).await?,
            [format!("{from} doc:1 doc/loud x false")]
        );
        let hold = asserted(&layer(from), "doc:1", "doc/loud", "x");
        commit(&stack, operator, hold).await?;
        assert_eq!(
            commit(&stack, operator, retract()).await?,
            [format!("{from} doc:1 doc/loud x true")]
        );
    }
    Ok(())
}

/// A fact a session layer hides is still stored in the layer beneath: a
/// retraction from there takes it, whether a rule derives it too or not,
/// and one from another session layer finds nothing to hide. What a session
/// layer stores, another hides from no read, and takes nothing of.
async fn hidden<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for rule in [false, true] {
        for (at, beneath) in [
            ("memory:", true),
            ("memory:notes", true),
            ("session:c", false),
        ] {
            let (branch, stack) = fixture(operator, peer).await?;
            let mut transaction = stack.transaction();
            if rule {
                transaction = transaction.assert(loud_rule()?);
            }
            transaction
                .integrate(asserted(&memory_layer(), "doc:1", "doc/title", "x"))
                .integrate(asserted(&layer(at), "doc:1", "doc/loud", "x"))
                .commit()
                .publish()
                .perform(operator)
                .await?;
            let retract = |from: &str| retracted(&layer(from), "doc:1", "doc/loud", "x");
            for (from, held) in [
                ("session:a", beneath),
                ("session:b", false),
                (at, true),
                (at, false),
            ] {
                assert_eq!(
                    commit(&stack, operator, retract(from)).await?,
                    [format!("{from} doc:1 doc/loud x {held}")],
                    "in {at}, derived: {rule}"
                );
            }
            // It is gone from the layer, not hidden in this stack alone.
            branch.refresh(operator).await?;
            let fresh = branch.stack().perform(operator).await?;
            assert_eq!(
                commit(&fresh, operator, retract(at)).await?,
                [format!("{at} doc:1 doc/loud x false")],
                "in {at}, derived: {rule}"
            );
        }
    }
    Ok(())
}

/// A cell the transaction also writes under cardinality one, of a relation
/// a rule derives, is settled before it reaches the tree, and the facts
/// retracted from it are told of all the same.
async fn settled<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for rule in [false, true] {
        let (_, stack) = fixture(operator, peer).await?;
        let mut transaction = stack.transaction();
        if rule {
            transaction = transaction.assert(loud_rule()?);
        }
        transaction
            .integrate(asserted(&memory_layer(), "doc:1", "doc/title", "derived"))
            .integrate(asserted(&memory_layer(), "doc:1", "doc/loud", "stored"))
            .commit()
            .publish()
            .perform(operator)
            .await?;
        let mut changes = Changes::new();
        for is in ["stored", "derived", "absent"] {
            write(
                &mut changes,
                false,
                &memory_layer(),
                "doc:1",
                "doc/loud",
                is,
            );
        }
        changes.associate(
            "doc/loud".parse()?,
            "doc:1".parse()?,
            Value::String("new".into()),
            Cardinality::One,
        );
        assert_eq!(
            commit(&stack, operator, changes).await?,
            [
                "memory: doc:1 doc/loud stored true",
                "memory: doc:1 doc/loud derived false",
                "memory: doc:1 doc/loud absent false",
            ],
            "with the rule: {rule}"
        );
    }
    Ok(())
}

/// Each fact is listed once, by its layer, entity and attribute, and one
/// the transaction asserted before it retracted it is not.
async fn listed_once<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (_, stack) = fixture(operator, peer).await?;
    let (primary, a) = (memory_layer(), layer("session:a"));
    let mut hold = asserted(&primary, "doc:1", "doc/title", "x");
    write(&mut hold, true, &a, "doc:2", "doc/title", "x");
    commit(&stack, operator, hold).await?;

    let mut changes = Changes::new();
    for at in [&a, &primary] {
        for of in ["doc:2", "doc:1"] {
            for the in ["doc/title", "doc/loud"] {
                write(&mut changes, false, at, of, the, "x");
                write(&mut changes, false, at, of, the, "x");
            }
            write(&mut changes, true, at, of, "doc/title", "own");
            write(&mut changes, false, at, of, "doc/title", "own");
        }
        // Retracted, asserted again and retracted again.
        write(&mut changes, true, at, "doc:1", "doc/title", "x");
        write(&mut changes, false, at, "doc:1", "doc/title", "x");
    }
    assert_eq!(
        commit(&stack, operator, changes).await?,
        [
            "memory: doc:1 doc/loud x false",
            "memory: doc:1 doc/title x true",
            "memory: doc:2 doc/loud x false",
            "memory: doc:2 doc/title x false",
            "session:a doc:1 doc/loud x false",
            "session:a doc:1 doc/title x true",
            "session:a doc:2 doc/loud x false",
            "session:a doc:2 doc/title x true",
        ]
    );
    Ok(())
}

/// What an inductive rule retracts as the commit runs is the rule's, and
/// not listed, with the transaction's own retraction or alone.
async fn by_a_rule<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule: InductiveRule = serde_json::from_value(json!({
        "retract!": { "with": { "title": {
            "the": "doc/title", "as": "text:", "cardinality": "many"
        } } },
        "when": [
            {
                "assert": { "with": { "done": { "the": "doc/done", "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } }, "done": "yes" }
            },
            {
                "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "title" } }
                }
            }
        ]
    }))?;
    let (_, stack) = fixture(operator, peer).await?;
    stack
        .transaction()
        .assert(rule)
        .integrate(asserted(&memory_layer(), "doc:1", "doc/title", "x"))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let mut changes = asserted(&memory_layer(), "doc:1", "doc/done", "yes");
    write(
        &mut changes,
        false,
        &memory_layer(),
        "doc:1",
        "doc/loud",
        "x",
    );
    assert_eq!(
        commit(&stack, operator, changes).await?,
        ["memory: doc:1 doc/loud x false"]
    );
    // The rule did retract the title.
    let title = retracted(&memory_layer(), "doc:1", "doc/title", "x");
    assert_eq!(
        commit(&stack, operator, title).await?,
        ["memory: doc:1 doc/title x false"]
    );
    Ok(())
}

/// Each link of a staged chain tells of its own retractions, over what the
/// links before it left, and one not asked tells nothing.
async fn chained<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (_, stack) = fixture(operator, peer).await?;
    for at in ["memory:", "memory:notes", "session:a"] {
        let at = layer(at);
        let (first, second) = (Retractions::new(), Retractions::new());
        let batch = stack
            .transaction()
            .integrate(asserted(&at, "doc:1", "doc/title", "x"))
            .integrate(retracted(&at, "doc:1", "doc/title", "y"))
            .tell(&first)
            .commit()
            .perform(operator)
            .await?;
        let batch = batch
            .transaction()
            .integrate(retracted(&at, "doc:1", "doc/title", "x"))
            .tell(&second)
            .commit()
            .perform(operator)
            .await?;
        let batch = batch
            .retract(retracted(&at, "doc:1", "doc/title", "z"))
            .commit()
            .perform(operator)
            .await?;
        batch.publish().perform(operator).await?;
        assert_eq!(told(&first), [format!("{at} doc:1 doc/title y false")]);
        assert_eq!(told(&second), [format!("{at} doc:1 doc/title x true")]);
    }
    Ok(())
}

/// On a branch with no stack: a fact its session overlay holds is taken
/// from there by a retraction from the primary, and is told so.
async fn from_the_overlay<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for from in [memory_layer(), session_layer()] {
        let repo = test_repo(operator, peer).await;
        let branch = repo.branch("main").open().perform(operator).await?;
        for held in [true, false] {
            if held {
                let hold = asserted(&memory_layer(), "doc:1", "doc/title", "x");
                branch.overlay().assert(hold)?;
            }
            let retractions = Retractions::new();
            branch
                .transaction()
                .integrate(retracted(&from, "doc:1", "doc/title", "x"))
                .tell(&retractions)
                .commit()
                .publish()
                .perform(operator)
                .await?;
            branch.refresh(operator).await?;
            assert_eq!(
                told(&retractions),
                [format!("{from} doc:1 doc/title x {held}")]
            );
        }
    }
    Ok(())
}

/// A transaction built again because another writer moved the head tells of
/// the try that landed alone: the other writer took the fact first.
async fn over_a_moved_head<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let other = repo.branch("main").open().perform(operator).await?;
    let retract = || retracted(&memory_layer(), "doc:1", "doc/title", "x");
    branch
        .transact(|transaction| async move {
            let hold = asserted(&memory_layer(), "doc:1", "doc/title", "x");
            Ok::<_, CommitError>(transaction.integrate(hold))
        })
        .perform(operator)
        .await?;
    let (tries, retractions) = (AtomicUsize::new(0), Retractions::new());
    branch
        .transact(|transaction| {
            let (tries, retractions, other) = (&tries, &retractions, &other);
            async move {
                if tries.fetch_add(1, Ordering::SeqCst) == 0 {
                    other.refresh(operator).await?;
                    other
                        .transact(|transaction| async move {
                            // A fact of its own beside, or the two
                            // commits are one and the same.
                            let own = asserted(&memory_layer(), "doc:2", "doc/title", "y");
                            Ok::<_, CommitError>(transaction.integrate(retract()).integrate(own))
                        })
                        .perform(operator)
                        .await?;
                }
                Ok::<_, CommitError>(transaction.integrate(retract()).tell(retractions))
            }
        })
        .perform(operator)
        .await?;
    assert_eq!(tries.load(Ordering::SeqCst), 2, "the first try lost");
    assert_eq!(told(&retractions), ["memory: doc:1 doc/title x false"]);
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
    from_each_layer,
    it_tells_whether_the_layer_held_what_is_retracted_from_it,
    it_tells_whether_the_layer_held_what_is_retracted_from_it_on_the_filesystem
);
on_both!(
    derived,
    it_tells_that_a_derived_fact_was_not_stored,
    it_tells_that_a_derived_fact_was_not_stored_on_the_filesystem
);
on_both!(
    hidden,
    it_takes_a_fact_a_session_layer_hides,
    it_takes_a_fact_a_session_layer_hides_on_the_filesystem
);
on_both!(
    settled,
    it_tells_of_a_cell_settled_before_the_tree,
    it_tells_of_a_cell_settled_before_the_tree_on_the_filesystem
);
on_both!(
    listed_once,
    it_lists_each_fact_first_retracted_once,
    it_lists_each_fact_first_retracted_once_on_the_filesystem
);
on_both!(
    by_a_rule,
    it_lists_nothing_a_rule_retracts,
    it_lists_nothing_a_rule_retracts_on_the_filesystem
);
on_both!(
    chained,
    it_tells_each_link_of_a_chain_of_its_own,
    it_tells_each_link_of_a_chain_of_its_own_on_the_filesystem
);
on_both!(
    from_the_overlay,
    it_tells_that_a_branchs_overlay_held_a_fact,
    it_tells_that_a_branchs_overlay_held_a_fact_on_the_filesystem
);
on_both!(
    over_a_moved_head,
    it_tells_of_the_try_that_landed,
    it_tells_of_the_try_that_landed_on_the_filesystem
);
