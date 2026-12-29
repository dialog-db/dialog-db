//! A retraction a commit stages hides a row only in the layer it was
//! staged for, since the commit removes the fact from that layer alone:
//! a retraction from the primary leaves a session layer's or a durable
//! layer's row of the same fact, and a retraction from a layer leaves the
//! primary's and every other layer's. A read in the middle of the
//! transaction, a rule the commit evaluates, a read after the commit and
//! a subscription see the same rows, and a read naming no layer sees the
//! fact for as long as some layer holds it (dialog-db/dialog-db#1014).
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Relation, Selector, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeQuery, InductiveRule, Premise, Proposition, Term};
use futures_util::TryStreamExt as _;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::stack::transaction::StackTransaction;
use crate::{Branch, LayerDeclaration, LayerType, Stack};

fn session_a() -> Entity {
    "session:a".parse().expect("a layer")
}

fn session_b() -> Entity {
    "session:b".parse().expect("a layer")
}

fn notes() -> Entity {
    "memory:notes".parse().expect("a layer")
}

fn primary() -> Entity {
    dialog_corpus::memory_layer()
}

fn doc() -> Entity {
    "doc:1".parse().expect("an entity")
}

fn text(value: &str) -> String {
    format!("{:?}", Value::String(value.into()))
}

/// A branch declaring `memory:notes`, and a stack over it. `session:a`
/// and `session:b` need no declaration: each is made on its first write.
async fn fixture<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<(Branch, Stack)> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes(), LayerType::Branch))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    Ok((branch, stack))
}

/// Write `doc:1 doc/title` as `text` into each of `layers` (the primary
/// for `None`), under cardinality one, one commit each.
async fn hold<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    text: &str,
    layers: &[Option<&Entity>],
) -> Result<()> {
    for at in layers {
        let the: Relation = "doc/title".parse()?;
        let is = Value::String(text.into());
        let mut changes = Changes::new();
        match at {
            Some(at) => changes.associate_in((*at).clone(), the, doc(), is, Cardinality::One),
            None => changes.associate(the, doc(), is, Cardinality::One),
        }
        stack
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(operator)
            .await?;
    }
    Ok(())
}

/// The retraction of `doc:1 doc/title` `text` from `from` (the primary
/// for `None`).
fn retraction(text: &str, from: Option<&Entity>) -> Result<Changes> {
    let the: Relation = "doc/title".parse()?;
    let is = Value::String(text.into());
    let mut changes = Changes::new();
    match from {
        Some(from) => changes.dissociate_in(from.clone(), the, doc(), is),
        None => changes.dissociate(the, doc(), is),
    }
    Ok(changes)
}

/// A read of every `doc/title` of `doc:1` into `?v`, in `layer` when one
/// is named.
fn titles(layer: Option<&Entity>) -> Result<PremiseQuery> {
    let mut query = AttributeQuery::new(
        Term::from(QueryRelation::from("doc/title".parse::<Relation>()?)),
        Term::from(doc()),
        Term::var("v"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    if let Some(layer) = layer {
        query = query.with_layer(Term::Constant(Value::Entity(layer.clone())));
    }
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
        ["v"],
    )?)
}

fn values(rows: &[PremiseRow]) -> Vec<String> {
    let mut values: Vec<String> = rows
        .iter()
        .filter_map(|row| row.get("v").map(|v| format!("{v:?}")))
        .collect();
    values.sort();
    values
}

/// Every `doc/title` of `doc:1` a read through `stack` finds in `layer`,
/// or in every layer for `None`.
async fn read<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    layer: Option<&Entity>,
) -> Result<Vec<String>> {
    let rows: Vec<PremiseRow> = stack
        .query()
        .select(titles(layer)?)
        .perform(operator)
        .try_vec()
        .await?;
    Ok(values(&rows))
}

/// [`read`], in the middle of `transaction`.
async fn read_staged<S: PeerSpace>(
    transaction: &StackTransaction<&Branch>,
    operator: &Peer<S, Session>,
    layer: Option<&Entity>,
) -> Result<Vec<String>> {
    let rows: Vec<PremiseRow> = transaction
        .query()
        .select(titles(layer)?)
        .perform(operator)
        .try_vec()
        .await?;
    Ok(values(&rows))
}

/// What a read through `stack` finds in the primary, `session:a`,
/// `session:b` and `memory:notes`, in that order.
async fn by_layer<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
) -> Result<[Vec<String>; 4]> {
    Ok([
        read(stack, operator, Some(&primary())).await?,
        read(stack, operator, Some(&session_a())).await?,
        read(stack, operator, Some(&session_b())).await?,
        read(stack, operator, Some(&notes())).await?,
    ])
}

/// [`by_layer`], in the middle of `transaction`.
async fn by_layer_staged<S: PeerSpace>(
    transaction: &StackTransaction<&Branch>,
    operator: &Peer<S, Session>,
) -> Result<[Vec<String>; 4]> {
    Ok([
        read_staged(transaction, operator, Some(&primary())).await?,
        read_staged(transaction, operator, Some(&session_a())).await?,
        read_staged(transaction, operator, Some(&session_b())).await?,
        read_staged(transaction, operator, Some(&notes())).await?,
    ])
}

/// Every claim of `doc:1` under `the` the primary's tree stores, sorted.
async fn stored<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<String>> {
    branch.refresh(operator).await?;
    let selector: Selector<Constrained> = Selector::new().the(the.parse()?).of(doc());
    let facts: Vec<Fact> = branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(operator)
        .await?
        .try_collect()
        .await?;
    let mut values: Vec<String> = facts.iter().map(|fact| format!("{:?}", fact.is)).collect();
    values.sort();
    Ok(values)
}

/// A rule copying the `doc/title` `session:a` holds into `doc/copy` in
/// the primary where it is not there.
fn copy_rule() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "copy": {
            "the": "doc/copy", "as": "text:", "cardinality": "one"
        } } },
        "when": [{
            "assert": { "with": {
                "title": { "the": "doc/title", "as": "text:", "in": "session:a" }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "copy" } }
            }
        }],
        "unless": [{
            "assert": { "with": { "copy": { "the": "doc/copy", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "copy": { "?": { "name": "copy" } }
            }
        }]
    }))?)
}

/// The reproduction of dialog-db/dialog-db#1014: the primary and
/// `session:a` hold `x`, and one commit installs the rule copying
/// `session:a`'s title and retracts `x` from the primary. The rule reads
/// `session:a`'s `x`, which the retraction leaves, and copies it.
async fn retracted_from_primary<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (branch, stack) = fixture(operator, peer).await?;
    hold(&stack, operator, "x", &[None, Some(&session_a())]).await?;
    stack
        .transaction()
        .assert(copy_rule()?)
        .assert(retraction("x", None)?)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        stored(&branch, operator, "doc/copy").await?,
        vec![text("x")],
        "the rule reads session:a's x"
    );
    assert_eq!(
        stored(&branch, operator, "doc/title").await?,
        Vec::<String>::new()
    );
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![], vec![text("x")], vec![], vec![]]
    );
    Ok(())
}

/// The primary and `session:a` hold `x`, and one commit installs the rule
/// copying `session:a`'s title and writes `w` into the primary under
/// cardinality one, which succeeds the primary's `x`. The rule reads
/// `session:a`'s `x` and copies it. The primary's `x` stays beside `w`:
/// the write is settled against every layer's claims here, and it is
/// dialog-db/dialog-db#1010 that settles it against the primary's alone.
async fn succeeded_in_primary<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (branch, stack) = fixture(operator, peer).await?;
    hold(&stack, operator, "x", &[None, Some(&session_a())]).await?;
    let mut write = Changes::new();
    write.associate(
        "doc/title".parse()?,
        doc(),
        Value::String("w".into()),
        Cardinality::One,
    );
    stack
        .transaction()
        .assert(copy_rule()?)
        .assert(write)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        stored(&branch, operator, "doc/copy").await?,
        vec![text("x")],
        "the rule reads session:a's x"
    );
    assert_eq!(
        stored(&branch, operator, "doc/title").await?,
        vec![text("w"), text("x")]
    );
    assert_eq!(
        read(&stack, operator, Some(&session_a())).await?,
        vec![text("x")]
    );
    Ok(())
}

/// `x` held in each of `holders` (the primary for `None`), one commit
/// retracts it from `from`: a read in the middle of the transaction and
/// a read after the commit both find `expected` in the primary,
/// `session:a`, `session:b` and `memory:notes`.
async fn retract_beside<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    holders: &[Option<&Entity>],
    from: Option<&Entity>,
    expected: [Vec<String>; 4],
) -> Result<()> {
    let (_, stack) = fixture(operator, peer).await?;
    hold(&stack, operator, "x", holders).await?;
    let transaction = stack.transaction().assert(retraction("x", from)?);
    assert_eq!(
        by_layer_staged(&transaction, operator).await?,
        expected,
        "read in the middle of the transaction"
    );
    transaction.commit().publish().perform(operator).await?;
    assert_eq!(
        by_layer(&stack, operator).await?,
        expected,
        "read after the commit"
    );
    Ok(())
}

/// A retraction from the primary leaves `session:a`'s row.
async fn primary_beside_session<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let a = session_a();
    retract_beside(
        operator,
        peer,
        &[None, Some(&a)],
        None,
        [vec![], vec![text("x")], vec![], vec![]],
    )
    .await
}

/// A retraction from `session:a` leaves the primary's row.
async fn session_beside_primary<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let a = session_a();
    retract_beside(
        operator,
        peer,
        &[None, Some(&a)],
        Some(&a),
        [vec![text("x")], vec![], vec![], vec![]],
    )
    .await
}

/// A retraction from `session:a` leaves `session:b`'s row.
async fn session_beside_session<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (a, b) = (session_a(), session_b());
    retract_beside(
        operator,
        peer,
        &[Some(&a), Some(&b)],
        Some(&a),
        [vec![], vec![], vec![text("x")], vec![]],
    )
    .await
}

/// A retraction from the primary leaves `memory:notes`'s row.
async fn primary_beside_durable<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let notes = notes();
    retract_beside(
        operator,
        peer,
        &[None, Some(&notes)],
        None,
        [vec![], vec![], vec![], vec![text("x")]],
    )
    .await
}

/// A retraction from `memory:notes` leaves the primary's row.
async fn durable_beside_primary<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let notes = notes();
    retract_beside(
        operator,
        peer,
        &[None, Some(&notes)],
        Some(&notes),
        [vec![text("x")], vec![], vec![], vec![]],
    )
    .await
}

/// A retraction from `session:a` of a fact it does not hold hides the
/// fact beneath it, the primary's row among them, in the middle of the
/// transaction as after the commit, where the layer holds the
/// retraction as a tombstone.
async fn session_absent<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let a = session_a();
    retract_beside(
        operator,
        peer,
        &[None],
        Some(&a),
        [vec![], vec![], vec![], vec![]],
    )
    .await
}

/// The primary and `memory:notes` hold `x`, and one commit writes `w`
/// into the primary under cardinality one, which succeeds a claim of
/// `x`: the commit retracts it from the primary alone, so `memory:notes`
/// keeps its row, in the middle of the transaction as after the commit.
async fn succeeded_beside_durable<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (_, stack) = fixture(operator, peer).await?;
    hold(&stack, operator, "x", &[None, Some(&notes())]).await?;
    let mut write = Changes::new();
    write.associate(
        "doc/title".parse()?,
        doc(),
        Value::String("w".into()),
        Cardinality::One,
    );
    let transaction = stack.transaction().assert(write);
    assert_eq!(
        read_staged(&transaction, operator, Some(&notes())).await?,
        vec![text("x")],
        "read in the middle of the transaction"
    );
    transaction.commit().publish().perform(operator).await?;
    assert_eq!(
        read(&stack, operator, Some(&notes())).await?,
        vec![text("x")],
        "read after the commit"
    );
    Ok(())
}

/// The primary, `session:a` and `memory:notes` hold `x`, and one commit
/// writes `w` into `memory:notes` under cardinality one, which succeeds
/// that layer's `x`: a read in the middle of the transaction finds `w`
/// alone in `memory:notes`, as a read after the commit does, and every
/// other layer keeps its `x`.
async fn succeeded_in_durable<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (_, stack) = fixture(operator, peer).await?;
    hold(
        &stack,
        operator,
        "x",
        &[None, Some(&session_a()), Some(&notes())],
    )
    .await?;
    let mut write = Changes::new();
    write.associate_in(
        notes(),
        "doc/title".parse()?,
        doc(),
        Value::String("w".into()),
        Cardinality::One,
    );
    let transaction = stack.transaction().assert(write);
    let expected = [vec![text("x")], vec![text("x")], vec![], vec![text("w")]];
    assert_eq!(
        by_layer_staged(&transaction, operator).await?,
        expected,
        "read in the middle of the transaction"
    );
    transaction.commit().publish().perform(operator).await?;
    assert_eq!(
        by_layer(&stack, operator).await?,
        expected,
        "read after the commit"
    );
    Ok(())
}

/// The branch's session overlay, read through the stack as a part of the
/// primary, and `session:a` hold `x`, and one commit retracts `x` from
/// `session:a`: the overlay keeps its row, which the publish retracts
/// only for a retraction from the primary.
async fn overlay_beside_session<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (branch, stack) = fixture(operator, peer).await?;
    hold(&stack, operator, "x", &[Some(&session_a())]).await?;
    branch.overlay().assert(
        dialog_query::the!("doc/title")
            .of(doc())
            .is("x".to_string()),
    )?;
    let transaction = stack
        .transaction()
        .assert(retraction("x", Some(&session_a()))?);
    assert_eq!(
        by_layer_staged(&transaction, operator).await?,
        [vec![text("x")], vec![], vec![], vec![]],
        "read in the middle of the transaction"
    );
    transaction.commit().publish().perform(operator).await?;
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("x")], vec![], vec![], vec![]],
        "read after the commit"
    );
    Ok(())
}

/// A read naming no layer: `x` held in each of `holders`, one commit
/// retracts it from `from`, and a read in the middle of the transaction
/// and after the commit both find `expected`.
async fn layerless<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    holders: &[Option<&Entity>],
    from: Option<&Entity>,
    expected: Vec<String>,
) -> Result<()> {
    let (_, stack) = fixture(operator, peer).await?;
    hold(&stack, operator, "x", holders).await?;
    let transaction = stack.transaction().assert(retraction("x", from)?);
    assert_eq!(
        read_staged(&transaction, operator, None).await?,
        expected,
        "read in the middle of the transaction"
    );
    transaction.commit().publish().perform(operator).await?;
    assert_eq!(
        read(&stack, operator, None).await?,
        expected,
        "read after the commit"
    );
    Ok(())
}

/// A read naming no layer does not find a fact the commit retracts from
/// the one layer that held it, the primary or `session:a`, and finds it
/// while another layer holds it still.
async fn layerless_reads<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let a = session_a();
    layerless(operator, peer, &[None], None, vec![]).await?;
    layerless(operator, peer, &[Some(&a)], Some(&a), vec![]).await?;
    layerless(operator, peer, &[None, Some(&a)], None, vec![text("x")]).await?;
    layerless(operator, peer, &[None, Some(&a)], Some(&a), vec![text("x")]).await?;
    Ok(())
}

/// A subscription through the stack sees what the commit leaves: the
/// rule's copy of `session:a`'s `x` arrives, and `session:a`'s own row,
/// which the retraction from the primary leaves, does not move.
async fn subscribed<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (_, stack) = fixture(operator, peer).await?;
    hold(&stack, operator, "x", &[None, Some(&session_a())]).await?;
    let copies = AttributeQuery::new(
        Term::from(QueryRelation::from("doc/copy".parse::<Relation>()?)),
        Term::from(doc()),
        Term::var("v"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    let in_a = AttributeQuery::new(
        Term::from(QueryRelation::from("doc/title".parse::<Relation>()?)),
        Term::from(doc()),
        Term::var("v"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    )
    .with_layer(Term::Constant(Value::Entity(session_a())));
    let mut copies = stack.subscription(copies);
    let mut in_a = stack.subscription(in_a);
    let initial = copies.poll(operator).await?.expect("initial");
    assert!(initial.asserted.is_empty());
    let initial = in_a.poll(operator).await?.expect("initial");
    assert_eq!(
        initial
            .asserted
            .iter()
            .map(|claim| format!("{:?}", claim.is))
            .collect::<Vec<_>>(),
        vec![text("x")]
    );

    stack
        .transaction()
        .assert(copy_rule()?)
        .assert(retraction("x", None)?)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let delta = copies.poll(operator).await?.expect("the copy arrives");
    assert_eq!(
        delta
            .asserted
            .iter()
            .map(|claim| format!("{:?}", claim.is))
            .collect::<Vec<_>>(),
        vec![text("x")]
    );
    assert!(delta.retracted.is_empty());
    // The commit installs a rule, so the subscription may re-evaluate
    // and answer with a delta; nothing in it moves.
    if let Some(delta) = in_a.poll(operator).await? {
        assert!(delta.asserted.is_empty(), "session:a's row does not move");
        assert!(delta.retracted.is_empty(), "session:a's row does not move");
    }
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
    retracted_from_primary,
    it_copies_a_layers_row_the_commit_retracts_from_the_primary,
    it_copies_a_layers_row_the_commit_retracts_from_the_primary_on_the_filesystem
);
on_both!(
    succeeded_in_primary,
    it_copies_a_layers_row_a_write_succeeds_in_the_primary,
    it_copies_a_layers_row_a_write_succeeds_in_the_primary_on_the_filesystem
);
on_both!(
    primary_beside_session,
    it_keeps_a_session_layers_row_a_commit_retracts_from_the_primary,
    it_keeps_a_session_layers_row_a_commit_retracts_from_the_primary_on_the_filesystem
);
on_both!(
    session_beside_primary,
    it_keeps_the_primarys_row_a_commit_retracts_from_a_session_layer,
    it_keeps_the_primarys_row_a_commit_retracts_from_a_session_layer_on_the_filesystem
);
on_both!(
    session_beside_session,
    it_keeps_a_session_layers_row_a_commit_retracts_from_another,
    it_keeps_a_session_layers_row_a_commit_retracts_from_another_on_the_filesystem
);
on_both!(
    primary_beside_durable,
    it_keeps_a_durable_layers_row_a_commit_retracts_from_the_primary,
    it_keeps_a_durable_layers_row_a_commit_retracts_from_the_primary_on_the_filesystem
);
on_both!(
    durable_beside_primary,
    it_keeps_the_primarys_row_a_commit_retracts_from_a_durable_layer,
    it_keeps_the_primarys_row_a_commit_retracts_from_a_durable_layer_on_the_filesystem
);
on_both!(
    session_absent,
    it_hides_beneath_a_layer_what_a_commit_retracts_from_it_unheld,
    it_hides_beneath_a_layer_what_a_commit_retracts_from_it_unheld_on_the_filesystem
);
on_both!(
    succeeded_beside_durable,
    it_keeps_a_durable_layers_row_a_write_succeeds_in_the_primary,
    it_keeps_a_durable_layers_row_a_write_succeeds_in_the_primary_on_the_filesystem
);
on_both!(
    succeeded_in_durable,
    it_reads_a_durable_layers_write_as_succeeding_that_layers_claim,
    it_reads_a_durable_layers_write_as_succeeding_that_layers_claim_on_the_filesystem
);
on_both!(
    overlay_beside_session,
    it_keeps_the_overlays_row_a_commit_retracts_from_a_session_layer,
    it_keeps_the_overlays_row_a_commit_retracts_from_a_session_layer_on_the_filesystem
);
on_both!(
    layerless_reads,
    it_reads_no_layer_as_the_commit_leaves_every_layer,
    it_reads_no_layer_as_the_commit_leaves_every_layer_on_the_filesystem
);
on_both!(
    subscribed,
    it_subscribes_to_what_a_commit_retracting_from_the_primary_leaves,
    it_subscribes_to_what_a_commit_retracting_from_the_primary_leaves_on_the_filesystem
);
