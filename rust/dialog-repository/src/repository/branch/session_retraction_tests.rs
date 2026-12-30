//! A retraction a commit on a branch with no stack stages for
//! [`session:`](crate::SESSION) lands in the branch's session overlay,
//! so a read in the middle of the transaction reads that overlay as the
//! retraction leaves it: a row the overlay holds is gone, and a fact it
//! does not hold is hidden beneath it, the tree's row among them, as the
//! overlay's tombstone hides it once the commit lands. A rule the commit
//! evaluates reads the same. Run on the volatile and the filesystem
//! providers.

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
use crate::{Branch, Transaction, memory_layer, session_layer};

fn doc() -> Entity {
    "doc:1".parse().expect("an entity")
}

fn text(value: &str) -> String {
    format!("{:?}", Value::String(value.into()))
}

/// Where `x` is held before the commit: the primary's tree, the branch's
/// session overlay, or both.
#[derive(Clone, Copy)]
enum Held {
    Tree,
    Overlay,
    Both,
}

/// A branch with no stack holding `doc:1 doc/title` `x` as `held` says.
async fn fixture<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    held: Held,
) -> Result<Branch> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    if matches!(held, Held::Tree | Held::Both) {
        let mut changes = Changes::new();
        changes.associate(
            "doc/title".parse()?,
            doc(),
            Value::String("x".into()),
            Cardinality::One,
        );
        branch
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        branch.refresh(operator).await?;
    }
    if matches!(held, Held::Overlay | Held::Both) {
        branch.overlay().assert(
            dialog_query::the!("doc/title")
                .of(doc())
                .is("x".to_string()),
        )?;
    }
    Ok(branch)
}

/// The retraction of `doc:1 doc/title` `x` from `session:`.
fn retraction() -> Result<Changes> {
    let mut changes = Changes::new();
    changes.dissociate_in(
        session_layer(),
        "doc/title".parse::<Relation>()?,
        doc(),
        Value::String("x".into()),
    );
    Ok(changes)
}

/// A read of every `the` of `doc:1` into `?v`, in `layer` when one is
/// named.
fn read_of(the: &str, layer: Option<&Entity>) -> Result<PremiseQuery> {
    let mut query = AttributeQuery::new(
        Term::from(QueryRelation::from(the.parse::<Relation>()?)),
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

/// What a read of `doc/title` finds in `memory:`, in `session:` and in
/// every layer, in that order, through `branch`.
async fn by_layer<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<[Vec<String>; 3]> {
    let mut found: [Vec<String>; 3] = Default::default();
    for (slot, layer) in [Some(memory_layer()), Some(session_layer()), None]
        .iter()
        .enumerate()
    {
        let rows: Vec<PremiseRow> = branch
            .query()
            .select(read_of("doc/title", layer.as_ref())?)
            .perform(operator)
            .try_vec()
            .await?;
        found[slot] = values(&rows);
    }
    Ok(found)
}

/// [`by_layer`], in the middle of `transaction`.
async fn by_layer_staged<S: PeerSpace>(
    transaction: &Transaction<&Branch>,
    operator: &Peer<S, Session>,
) -> Result<[Vec<String>; 3]> {
    let mut found: [Vec<String>; 3] = Default::default();
    for (slot, layer) in [Some(memory_layer()), Some(session_layer()), None]
        .iter()
        .enumerate()
    {
        let rows: Vec<PremiseRow> = transaction
            .query()
            .select(read_of("doc/title", layer.as_ref())?)
            .perform(operator)
            .try_vec()
            .await?;
        found[slot] = values(&rows);
    }
    Ok(found)
}

/// `x` held as `held`, one commit retracts it from `session:`: a read in
/// the middle of the transaction and a read after the commit both find
/// `expected` in `memory:`, in `session:` and in every layer.
async fn retracted<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    held: Held,
    expected: [Vec<String>; 3],
) -> Result<()> {
    let branch = fixture(operator, peer, held).await?;
    let transaction = branch.transaction().assert(retraction()?);
    assert_eq!(
        by_layer_staged(&transaction, operator).await?,
        expected,
        "read in the middle of the transaction"
    );
    transaction.commit().publish().perform(operator).await?;
    branch.refresh(operator).await?;
    assert_eq!(
        by_layer(&branch, operator).await?,
        expected,
        "read after the commit"
    );
    Ok(())
}

/// The overlay holds `x`: the retraction removes its row.
async fn overlay_held<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    retracted(operator, peer, Held::Overlay, [vec![], vec![], vec![]]).await
}

/// The tree alone holds `x`: the overlay, not holding it, hides it
/// beneath itself, the tree's row with it.
async fn tree_held<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    retracted(operator, peer, Held::Tree, [vec![], vec![], vec![]]).await
}

/// The tree and the overlay hold `x`: the retraction removes the
/// overlay's row, and the tree's stays.
async fn both_held<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    retracted(
        operator,
        peer,
        Held::Both,
        [vec![text("x")], vec![], vec![text("x")]],
    )
    .await
}

/// The tree holds `x` and the overlay `w`, which stands before it: a
/// retraction from the primary under cardinality one takes the last, `x`,
/// and one that names `w` takes nothing.
async fn overlay_before_tree<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (named, left) in [("w", vec!["w", "x"]), ("x", vec!["w"])] {
        let branch = fixture(operator, peer, Held::Tree).await?;
        branch.overlay().assert(
            dialog_query::the!("doc/title")
                .of(doc())
                .is("w".to_string()),
        )?;
        let mut changes = Changes::new();
        changes.dissociate_through(
            "doc/title".parse::<Relation>()?,
            doc(),
            Value::String(named.into()),
            Cardinality::One,
            None,
        );
        let left: Vec<String> = left.into_iter().map(text).collect();
        let transaction = branch.transaction().assert(changes);
        let [_, _, staged] = by_layer_staged(&transaction, operator).await?;
        assert_eq!(staged, left, "{named}, in the middle of the transaction");
        transaction.commit().publish().perform(operator).await?;
        branch.refresh(operator).await?;
        let [_, _, read] = by_layer(&branch, operator).await?;
        assert_eq!(read, left, "{named}, after the commit");
    }
    Ok(())
}

/// The tree holds `x` and the overlay `w`, and one transaction asserts `c`
/// under cardinality one and then retracts `x`. `c` is the last, so the
/// retraction takes nothing: what is held is what the assertion alone leaves.
async fn replaced_beside_the_overlay<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let mut held = Vec::new();
    for retracts in [false, true] {
        let branch = fixture(operator, peer, Held::Tree).await?;
        branch.overlay().assert(
            dialog_query::the!("doc/title")
                .of(doc())
                .is("w".to_string()),
        )?;
        let the = "doc/title".parse::<Relation>()?;
        let value = |value: &str| Value::String(value.into());
        let mut changes = Changes::new();
        changes.associate(the.clone(), doc(), value("c"), Cardinality::One);
        if retracts {
            changes.dissociate_through(the, doc(), value("x"), Cardinality::One, None);
        }
        let transaction = branch.transaction().assert(changes);
        transaction.commit().publish().perform(operator).await?;
        branch.refresh(operator).await?;
        held.push(by_layer(&branch, operator).await?);
    }
    assert_eq!(held[0], held[1]);
    Ok(())
}

/// A rule copying the `doc/title` it reads in `layer`, or in every layer
/// for `None`, into `doc/copy` in the primary, where it is not there.
fn copy_rule(layer: Option<&Entity>) -> Result<InductiveRule> {
    let mut title = json!({ "the": "doc/title", "as": "text:" });
    if let Some(layer) = layer {
        title["in"] = json!(layer.to_string());
    }
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "copy": {
            "the": "doc/copy", "as": "text:", "cardinality": "one"
        } } },
        "when": [{
            "assert": { "with": { "title": title } },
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

/// Every `doc/copy` of `doc:1` the primary's tree stores.
async fn copies<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    branch.refresh(operator).await?;
    let selector: Selector<Constrained> = Selector::new().the("doc/copy".parse()?).of(doc());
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

/// `x` held as `held`, and one commit installs the rule copying the
/// title it reads in `layer` and retracts `x` from `session:`: the rule
/// reads what the commit leaves, and the tree stores `expected` copies.
async fn induced<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    held: Held,
    layer: Option<&Entity>,
    expected: Vec<String>,
) -> Result<()> {
    let branch = fixture(operator, peer, held).await?;
    branch
        .transaction()
        .assert(copy_rule(layer)?)
        .assert(retraction()?)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(copies(&branch, operator).await?, expected);
    Ok(())
}

/// A rule premised on `session:` does not read the overlay's `x` the
/// commit retracts from it.
async fn rule_on_session<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let session = session_layer();
    induced(operator, peer, Held::Overlay, Some(&session), vec![]).await?;
    induced(operator, peer, Held::Both, Some(&session), vec![]).await
}

/// A rule premised on the primary reads the tree's `x` the retraction
/// from `session:` leaves, and not the one it hides beneath the overlay.
async fn rule_on_primary<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let primary = memory_layer();
    induced(operator, peer, Held::Both, Some(&primary), vec![text("x")]).await?;
    induced(operator, peer, Held::Tree, Some(&primary), vec![]).await
}

/// A rule whose premise names no layer reads `x` while some layer holds
/// it.
async fn rule_on_any<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    induced(operator, peer, Held::Both, None, vec![text("x")]).await?;
    induced(operator, peer, Held::Overlay, None, vec![]).await?;
    induced(operator, peer, Held::Tree, None, vec![]).await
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
    overlay_held,
    it_removes_the_overlays_row_a_commit_retracts_from_the_session,
    it_removes_the_overlays_row_a_commit_retracts_from_the_session_on_the_filesystem
);
on_both!(
    tree_held,
    it_hides_the_trees_row_a_commit_retracts_from_the_session_unheld,
    it_hides_the_trees_row_a_commit_retracts_from_the_session_unheld_on_the_filesystem
);
on_both!(
    both_held,
    it_keeps_the_trees_row_a_commit_retracts_from_the_sessions_overlay,
    it_keeps_the_trees_row_a_commit_retracts_from_the_sessions_overlay_on_the_filesystem
);
on_both!(
    rule_on_session,
    it_reads_the_session_in_a_rule_as_the_commit_retracting_from_it_leaves_it,
    it_reads_the_session_in_a_rule_as_the_commit_retracting_from_it_leaves_it_on_the_filesystem
);
on_both!(
    rule_on_primary,
    it_reads_the_primary_in_a_rule_as_a_retraction_from_the_session_leaves_it,
    it_reads_the_primary_in_a_rule_as_a_retraction_from_the_session_leaves_it_on_the_filesystem
);
on_both!(
    rule_on_any,
    it_reads_every_layer_in_a_rule_as_a_retraction_from_the_session_leaves_it,
    it_reads_every_layer_in_a_rule_as_a_retraction_from_the_session_leaves_it_on_the_filesystem
);
on_both!(
    overlay_before_tree,
    it_takes_the_last_of_the_tree_and_the_overlay_from_the_primary,
    it_takes_the_last_of_the_tree_and_the_overlay_from_the_primary_on_the_filesystem
);
on_both!(
    replaced_beside_the_overlay,
    it_takes_nothing_for_a_value_the_transaction_replaced_beside_the_overlay,
    it_takes_nothing_for_a_value_the_transaction_replaced_beside_the_overlay_on_the_filesystem
);
