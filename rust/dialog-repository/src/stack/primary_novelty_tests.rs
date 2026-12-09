//! A rule head landing in the primary is novel unless the primary holds
//! it, as a head landing in a named layer is novel unless that layer
//! holds it. What another layer holds of the cell, a session layer or a
//! durable one, neither stops an assertion into the primary nor makes a
//! retraction from it, and a head of cardinality one succeeds the
//! primary's own claim of the cell. Run on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Entity, Fact, Selector, Statement as _};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeQuery, InductiveRule, Premise, Proposition, Term};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, LayerDeclaration, LayerType, Stack};

/// The session layer the tests write into.
fn session_a() -> Entity {
    "session:a".parse().expect("a layer")
}

/// The durable layer the tests write into.
fn notes() -> Entity {
    "memory:notes".parse().expect("a layer")
}

fn doc() -> Entity {
    "doc:1".parse().expect("an entity")
}

/// A premise reading `the` of `?this` into `?title`, in `at` when one
/// is named.
fn premise(the: &str, at: Option<&Entity>) -> Json {
    let mut field = json!({ "the": the, "as": "text:" });
    if let Some(at) = at {
        field["in"] = json!(at.to_string());
    }
    json!({
        "assert": { "with": { "title": field } },
        "where": {
            "this": { "?": { "name": "this" } },
            "title": { "?": { "name": "title" } }
        }
    })
}

/// A rule of `polarity` (`assert!` or `retract!`) writing `doc/title`
/// of `?this`, naming no layer, from `when`.
fn title_rule(polarity: &str, when: Json) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        polarity: { "with": { "title": {
            "the": "doc/title", "as": "text:", "cardinality": "one"
        } } },
        "when": [when]
    }))?)
}

/// A branch declaring `session:a` and `memory:notes`, with `rule`
/// installed, and a stack over it.
async fn fixture<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    rule: InductiveRule,
) -> Result<(Branch, Stack)> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(session_a(), LayerType::Session))
        .assert(LayerDeclaration::new(notes(), LayerType::Branch))
        .assert(rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    Ok((branch, stack))
}

/// Write `doc:1 doc/title` as `text` through `stack`, into `at` when
/// one is named, else into the primary, in one commit.
async fn title<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    text: &str,
    at: Option<&Entity>,
) -> Result<()> {
    let mut changes = dialog_corpus::Changes::new();
    let title = dialog_query::the!("doc/title")
        .of(doc())
        .is(text.to_string());
    match at {
        Some(at) => title.at(at.clone()).assert(&mut changes),
        None => title.assert(&mut changes),
    }
    stack
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(())
}

/// Every `doc/title` claim of `doc:1` the primary's tree stores.
async fn stored<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    branch.refresh(operator).await?;
    let selector: Selector<Constrained> = Selector::new().the("doc/title".parse()?).of(doc());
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

/// Every `doc/title` row of `doc:1` `session:a` holds.
fn held_in_a(stack: &Stack) -> Vec<String> {
    let memory = stack
        .layer(&session_a())
        .and_then(|layer| layer.ephemeral())
        .expect("the stack holds session:a");
    let mut values: Vec<String> = memory
        .scan(
            &Selector::new()
                .the("doc/title".parse().expect("a relation"))
                .of(doc()),
        )
        .iter()
        .map(|fact| format!("{:?}", fact.is))
        .collect();
    values.sort();
    values
}

/// Every `doc/title` of `doc:1` a read through `stack` finds in
/// `layer`, sorted.
async fn read_in<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    layer: &Entity,
) -> Result<Vec<String>> {
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from(
            "doc/title".parse::<dialog_corpus::Relation>()?,
        )),
        Term::from(doc()),
        Term::var("v"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    )
    .with_layer(Term::Constant(dialog_corpus::Value::Entity(layer.clone())));
    let rows: Vec<PremiseRow> = stack
        .query()
        .select(PremiseQuery::new(
            vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
            ["v"],
        )?)
        .perform(operator)
        .try_vec()
        .await?;
    let mut rows: Vec<String> = rows
        .iter()
        .filter_map(|row| row.get("v").map(|v| format!("{v:?}")))
        .collect();
    rows.sort();
    Ok(rows)
}

/// What a read through `stack` finds of `doc:1 doc/title` in the
/// primary, `session:a` and `memory:notes`, in that order.
async fn by_layer<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
) -> Result<[Vec<String>; 3]> {
    Ok([
        read_in(stack, operator, &dialog_corpus::memory_layer()).await?,
        read_in(stack, operator, &session_a()).await?,
        read_in(stack, operator, &notes()).await?,
    ])
}

fn text(value: &str) -> String {
    format!("{:?}", dialog_corpus::Value::String(value.into()))
}

/// A rule writing into the primary the `doc/title` it reads in
/// `session:a` writes it there, though `session:a` holds it: the
/// primary holds one claim of it and `session:a` keeps its own. The
/// rule's own write is the next round's stimulus and, the primary now
/// holding it, writes nothing more: the commit converges. A second
/// commit writing the same row into `session:a` fires the rule again
/// and writes nothing into the primary, whose head stays.
async fn session_held<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = title_rule("assert!", premise("doc/title", Some(&session_a())))?;
    let (branch, stack) = fixture(operator, peer, rule).await?;
    let before = branch.revision();

    title(&stack, operator, "x", Some(&session_a())).await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("x")],
        "the rule wrote its head into the primary, once"
    );
    assert_eq!(
        held_in_a(&stack),
        vec![text("x")],
        "session:a keeps its own"
    );
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("x")], vec![text("x")], vec![]],
        "a read through the stack finds it in the primary and in session:a"
    );
    let after = branch.revision();
    assert_ne!(after, before, "the primary moved for the rule's head");

    title(&stack, operator, "x", Some(&session_a())).await?;
    assert_eq!(
        branch.revision(),
        after,
        "a second firing writes nothing into the primary, which holds the head"
    );
    assert_eq!(stored(&branch, operator).await?, vec![text("x")]);
    assert_eq!(held_in_a(&stack), vec![text("x")]);
    Ok(())
}

/// A rule writing into the primary the `doc/title` it reads in the
/// durable layer `memory:notes` writes it there, though `memory:notes`
/// holds it, and the layer keeps its own.
async fn durable_held<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = title_rule("assert!", premise("doc/title", Some(&notes())))?;
    let (branch, stack) = fixture(operator, peer, rule).await?;

    title(&stack, operator, "x", Some(&notes())).await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("x")],
        "the rule wrote its head into the primary, once"
    );
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("x")], vec![], vec![text("x")]],
        "and memory:notes keeps its own"
    );

    title(&stack, operator, "x", Some(&notes())).await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("x")],
        "a second firing writes nothing more into the primary"
    );
    Ok(())
}

/// A rule installed once `at` holds `doc/title` from an earlier commit
/// fires on its installation, and writes into the primary the title it
/// reads in `at`, which keeps its own. A second firing writes nothing
/// more into the primary.
async fn held_earlier<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    at: Entity,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(session_a(), LayerType::Session))
        .assert(LayerDeclaration::new(notes(), LayerType::Branch))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    title(&stack, operator, "x", Some(&at)).await?;
    assert!(stored(&branch, operator).await?.is_empty());

    let rule = title_rule("assert!", premise("doc/title", Some(&at)))?;
    stack
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("x")],
        "the rule wrote its head into the primary on its installation"
    );
    let mut expected: [Vec<String>; 3] = [vec![text("x")], vec![], vec![]];
    expected[if at == session_a() { 1 } else { 2 }] = vec![text("x")];
    assert_eq!(by_layer(&stack, operator).await?, expected);

    title(&stack, operator, "x", Some(&at)).await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("x")],
        "a second firing writes nothing more into the primary"
    );
    assert_eq!(by_layer(&stack, operator).await?, expected);
    Ok(())
}

async fn session_held_earlier<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    held_earlier(operator, peer, session_a()).await
}

async fn durable_held_earlier<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    held_earlier(operator, peer, notes()).await
}

/// A head of cardinality one landing in the primary succeeds the
/// primary's claim of the cell, whatever `at` holds of it: the primary
/// holds `y`, `at` takes `x`, and the rule copying `at`'s title into the
/// primary leaves the primary holding `x` alone, `at` keeping its own.
async fn succeeds_primary<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    at: Entity,
) -> Result<()> {
    let rule = title_rule("assert!", premise("doc/title", Some(&at)))?;
    let (branch, stack) = fixture(operator, peer, rule).await?;
    title(&stack, operator, "y", None).await?;
    assert_eq!(stored(&branch, operator).await?, vec![text("y")]);

    title(&stack, operator, "x", Some(&at)).await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("x")],
        "the head succeeds the primary's claim"
    );
    let mut expected: [Vec<String>; 3] = [vec![text("x")], vec![], vec![]];
    expected[if at == session_a() { 1 } else { 2 }] = vec![text("x")];
    assert_eq!(by_layer(&stack, operator).await?, expected);
    Ok(())
}

async fn succeeds_primary_beside_session<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    succeeds_primary(operator, peer, session_a()).await
}

async fn succeeds_primary_beside_durable<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    succeeds_primary(operator, peer, notes()).await
}

/// A head naming no layer follows the selection into `session:a`, and
/// is judged there: novel while `session:a` does not hold it, though
/// the primary does, and no news once it does. The primary is not
/// written either time.
async fn selected<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = title_rule("assert!", premise("doc/draft", None))?;
    let (branch, stack) = fixture(operator, peer, rule).await?;
    title(&stack, operator, "x", None).await?;
    assert_eq!(stored(&branch, operator).await?, vec![text("x")]);
    stack.select(Some(session_a())).perform(operator).await?;
    let before = branch.revision();

    let draft = dialog_query::the!("doc/draft")
        .of(doc())
        .is("x".to_string());
    stack.assert(draft).perform(operator).await?;
    assert_eq!(
        held_in_a(&stack),
        vec![text("x")],
        "the head lands in the selected layer, which did not hold it"
    );
    assert_eq!(branch.revision(), before, "and the primary is not written");
    assert_eq!(stored(&branch, operator).await?, vec![text("x")]);

    let draft = dialog_query::the!("doc/draft")
        .of(doc())
        .is("x".to_string());
    stack.assert(draft).perform(operator).await?;
    assert_eq!(
        held_in_a(&stack),
        vec![text("x")],
        "no news the second time"
    );
    assert_eq!(branch.revision(), before);
    Ok(())
}

/// A `retract!` rule retracting from the primary a `doc/title` only
/// `session:a` holds has nothing to retract there: the primary is not
/// written, and `session:a` keeps its row, read through the stack.
async fn retract_absent<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = title_rule("retract!", premise("doc/title", Some(&session_a())))?;
    let (branch, stack) = fixture(operator, peer, rule).await?;
    let before = branch.revision();

    title(&stack, operator, "x", Some(&session_a())).await?;
    assert_eq!(
        branch.revision(),
        before,
        "the primary holds nothing to retract, and is not written"
    );
    assert!(stored(&branch, operator).await?.is_empty());
    assert_eq!(
        held_in_a(&stack),
        vec![text("x")],
        "session:a keeps its own"
    );
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![], vec![text("x")], vec![]]
    );
    Ok(())
}

/// A `retract!` rule retracting from the primary a `doc/title` the
/// primary holds and `session:a` holds too retracts the primary's, and
/// `session:a` keeps its own.
async fn retract_held<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = title_rule("retract!", premise("doc/title", Some(&session_a())))?;
    let (branch, stack) = fixture(operator, peer, rule).await?;
    title(&stack, operator, "x", None).await?;
    assert_eq!(stored(&branch, operator).await?, vec![text("x")]);
    let before = branch.revision();

    title(&stack, operator, "x", Some(&session_a())).await?;
    assert!(
        stored(&branch, operator).await?.is_empty(),
        "the primary's claim is retracted"
    );
    assert_ne!(branch.revision(), before, "by a commit of the primary");
    assert_eq!(
        held_in_a(&stack),
        vec![text("x")],
        "session:a keeps its own"
    );
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![], vec![text("x")], vec![]]
    );
    Ok(())
}

/// With no stack, a rule writing into the primary writes its head once
/// and a second firing writes nothing more, as before.
async fn no_stack<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let rule = title_rule("assert!", premise("doc/draft", None))?;
    branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let draft = || {
        dialog_query::the!("doc/draft")
            .of(doc())
            .is("x".to_string())
    };

    branch
        .transaction()
        .assert(draft())
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(stored(&branch, operator).await?, vec![text("x")]);

    branch
        .transaction()
        .assert(draft())
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("x")],
        "a second firing writes nothing more"
    );
    Ok(())
}

/// With no stack, the branch's session overlay is the layer `session:`
/// beside the primary, which no commit persists: a rule writing into the
/// primary a `doc/title` the overlay holds writes it there, so it stays
/// once the overlay is cleared.
async fn no_stack_overlay<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let rule = title_rule("assert!", premise("doc/draft", None))?;
    branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    branch.overlay().assert(
        dialog_query::the!("doc/title")
            .of(doc())
            .is("x".to_string()),
    )?;

    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/draft")
                .of(doc())
                .is("x".to_string()),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.overlay().clear();
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("x")],
        "the head is in the primary, the overlay cleared"
    );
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
    session_held,
    it_writes_into_the_primary_what_a_session_layer_holds,
    it_writes_into_the_primary_what_a_session_layer_holds_on_the_filesystem
);
on_both!(
    durable_held,
    it_writes_into_the_primary_what_a_durable_layer_holds,
    it_writes_into_the_primary_what_a_durable_layer_holds_on_the_filesystem
);
on_both!(
    session_held_earlier,
    it_writes_into_the_primary_what_a_session_layer_held_before_the_rule,
    it_writes_into_the_primary_what_a_session_layer_held_before_the_rule_on_the_filesystem
);
on_both!(
    durable_held_earlier,
    it_writes_into_the_primary_what_a_durable_layer_held_before_the_rule,
    it_writes_into_the_primary_what_a_durable_layer_held_before_the_rule_on_the_filesystem
);
on_both!(
    succeeds_primary_beside_session,
    it_succeeds_the_primarys_claim_beside_a_session_layer,
    it_succeeds_the_primarys_claim_beside_a_session_layer_on_the_filesystem
);
on_both!(
    succeeds_primary_beside_durable,
    it_succeeds_the_primarys_claim_beside_a_durable_layer,
    it_succeeds_the_primarys_claim_beside_a_durable_layer_on_the_filesystem
);
on_both!(
    selected,
    it_judges_a_head_following_the_selection_within_the_selected_layer,
    it_judges_a_head_following_the_selection_within_the_selected_layer_on_the_filesystem
);
on_both!(
    retract_absent,
    it_retracts_nothing_from_the_primary_that_only_a_session_layer_holds,
    it_retracts_nothing_from_the_primary_that_only_a_session_layer_holds_on_the_filesystem
);
on_both!(
    retract_held,
    it_retracts_the_primarys_claim_a_session_layer_also_holds,
    it_retracts_the_primarys_claim_a_session_layer_also_holds_on_the_filesystem
);
on_both!(
    no_stack,
    it_writes_a_head_into_a_branch_with_no_stack_once,
    it_writes_a_head_into_a_branch_with_no_stack_once_on_the_filesystem
);
on_both!(
    no_stack_overlay,
    it_writes_into_the_primary_what_the_session_overlay_of_a_branch_holds,
    it_writes_into_the_primary_what_the_session_overlay_of_a_branch_holds_on_the_filesystem
);
