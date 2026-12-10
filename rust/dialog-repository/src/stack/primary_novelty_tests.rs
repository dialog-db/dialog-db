//! A rule head landing in the primary is novel unless the primary holds
//! it, as a head landing in a named layer is novel unless that layer
//! holds it. What another layer holds of the cell, a session layer or a
//! durable one, neither stops an assertion into the primary nor makes a
//! retraction from it, and a head of cardinality one succeeds the
//! primary's own claim of the cell. A direct write of cardinality one is
//! settled against the primary's claims alone too, so a rule's write and
//! a direct write to the same cell leave the same tree, except on a
//! branch with no stack whose commit also writes or retracts the cell in
//! `session:`: a known limit, as on main, pinned below beside the
//! overlay's. A branch's session overlay counts as the primary, with a
//! stack or without one, and the session metadata a rule restates is no
//! news. Within one commit, a rule's cardinality-one assertion into a
//! cell the commit writes directly is dropped only if that rule does not
//! read the cell it writes: a rule that reads the cell has seen the
//! direct write and succeeds it, and a rule copying the cell from
//! another layer or attribute is concurrent with the direct write, which
//! wins. The consequences and known limits the changelog
//! names are pinned here too, each doc giving main's outcome beside the
//! change's. Run on the volatile and the filesystem providers.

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
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, LayerDeclaration, LayerType, Stack, session_layer};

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

/// A branch declaring `session:a` and `memory:notes`, with `rules`
/// installed, and a stack over it.
async fn fixture<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    rules: Vec<InductiveRule>,
) -> Result<(Branch, Stack)> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let mut transaction = branch
        .transaction()
        .assert(LayerDeclaration::new(session_a(), LayerType::Session))
        .assert(LayerDeclaration::new(notes(), LayerType::Branch));
    for rule in rules {
        transaction = transaction.assert(rule);
    }
    transaction.commit().publish().perform(operator).await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    Ok((branch, stack))
}

/// The writes of `doc:1`, each `(attribute, text, layer)`, under
/// cardinality one, each into its layer when one is named, else into
/// the primary.
fn writes(rows: &[(&str, &str, Option<&Entity>)]) -> Result<Changes> {
    let mut changes = Changes::new();
    for (the, text, at) in rows {
        let the: Relation = the.parse()?;
        let is = Value::String((*text).into());
        match at {
            Some(at) => changes.associate_in((*at).clone(), the, doc(), is, Cardinality::One),
            None => changes.associate(the, doc(), is, Cardinality::One),
        }
    }
    Ok(changes)
}

/// Commit `rows` (see [`writes`]) through `stack`, in one commit.
async fn put<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    rows: &[(&str, &str, Option<&Entity>)],
) -> Result<()> {
    stack
        .transaction()
        .assert(writes(rows)?)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(())
}

/// Write `doc:1 doc/title` as `text` through `stack`, under cardinality
/// one, into `at` when one is named, else into the primary, in one
/// commit.
async fn title<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    text: &str,
    at: Option<&Entity>,
) -> Result<()> {
    put(stack, operator, &[("doc/title", text, at)]).await
}

/// Every `doc/title` claim of `doc:1` the primary's tree stores.
async fn stored<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    stored_of(branch, operator, "doc/title").await
}

/// Every claim of `doc:1` under `the` the primary's tree stores, sorted.
async fn stored_of<S: PeerSpace>(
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
    read_as(stack, operator, layer, dialog_query::Cardinality::Many).await
}

/// The `doc/title` of `doc:1` a read through `stack` elects in the
/// primary under cardinality one.
async fn elected<S: PeerSpace>(stack: &Stack, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    read_as(
        stack,
        operator,
        &dialog_corpus::memory_layer(),
        dialog_query::Cardinality::One,
    )
    .await
}

/// Every `doc/title` of `doc:1` a read through `stack` finds in
/// `layer` under `cardinality`, sorted.
async fn read_as<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    layer: &Entity,
    cardinality: dialog_query::Cardinality,
) -> Result<Vec<String>> {
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from("doc/title".parse::<Relation>()?)),
        Term::from(doc()),
        Term::var("v"),
        Term::blank(),
        Some(cardinality),
    )
    .with_layer(Term::Constant(Value::Entity(layer.clone())));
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
    format!("{:?}", Value::String(value.into()))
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
    let (branch, stack) = fixture(operator, peer, vec![rule]).await?;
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
    let (branch, stack) = fixture(operator, peer, vec![rule]).await?;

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
    let (branch, stack) = fixture(operator, peer, vec![rule]).await?;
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
    let (branch, stack) = fixture(operator, peer, vec![rule]).await?;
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
    let (branch, stack) = fixture(operator, peer, vec![rule]).await?;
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
    let (branch, stack) = fixture(operator, peer, vec![rule]).await?;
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

/// The branch's session overlay ([`Branch::overlay`]) holds `doc/title`
/// `x`, and a rule writes `x` into the primary from a commit made on the
/// branch itself, or through `branch.stack()`. Either way the overlay is
/// a part of the primary, which holds the head already: nothing is
/// written, and once the overlay is cleared the primary's tree holds no
/// title, as `Branch::overlay` promises of its rows.
async fn overlay_held<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    through_stack: bool,
) -> Result<()> {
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
    let before = branch.revision();

    let draft = writes(&[("doc/draft", "x", None)])?;
    if through_stack {
        let stack = branch.stack().perform(operator).await?;
        stack
            .transaction()
            .assert(draft)
            .commit()
            .publish()
            .perform(operator)
            .await?;
    } else {
        branch
            .transaction()
            .assert(draft)
            .commit()
            .publish()
            .perform(operator)
            .await?;
    }
    branch.refresh(operator).await?;
    assert_ne!(branch.revision(), before, "the draft committed");
    branch.overlay().clear();
    assert!(
        stored(&branch, operator).await?.is_empty(),
        "the head the overlay held was not written into the primary"
    );
    Ok(())
}

async fn overlay_held_bare<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    overlay_held(operator, peer, false).await
}

async fn overlay_held_through_stack<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    overlay_held(operator, peer, true).await
}

/// The rule copying `session:a`'s title into the primary.
fn to_primary() -> Result<InductiveRule> {
    title_rule("assert!", premise("doc/title", Some(&session_a())))
}

/// A rule copying the primary's title into `session:a` while `doc/sync`
/// is set. Its premises differ from [`to_primary`]'s, so the two are
/// distinct rules: a rule's identity does not take the `in:` of its
/// fields.
fn to_session() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "copy": {
            "the": "doc/title", "as": "text:", "cardinality": "one", "in": "session:a"
        } } },
        "when": [{
            "assert": { "with": {
                "source": { "the": "doc/title", "as": "text:", "in": "memory:" },
                "sync": { "the": "doc/sync", "as": "text:" }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "source": { "?": { "name": "copy" } },
                "sync": { "?": { "name": "sync" } }
            }
        }]
    }))?)
}

/// After a rule copies `session:a`'s `x` into the primary, a direct
/// write of `w` into the primary under cardinality one succeeds the
/// copy: the primary's tree holds `w` alone, as it does when `x` was
/// written into the primary directly, and `session:a` keeps `x`.
async fn direct_after_copy<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (branch, stack) = fixture(operator, peer, vec![to_primary()?]).await?;
    title(&stack, operator, "x", Some(&session_a())).await?;
    assert_eq!(stored(&branch, operator).await?, vec![text("x")]);
    title(&stack, operator, "w", None).await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("w")],
        "the direct write succeeds the rule's copy"
    );
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("w")], vec![text("x")], vec![]]
    );

    // The same cell written directly both times leaves the same tree.
    let (direct, stack) = fixture(operator, peer, vec![]).await?;
    title(&stack, operator, "x", Some(&session_a())).await?;
    title(&stack, operator, "x", None).await?;
    title(&stack, operator, "w", None).await?;
    assert_eq!(
        stored(&direct, operator).await?,
        stored(&branch, operator).await?,
        "a rule's write and a direct write of the cell leave the same tree"
    );
    Ok(())
}

/// A direct write of `x` into the primary under cardinality one
/// succeeds the primary's `y`, though `at` holds a newer `z`: the
/// primary's tree holds `x` alone, and `at` keeps `z`.
async fn direct_beside<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    at: Entity,
) -> Result<()> {
    let (branch, stack) = fixture(operator, peer, vec![]).await?;
    title(&stack, operator, "y", None).await?;
    title(&stack, operator, "z", Some(&at)).await?;
    title(&stack, operator, "x", None).await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("x")],
        "the write succeeds the primary's claim"
    );
    let mut expected: [Vec<String>; 3] = [vec![text("x")], vec![], vec![]];
    expected[if at == session_a() { 1 } else { 2 }] = vec![text("z")];
    assert_eq!(by_layer(&stack, operator).await?, expected);
    Ok(())
}

async fn direct_newer_session<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    direct_beside(operator, peer, session_a()).await
}

async fn direct_newer_durable<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    direct_beside(operator, peer, notes()).await
}

/// Two rules keep `session:a`'s title and the primary's in step: one
/// copies `session:a` into the primary, the other, while `doc/sync` is
/// set, the primary into `session:a`. A title written into `session:a`
/// lands in both and a repeat writes nothing more; a direct write into
/// the primary succeeds the copy there and is copied into `session:a`,
/// each holding the one title.
async fn two_way<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (branch, stack) = fixture(operator, peer, vec![to_primary()?, to_session()?]).await?;
    put(&stack, operator, &[("doc/sync", "on", None)]).await?;

    title(&stack, operator, "x", Some(&session_a())).await?;
    assert_eq!(stored(&branch, operator).await?, vec![text("x")]);
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("x")], vec![text("x")], vec![]]
    );
    let after = branch.revision();

    title(&stack, operator, "x", Some(&session_a())).await?;
    assert_eq!(branch.revision(), after, "a repeat writes nothing");
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("x")], vec![text("x")], vec![]]
    );

    title(&stack, operator, "w", None).await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("w")],
        "the direct write succeeds the copy in the primary"
    );
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("w")], vec![text("w")], vec![]],
        "and is copied into session:a"
    );
    Ok(())
}

/// A rule whose premise names no layer reads every layer, so a value
/// held only in `session:a` satisfies it; its head, landing in the
/// primary, which does not hold the value, writes it there durably.
/// That is the rule this change decides: a write is not dropped because
/// another layer holds its value.
async fn join_promotes<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "title": {
            "the": "doc/title", "as": "text:", "cardinality": "one"
        } } },
        "when": [{
            "assert": { "with": {
                "title": { "the": "doc/title", "as": "text:" },
                "flag": { "the": "doc/flag", "as": "text:" }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "title" } },
                "flag": { "?": { "name": "flag" } }
            }
        }]
    }))?;
    let (branch, stack) = fixture(operator, peer, vec![rule]).await?;
    title(&stack, operator, "x", Some(&session_a())).await?;
    assert!(stored(&branch, operator).await?.is_empty());

    put(&stack, operator, &[("doc/flag", "on", None)]).await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("x")],
        "the value session:a holds is written into the primary"
    );
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("x")], vec![text("x")], vec![]]
    );
    Ok(())
}

/// The metadata a query reads beside the lines, such as the session's
/// `dialog.session/operator`, stands for the primary without being
/// stored in it: a rule restating it into the primary writes nothing,
/// and the commit, which may not write the reserved `dialog.` namespace,
/// goes through with the tree holding none of it.
async fn metadata_restated<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "operator": {
            "the": "dialog.session/operator", "as": "Entity", "cardinality": "one"
        } } },
        "when": [{
            "assert": { "with": {
                "operator": { "the": "dialog.session/operator", "as": "Entity" },
                "draft": { "the": "doc/draft", "as": "text:" }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "operator": { "?": { "name": "operator" } },
                "draft": { "?": { "name": "draft" } }
            }
        }]
    }))?;
    branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let session: Entity = "db:session".parse()?;
    let mut changes = Changes::new();
    changes.associate(
        "doc/draft".parse()?,
        session.clone(),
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
    let selector: Selector<Constrained> = Selector::new()
        .the("dialog.session/operator".parse()?)
        .of(session);
    let facts: Vec<Fact> = branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(operator)
        .await?
        .try_collect()
        .await?;
    assert!(
        facts.is_empty(),
        "the operator is not written into the tree"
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
    overlay_held_bare,
    it_writes_nothing_the_session_overlay_of_a_branch_holds,
    it_writes_nothing_the_session_overlay_of_a_branch_holds_on_the_filesystem
);
on_both!(
    overlay_held_through_stack,
    it_writes_nothing_the_session_overlay_of_a_branch_holds_through_a_stack,
    it_writes_nothing_the_session_overlay_of_a_branch_holds_through_a_stack_on_the_filesystem
);
on_both!(
    direct_after_copy,
    it_succeeds_a_rules_copy_in_the_primary_with_a_direct_write,
    it_succeeds_a_rules_copy_in_the_primary_with_a_direct_write_on_the_filesystem
);
on_both!(
    direct_newer_session,
    it_succeeds_the_primarys_claim_with_a_direct_write_beside_a_session_layer,
    it_succeeds_the_primarys_claim_with_a_direct_write_beside_a_session_layer_on_the_filesystem
);
on_both!(
    direct_newer_durable,
    it_succeeds_the_primarys_claim_with_a_direct_write_beside_a_durable_layer,
    it_succeeds_the_primarys_claim_with_a_direct_write_beside_a_durable_layer_on_the_filesystem
);
on_both!(
    two_way,
    it_keeps_a_session_layer_and_the_primary_in_step_through_two_rules,
    it_keeps_a_session_layer_and_the_primary_in_step_through_two_rules_on_the_filesystem
);
on_both!(
    join_promotes,
    it_writes_into_the_primary_what_a_premise_naming_no_layer_reads_in_a_session_layer,
    it_writes_into_the_primary_what_a_premise_naming_no_layer_reads_in_a_session_layer_on_the_filesystem
);
on_both!(
    metadata_restated,
    it_writes_nothing_of_the_session_metadata_a_rule_restates,
    it_writes_nothing_of_the_session_metadata_a_rule_restates_on_the_filesystem
);

/// The primary's tree and the branch's session overlay both hold
/// `doc/title` `x`, and a direct write of `w` under cardinality one,
/// on the branch or through a stack, succeeds the tree's claim: the
/// tree holds `w` alone once the overlay is cleared.
async fn overlay_and_tree<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    through_stack: bool,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(writes(&[("doc/title", "x", None)])?)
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
    let write = writes(&[("doc/title", "w", None)])?;
    if through_stack {
        let stack = branch.stack().perform(operator).await?;
        stack
            .transaction()
            .assert(write)
            .commit()
            .publish()
            .perform(operator)
            .await?;
    } else {
        branch
            .transaction()
            .assert(write)
            .commit()
            .publish()
            .perform(operator)
            .await?;
    }
    branch.overlay().clear();
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("w")],
        "the write succeeds the tree's claim the overlay also holds"
    );
    Ok(())
}

async fn overlay_and_tree_bare<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    overlay_and_tree(operator, peer, false).await
}

async fn overlay_and_tree_through_stack<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    overlay_and_tree(operator, peer, true).await
}

on_both!(
    overlay_and_tree_bare,
    it_succeeds_a_claim_the_session_overlay_also_holds,
    it_succeeds_a_claim_the_session_overlay_also_holds_on_the_filesystem
);
on_both!(
    overlay_and_tree_through_stack,
    it_succeeds_a_claim_the_session_overlay_also_holds_through_a_stack,
    it_succeeds_a_claim_the_session_overlay_also_holds_through_a_stack_on_the_filesystem
);

/// A known limit, as on main: the branch's session overlay holds
/// `doc/title` `x` and the tree `y`. A direct write of `w` under
/// cardinality one elects the overlay's `x`, the newest row, which is no
/// claim of the tree and is not retracted, so the tree's `y` stays: the
/// tree holds `w` and `y` once the overlay is cleared.
async fn overlay_over_claim<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    through_stack: bool,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(writes(&[("doc/title", "y", None)])?)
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
    let write = writes(&[("doc/title", "w", None)])?;
    if through_stack {
        let stack = branch.stack().perform(operator).await?;
        stack
            .transaction()
            .assert(write)
            .commit()
            .publish()
            .perform(operator)
            .await?;
    } else {
        branch
            .transaction()
            .assert(write)
            .commit()
            .publish()
            .perform(operator)
            .await?;
    }
    branch.overlay().clear();
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("w"), text("y")],
        "the overlay's row is elected, so the tree's claim beneath it stays"
    );
    Ok(())
}

async fn overlay_over_claim_bare<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    overlay_over_claim(operator, peer, false).await
}

async fn overlay_over_claim_through_stack<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    overlay_over_claim(operator, peer, true).await
}

on_both!(
    overlay_over_claim_bare,
    it_keeps_the_trees_claim_beneath_an_overlay_row_a_write_elects,
    it_keeps_the_trees_claim_beneath_an_overlay_row_a_write_elects_on_the_filesystem
);
on_both!(
    overlay_over_claim_through_stack,
    it_keeps_the_trees_claim_beneath_an_overlay_row_a_write_elects_through_a_stack,
    it_keeps_the_trees_claim_beneath_an_overlay_row_a_write_elects_through_a_stack_on_the_filesystem
);

/// Two branches of one repository, `a` and `b`, each declaring
/// `session:a` with `rules` installed, and a stack over each.
async fn replicas<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    rules: fn() -> Result<Vec<InductiveRule>>,
) -> Result<[(Branch, Stack); 2]> {
    let repo = test_repo(operator, peer).await;
    let mut open = Vec::new();
    for name in ["a", "b"] {
        let branch = repo.branch(name).open().perform(operator).await?;
        let mut transaction = branch
            .transaction()
            .assert(LayerDeclaration::new(session_a(), LayerType::Session));
        for rule in rules()? {
            transaction = transaction.assert(rule);
        }
        transaction.commit().publish().perform(operator).await?;
        branch.refresh(operator).await?;
        let stack = branch.stack().perform(operator).await?;
        open.push((branch, stack));
    }
    let [a, b]: [(Branch, Stack); 2] = open.try_into().map_err(|_| anyhow::anyhow!("two"))?;
    Ok([a, b])
}

/// Pull `from` into `into`, and back when `both`, until neither moves.
async fn pull<S: PeerSpace>(
    into: &Branch,
    from: &Branch,
    operator: &Peer<S, Session>,
    both: bool,
) -> Result<()> {
    for _ in 0..4 {
        let there = into
            .pull(crate::Download::MinimalRanges)
            .from(from)
            .perform(operator)
            .await?;
        let back = if both {
            from.pull(crate::Download::MinimalRanges)
                .from(into)
                .perform(operator)
                .await?
        } else {
            None
        };
        if there.is_none() && back.is_none() {
            break;
        }
    }
    into.refresh(operator).await?;
    Ok(())
}

fn no_rules() -> Result<Vec<InductiveRule>> {
    Ok(Vec::new())
}

fn copy_rule() -> Result<Vec<InductiveRule>> {
    Ok(vec![to_primary()?])
}

/// Two replicas write `x` and `y` into the primary concurrently and
/// sync, so the cell holds both. A direct write of `w` under
/// cardinality one succeeds the value the cell reads as, the one it
/// elects, and the other stays until it is written over or retracted,
/// as on main.
async fn concurrent_claims<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let [(a, at_a), (b, at_b)] = replicas(operator, peer, no_rules).await?;
    title(&at_a, operator, "x", None).await?;
    title(&at_b, operator, "y", None).await?;
    pull(&a, &b, operator, false).await?;
    assert_eq!(stored(&a, operator).await?, vec![text("x"), text("y")]);
    let elected = elected(&at_a, operator).await?;
    let other = if elected == vec![text("x")] {
        text("y")
    } else {
        assert_eq!(elected, vec![text("y")], "the cell reads as one value");
        text("x")
    };
    title(&at_a, operator, "w", None).await?;
    let mut expected = vec![text("w"), other];
    expected.sort();
    assert_eq!(
        stored(&a, operator).await?,
        expected,
        "the write succeeds the elected claim, and the other stays"
    );
    Ok(())
}

on_both!(
    concurrent_claims,
    it_succeeds_the_elected_one_of_two_concurrent_claims,
    it_succeeds_the_elected_one_of_two_concurrent_claims_on_the_filesystem
);

/// Commit `count` unrelated writes through `stack`, each its own commit,
/// so the replica's next claim carries a deeper edition than that of a
/// replica that did not.
async fn advance<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    count: usize,
) -> Result<()> {
    for index in 0..count {
        put(stack, operator, &[("doc/other", &index.to_string(), None)]).await?;
    }
    Ok(())
}

/// Both replicas install the rule copying `session:a` into the primary.
/// `a`'s `session:a` takes `x`, which the rule copies into `a`'s
/// primary; `b`'s primary takes `y`; they pull from each other, and
/// `a`'s primary holds both. The replica `x_leads` names commits a few
/// times more first, so its claim carries the deeper edition and the
/// cell elects it. The rule's install rows reach `a`'s next commit in
/// the lag, so the rule is evaluated in full there. It does not read the
/// primary's title it writes, so its head `x` is concurrent with that
/// commit's direct write of `w`, and the direct write wins:
///
/// - electing `x`, `w` succeeds `x`: the tree holds `w` and `y`, and a
///   later write of `v` succeeds `w`;
/// - electing `y`, `w` succeeds `y`: the tree holds `w` and `x`, and a
///   later write of `v` succeeds `w`.
///
/// On main the rule never copies `x` into the primary, which holds `y`
/// alone after the pulls; the write of `w` leaves `w` and `y`, and the
/// write of `v` leaves `v`, `w` and `y`.
async fn reinstalled_by_pull<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    x_leads: bool,
) -> Result<()> {
    let [(a, at_a), (b, at_b)] = replicas(operator, peer, copy_rule).await?;
    advance(if x_leads { &at_a } else { &at_b }, operator, 3).await?;
    title(&at_a, operator, "x", Some(&session_a())).await?;
    title(&at_b, operator, "y", None).await?;
    pull(&a, &b, operator, true).await?;
    assert_eq!(stored(&a, operator).await?, vec![text("x"), text("y")]);
    let (elects, after_w, after_v) = if x_leads {
        ("x", vec![text("w"), text("y")], vec![text("v"), text("y")])
    } else {
        ("y", vec![text("w"), text("x")], vec![text("v"), text("x")])
    };
    assert_eq!(
        elected(&at_a, operator).await?,
        vec![text(elects)],
        "the claim of the deeper edition is elected"
    );
    title(&at_a, operator, "w", None).await?;
    assert_eq!(
        stored(&a, operator).await?,
        after_w,
        "the direct write beats the head of a rule that does not read its cell"
    );
    title(&at_a, operator, "v", None).await?;
    assert_eq!(
        stored(&a, operator).await?,
        after_v,
        "a later write succeeds the elected claim"
    );
    assert_eq!(held_in_a(&at_a), vec![text("x")]);
    Ok(())
}

async fn reinstalled_electing_copy<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    reinstalled_by_pull(operator, peer, true).await
}

async fn reinstalled_electing_other<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    reinstalled_by_pull(operator, peer, false).await
}

on_both!(
    reinstalled_electing_copy,
    it_keeps_a_direct_write_over_a_rule_a_pull_reinstalls_electing_its_copy,
    it_keeps_a_direct_write_over_a_rule_a_pull_reinstalls_electing_its_copy_on_the_filesystem
);
on_both!(
    reinstalled_electing_other,
    it_keeps_a_direct_write_over_a_rule_a_pull_reinstalls_electing_the_other_claim,
    it_keeps_a_direct_write_over_a_rule_a_pull_reinstalls_electing_the_other_claim_on_the_filesystem
);

/// A commit installing the rule copying `session:a` into the primary
/// evaluates it in full, but the rule does not read the primary's title
/// it writes, so its head is concurrent with the same commit's direct
/// write and the direct write wins: with `session:a` holding `x`, a
/// commit installing the rule and writing `w` into the primary leaves
/// the tree holding `w`, and `session:a` keeps `x`. On main the head `x`
/// is no news, `session:a` holding it, and the tree holds `w` too.
async fn install_with_write<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (branch, stack) = fixture(operator, peer, vec![]).await?;
    title(&stack, operator, "x", Some(&session_a())).await?;
    stack
        .transaction()
        .assert(to_primary()?)
        .assert(writes(&[("doc/title", "w", None)])?)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("w")],
        "the direct write beats the copy"
    );
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("w")], vec![text("x")], vec![]]
    );
    Ok(())
}

on_both!(
    install_with_write,
    it_keeps_a_direct_write_over_the_copy_of_a_rule_the_commit_installs,
    it_keeps_a_direct_write_over_the_copy_of_a_rule_the_commit_installs_on_the_filesystem
);

/// With the two rules keeping `session:a` and the primary in step, one
/// commit writes `p` into the primary and `q` into `session:a`. Neither
/// rule reads the cell it writes: one copies `session:a` into the
/// primary, the other the primary into `session:a`. So each copy is
/// concurrent with the direct write of the cell it lands in, and the
/// direct write wins: the commit leaves the primary holding `p` and
/// `session:a` holding `q`, and committing the same writes again is no
/// news, the edition staying where it is. On main the copy into the
/// primary is no news, `session:a` holding it, and the commit leaves the
/// tree holding `p` and the earlier `w`.
async fn two_way_conflict<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (branch, stack) = fixture(operator, peer, vec![to_primary()?, to_session()?]).await?;
    put(&stack, operator, &[("doc/sync", "on", None)]).await?;
    title(&stack, operator, "x", Some(&session_a())).await?;
    title(&stack, operator, "w", None).await?;
    let settled = [vec![text("w")], vec![text("w")], vec![]];
    assert_eq!(by_layer(&stack, operator).await?, settled);
    let before = branch.revision();

    let rows = [
        ("doc/title", "p", None),
        ("doc/title", "q", Some(&session_a())),
    ];
    put(&stack, operator, &rows).await?;
    branch.refresh(operator).await?;
    let committed = branch.revision();
    assert_ne!(committed, before, "the commit writes");
    assert_eq!(stored(&branch, operator).await?, vec![text("p")]);
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("p")], vec![text("q")], vec![]],
        "each direct write beats the copy into its cell"
    );

    put(&stack, operator, &rows).await?;
    branch.refresh(operator).await?;
    assert_eq!(branch.revision(), committed, "the repeat is no news");
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("p")], vec![text("q")], vec![]]
    );
    Ok(())
}

on_both!(
    two_way_conflict,
    it_keeps_each_direct_write_of_two_rules_in_step,
    it_keeps_each_direct_write_of_two_rules_in_step_on_the_filesystem
);

/// The rule copying `memory:notes`'s title into the primary.
fn notes_to_primary() -> Result<InductiveRule> {
    title_rule("assert!", premise("doc/title", Some(&notes())))
}

/// A rule copying the primary's title into `memory:notes` while
/// `doc/sync` is set: [`to_session`], landing in the durable layer.
fn to_notes() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "copy": {
            "the": "doc/title", "as": "text:", "cardinality": "one", "in": "memory:notes"
        } } },
        "when": [{
            "assert": { "with": {
                "source": { "the": "doc/title", "as": "text:", "in": "memory:" },
                "sync": { "the": "doc/sync", "as": "text:" }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "source": { "?": { "name": "copy" } },
                "sync": { "?": { "name": "sync" } }
            }
        }]
    }))?)
}

/// [`two_way_conflict`] with the durable `memory:notes` in place of
/// `session:a`: with two rules keeping `memory:notes` and the primary in
/// step, one commit writing `p` into the primary and `q` into
/// `memory:notes` leaves the primary holding `p` and `memory:notes`
/// holding `q`, each direct write beating the copy into its cell, and
/// committing the same writes again is no news.
async fn two_way_conflict_durable<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (branch, stack) = fixture(operator, peer, vec![notes_to_primary()?, to_notes()?]).await?;
    put(&stack, operator, &[("doc/sync", "on", None)]).await?;
    title(&stack, operator, "x", Some(&notes())).await?;
    title(&stack, operator, "w", None).await?;
    let settled = [vec![text("w")], vec![], vec![text("w")]];
    assert_eq!(by_layer(&stack, operator).await?, settled);
    let before = branch.revision();

    let rows = [("doc/title", "p", None), ("doc/title", "q", Some(&notes()))];
    put(&stack, operator, &rows).await?;
    branch.refresh(operator).await?;
    let committed = branch.revision();
    assert_ne!(committed, before, "the commit writes");
    assert_eq!(stored(&branch, operator).await?, vec![text("p")]);
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("p")], vec![], vec![text("q")]],
        "each direct write beats the copy into its cell"
    );

    put(&stack, operator, &rows).await?;
    branch.refresh(operator).await?;
    assert_eq!(branch.revision(), committed, "the repeat is no news");
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("p")], vec![], vec![text("q")]]
    );
    Ok(())
}

on_both!(
    two_way_conflict_durable,
    it_keeps_each_direct_write_of_two_rules_in_step_with_a_durable_layer,
    it_keeps_each_direct_write_of_two_rules_in_step_with_a_durable_layer_on_the_filesystem
);

/// A rule's head landing in a cell the same commit writes directly, from
/// a rule that does not read that cell, loses to the direct write. The
/// rule copying `session:a` into the primary is installed beforehand and
/// the primary holds `w`; one commit writes `p` into the primary and `q`
/// into `session:a`. The rule fires on `session:a`'s `q`, but it reads
/// `session:a`, not the primary's title it writes, so its head is
/// concurrent with the direct `p` and `p` wins: the tree holds `p`, and
/// `session:a` holds `q`. On main the head `q` is no news, `session:a`
/// holding it, and the tree holds `p` too.
async fn rule_after_direct<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (branch, stack) = fixture(operator, peer, vec![to_primary()?]).await?;
    title(&stack, operator, "w", None).await?;
    assert_eq!(stored(&branch, operator).await?, vec![text("w")]);
    put(
        &stack,
        operator,
        &[
            ("doc/title", "p", None),
            ("doc/title", "q", Some(&session_a())),
        ],
    )
    .await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("p")],
        "the direct write beats the copy"
    );
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("p")], vec![text("q")], vec![]]
    );
    Ok(())
}

on_both!(
    rule_after_direct,
    it_keeps_a_direct_write_over_the_copy_of_a_rule_installed_before,
    it_keeps_a_direct_write_over_the_copy_of_a_rule_installed_before_on_the_filesystem
);

/// The copy case on its own: the rule copying `session:a`'s title into
/// the primary reads the title in a different layer than it writes, so
/// one commit writing `p` into the primary and `q` into `session:a`
/// leaves the primary holding the direct `p`, the rule's `q` dropped, and
/// `session:a` holding `q`.
async fn copy_from_other_layer<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (branch, stack) = fixture(operator, peer, vec![to_primary()?]).await?;
    put(
        &stack,
        operator,
        &[
            ("doc/title", "p", None),
            ("doc/title", "q", Some(&session_a())),
        ],
    )
    .await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("p")],
        "the direct write beats a copy from another layer"
    );
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("p")], vec![text("q")], vec![]]
    );
    Ok(())
}

on_both!(
    copy_from_other_layer,
    it_keeps_a_direct_write_over_a_rules_copy_from_another_layer,
    it_keeps_a_direct_write_over_a_rules_copy_from_another_layer_on_the_filesystem
);

/// The copy from another attribute: a rule copying the primary's
/// `doc/flag` into its `doc/title` does not read the title it writes, so
/// one commit writing title `p` and flag `f` into the primary leaves the
/// title holding the direct `p`, the rule's `f` dropped. On main the
/// rule's `f` succeeds the same commit's `p`.
async fn copy_from_other_attribute<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let flag_rule = title_rule("assert!", premise("doc/flag", None))?;
    let (branch, stack) = fixture(operator, peer, vec![flag_rule]).await?;
    put(
        &stack,
        operator,
        &[("doc/title", "p", None), ("doc/flag", "f", None)],
    )
    .await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("p")],
        "the direct write beats a copy from another attribute"
    );
    assert_eq!(
        stored_of(&branch, operator, "doc/flag").await?,
        vec![text("f")]
    );
    Ok(())
}

on_both!(
    copy_from_other_attribute,
    it_keeps_a_direct_write_over_a_rules_copy_from_another_attribute,
    it_keeps_a_direct_write_over_a_rules_copy_from_another_attribute_on_the_filesystem
);

/// A rule's head still succeeds a value an earlier commit wrote: with
/// the primary holding `w` from an earlier commit, a commit writing `q`
/// into `session:a` alone, and nothing into the primary, leaves the tree
/// holding the rule's `q`.
async fn succeeds_earlier_commit<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (branch, stack) = fixture(operator, peer, vec![to_primary()?]).await?;
    title(&stack, operator, "w", None).await?;
    title(&stack, operator, "q", Some(&session_a())).await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("q")],
        "the rule's head succeeds the earlier commit's write"
    );
    assert_eq!(
        by_layer(&stack, operator).await?,
        [vec![text("q")], vec![text("q")], vec![]]
    );
    Ok(())
}

on_both!(
    succeeds_earlier_commit,
    it_succeeds_an_earlier_commits_write_by_a_rules_head,
    it_succeeds_an_earlier_commits_write_by_a_rules_head_on_the_filesystem
);

/// A direct write of a different cell leaves the rule alone: with the
/// primary holding `w`, a commit writing `q` into `session:a` and `n`
/// into the primary's `doc/note` leaves the tree's title holding the
/// rule's `q`, beside the note `n`.
async fn direct_other_cell<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (branch, stack) = fixture(operator, peer, vec![to_primary()?]).await?;
    title(&stack, operator, "w", None).await?;
    put(
        &stack,
        operator,
        &[
            ("doc/note", "n", None),
            ("doc/title", "q", Some(&session_a())),
        ],
    )
    .await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("q")],
        "a direct write of another cell does not stop the head"
    );
    assert_eq!(
        stored_of(&branch, operator, "doc/note").await?,
        vec![text("n")]
    );
    Ok(())
}

on_both!(
    direct_other_cell,
    it_lets_a_rules_head_succeed_beside_a_direct_write_of_another_cell,
    it_lets_a_rules_head_succeed_beside_a_direct_write_of_another_cell_on_the_filesystem
);

/// A rule copying `session:a`'s title into the primary under
/// cardinality many.
fn to_primary_many() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "title": {
            "the": "doc/title", "as": "text:", "cardinality": "many"
        } } },
        "when": [premise("doc/title", Some(&session_a()))]
    }))?)
}

/// Cardinality many is unchanged: a rule copying `session:a` into the
/// primary under cardinality many adds its head beside the same commit's
/// direct write. With the primary holding `w`, a commit writing `p` into
/// the primary under cardinality one and `q` into `session:a` leaves the
/// tree holding `p`, which succeeds `w`, and the rule's `q`.
async fn many_beside_direct<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (branch, stack) = fixture(operator, peer, vec![to_primary_many()?]).await?;
    title(&stack, operator, "w", None).await?;
    put(
        &stack,
        operator,
        &[
            ("doc/title", "p", None),
            ("doc/title", "q", Some(&session_a())),
        ],
    )
    .await?;
    assert_eq!(
        stored(&branch, operator).await?,
        vec![text("p"), text("q")],
        "a head under cardinality many is kept beside the direct write"
    );
    Ok(())
}

on_both!(
    many_beside_direct,
    it_keeps_a_rules_head_under_cardinality_many_beside_a_direct_write,
    it_keeps_a_rules_head_under_cardinality_many_beside_a_direct_write_on_the_filesystem
);

/// A known limit on a branch with no stack, as on main: a commit that
/// also writes or retracts the cell in `session:` leaves a rule's write
/// and a direct write of the same value to different trees. The tree
/// holds `y` and a rule copies `doc/flag` into the primary's
/// `doc/title`. A direct write of `r` beside a write of `z` into
/// `session:` succeeds the tree's `y`, leaving `r`; the rule writing `r`
/// beside the same write leaves `r` and `y`. Likewise a direct write of
/// `w` beside the retraction of `y` from `session:` leaves `w`, and the
/// rule writing `w` beside it leaves `w` and `y`.
async fn bare_beside_session<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let flag_rule = title_rule("assert!", premise("doc/flag", None))?;
    let mut retraction = Changes::new();
    retraction.dissociate_in(
        session_layer(),
        "doc/title".parse::<Relation>()?,
        doc(),
        Value::String("y".into()),
    );
    let cases = [
        (
            "r",
            writes(&[("doc/title", "z", Some(&session_layer()))])?,
            vec![text("r")],
            vec![text("r"), text("y")],
        ),
        ("w", retraction, vec![text("w")], vec![text("w"), text("y")]),
    ];
    for (value, beside, direct, ruled) in cases {
        for by_rule in [false, true] {
            let repo = test_repo(operator, peer).await;
            let branch = repo.branch("main").open().perform(operator).await?;
            let mut setup = branch
                .transaction()
                .assert(writes(&[("doc/title", "y", None)])?);
            if by_rule {
                setup = setup.assert(flag_rule.clone());
            }
            setup.commit().publish().perform(operator).await?;
            branch.refresh(operator).await?;
            let written = if by_rule { "doc/flag" } else { "doc/title" };
            branch
                .transaction()
                .assert(writes(&[(written, value, None)])?)
                .assert(beside.clone())
                .commit()
                .publish()
                .perform(operator)
                .await?;
            branch.overlay().clear();
            let expected = if by_rule { &ruled } else { &direct };
            assert_eq!(
                &stored(&branch, operator).await?,
                expected,
                "{} of {value}",
                if by_rule {
                    "the rule's write"
                } else {
                    "the direct write"
                }
            );
        }
    }
    Ok(())
}

on_both!(
    bare_beside_session,
    it_leaves_a_rules_write_beside_a_session_write_unlike_a_direct_one_with_no_stack,
    it_leaves_a_rules_write_beside_a_session_write_unlike_a_direct_one_with_no_stack_on_the_filesystem
);
