//! A premise reading an attribute across a list of layers:
//! `in: { "max" | "min" | "among": [layers], "bind": ?layer }`.
//!
//! With `max` the claim comes from the highest-ranked listed layer that
//! holds the cell, a later listed layer ranking higher; `min` is the
//! mirror. A cardinality-one cell elects its value within that layer as
//! an unlisted read does; a cardinality-many cell returns that layer's
//! values and no other's. With `among`, no pick, the read is the
//! variable-layer read restricted to the listed layers: a row per layer
//! holding the cell, the same claim held in two listed layers coming
//! back once per layer, or once when the layer is left unbound (under
//! cardinality one, one row per distinct winner of the listed layers,
//! not the cell's one winner a read with no `in` gives). An unlisted
//! layer is not read, and a listed one
//! the stack does not hold contributes nothing. `?layer` binds the
//! layer each row came from.
//!
//! A deduced claim lies in no layer: a list binding no layer on a field
//! whose attribute a rule derives reads every deduced claim, as a
//! constant layer and an unbound variable layer do, and a list whose
//! slot is bound to a layer reads none, as a variable layer bound to one
//! does. The one exception is the rule deriving the attribute into the
//! layer its body reads in (`in: ?at`): a concept reading it in a
//! variable layer is read as that rule, and its variable bound to a
//! layer reads what the rule derives from that layer. A list is no such
//! renaming, so it takes no exception. A list is read, never written
//! through: a rule's head
//! naming one is refused, and so is a concept instance giving a value to
//! a field naming one.
//!
//! The layers: the primary `memory:`, the stack's own `session:`, the
//! declared session layers `session:a` and `session:x`, and the durable
//! layer `memory:d`. Each scenario runs on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Statement, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::attribute::{Cardinality, Relation as QueryRelation};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::{DeductiveRuleDescriptor, InductiveRuleDescriptor};
use dialog_query::types::Any;
use dialog_query::{
    Aggregator, AttributeQuery, ConceptConclusion, ConceptDescriptor, ConceptQuery, Fold,
    FoldConclusion, InductiveRule, LayerList, LayerListError, Layering, Parameters, Premise,
    Proposition, Reduce, ReduceEntry, Term, TypeError,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, LayerDeclaration, LayerType, Stack, memory_layer, session_layer};

fn entity(name: &str) -> Entity {
    name.parse().expect("an entity")
}

/// The primary, `memory:`.
fn p() -> Entity {
    memory_layer()
}

/// The stack's own layer, `session:`.
fn s() -> Entity {
    session_layer()
}

/// The declared session layer `session:a`.
fn a() -> Entity {
    entity("session:a")
}

/// The declared durable layer `memory:d`.
fn d() -> Entity {
    entity("memory:d")
}

/// The declared session layer `session:x`, never listed but in
/// `[x]` itself.
fn x() -> Entity {
    entity("session:x")
}

/// The session layer `session:out` an inductive rule writes into.
fn out() -> Entity {
    entity("session:out")
}

/// `session:drafts`, the layer an override names: a value, never read or
/// written as a layer.
fn drafts() -> Entity {
    entity("session:drafts")
}

/// A layer no schema declares and no stack holds.
fn unheld() -> Entity {
    entity("session:none")
}

/// `the` of `of` as `text` under `cardinality`.
fn claim(the: &str, of: &str, text: &str, cardinality: Cardinality) -> AttributeStatement {
    AttributeStatement {
        the: QueryRelation::from(the.parse::<dialog_corpus::Relation>().expect("a relation")),
        of: entity(of),
        is: Value::String(text.to_string()),
        cause: None,
        cardinality: Some(cardinality),
    }
}

/// `bookmark/name` of `of` as `text`, written into `at`: a cell of one
/// value.
fn name(of: &str, text: &str, at: &Entity) -> impl Statement + use<> {
    claim("bookmark/name", of, text, Cardinality::One).at(at.clone())
}

/// `bookmark/tag` of `of` as `text`, written into `at`: a cell of many
/// values.
fn tag(of: &str, text: &str, at: &Entity) -> impl Statement + use<> {
    claim("bookmark/tag", of, text, Cardinality::Many).at(at.clone())
}

/// A stack over a fresh branch declaring `session:a`, `session:x`,
/// `session:out` and the durable `memory:d`, with `deductive` and
/// `inductive` rules installed.
async fn fixture<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    deductive: Vec<Json>,
    inductive: Vec<Json>,
) -> Result<(Branch, Stack)> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let mut tx = branch
        .transaction()
        .assert(LayerDeclaration::new(a(), LayerType::Session))
        .assert(LayerDeclaration::new(x(), LayerType::Session))
        .assert(LayerDeclaration::new(out(), LayerType::Session))
        .assert(LayerDeclaration::new(d(), LayerType::Branch));
    for rule in deductive {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(rule)?;
        tx = tx.assert(descriptor.compile()?);
    }
    for rule in inductive {
        let rule: InductiveRule = serde_json::from_value(rule)?;
        tx = tx.assert(rule);
    }
    tx.commit().publish().perform(operator).await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    Ok((branch, stack))
}

/// Write the `bookmark/name` cells, one commit through the stack:
///
/// - `doc:1`: "p1" in the primary, "s1" in `session:`, "x1" in
///   `session:x`;
/// - `doc:2`: "p2" in the primary alone;
/// - `doc:3`: "x3" in `session:x` alone;
/// - `doc:4`: "d4" in `memory:d`, "a4" in `session:a`;
/// - `doc:5`: "same" in the primary and in `session:`.
async fn names<S: PeerSpace>(stack: &Stack, operator: &Peer<S, Session>) -> Result<()> {
    stack
        .assert(name("doc:1", "p1", &p()))
        .assert(name("doc:1", "s1", &s()))
        .assert(name("doc:1", "x1", &x()))
        .assert(name("doc:2", "p2", &p()))
        .assert(name("doc:3", "x3", &x()))
        .assert(name("doc:4", "d4", &d()))
        .assert(name("doc:4", "a4", &a()))
        .assert(name("doc:5", "same", &p()))
        .assert(name("doc:5", "same", &s()))
        .perform(operator)
        .await?;
    Ok(())
}

/// Write the `bookmark/tag` cells, one commit through the stack:
///
/// - `doc:1`: "x" and "y" in the primary, "y" and "z" in `session:`,
///   "w" in `session:x`;
/// - `doc:2`: "q" in `session:x` alone;
/// - `doc:3`: "k" in the primary alone.
async fn tags<S: PeerSpace>(stack: &Stack, operator: &Peer<S, Session>) -> Result<()> {
    stack
        .assert(tag("doc:1", "x", &p()))
        .assert(tag("doc:1", "y", &p()))
        .assert(tag("doc:1", "y", &s()))
        .assert(tag("doc:1", "z", &s()))
        .assert(tag("doc:1", "w", &x()))
        .assert(tag("doc:2", "q", &x()))
        .assert(tag("doc:3", "k", &p()))
        .perform(operator)
        .await?;
    Ok(())
}

/// A read of `the` of `of` as `is`, `in` `layering`, as a premise query
/// selecting `e`, `v` and, when the layering binds it, `l`.
fn premise(
    the: &str,
    cardinality: Cardinality,
    of: Term<Entity>,
    is: Term<Any>,
    layering: impl Into<Layering>,
) -> Result<PremiseQuery> {
    let layering = layering.into();
    let mut select = Vec::new();
    if of.is_variable() {
        select.push("e");
    }
    if is.is_variable() {
        select.push("v");
    }
    if layering.name().is_some() {
        select.push("l");
    }
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from(the.parse::<dialog_corpus::Relation>()?)),
        of,
        is,
        Term::blank(),
        Some(cardinality),
    )
    .with_layer(layering);
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
        select,
    )?)
}

/// A row as `of value @layer`, `@-` when the read binds no layer.
fn shown(row: &PremiseRow) -> String {
    let text = |key: &str| match row.get(key) {
        Some(Value::Entity(entity)) => entity.to_string(),
        Some(Value::String(text)) => text.clone(),
        Some(other) => format!("{other:?}"),
        None => "-".to_string(),
    };
    format!("{} {} @{}", text("e"), text("v"), text("l"))
}

/// The rows `query` reads through `stack`, shown and sorted.
async fn read<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    query: PremiseQuery,
) -> Result<Vec<String>> {
    let rows: Vec<PremiseRow> = stack
        .query()
        .select(query)
        .perform(operator)
        .try_vec()
        .await?;
    let mut rows: Vec<String> = rows.iter().map(shown).collect();
    rows.sort();
    Ok(rows)
}

/// A read of every `bookmark/name` in `list`, binding `?l`.
fn names_in(list: LayerList) -> Result<PremiseQuery> {
    premise(
        "bookmark/name",
        Cardinality::One,
        Term::var("e"),
        Term::var("v"),
        list.binding(Term::var("l"))?,
    )
}

/// A read of every `bookmark/tag` in `list`, binding `?l`.
fn tags_in(list: LayerList) -> Result<PremiseQuery> {
    premise(
        "bookmark/tag",
        Cardinality::Many,
        Term::var("e"),
        Term::var("v"),
        list.binding(Term::var("l"))?,
    )
}

/// A read of every `the` in `list`, binding `?l` to the layer an earlier
/// premise binds it to: the layer `doc:of`'s `bookmark/name` is read
/// from, `in ?l`.
fn joined(the: &str, cardinality: Cardinality, of: &str, list: LayerList) -> Result<PremiseQuery> {
    let layered = AttributeQuery::new(
        Term::from(QueryRelation::from(
            "bookmark/name".parse::<dialog_corpus::Relation>()?,
        )),
        Term::from(entity(of)),
        Term::blank(),
        Term::blank(),
        Some(Cardinality::One),
    )
    .with_layer(Term::<Entity>::var("l"));
    let listed = AttributeQuery::new(
        Term::from(QueryRelation::from(the.parse::<dialog_corpus::Relation>()?)),
        Term::var("e"),
        Term::var("v"),
        Term::blank(),
        Some(cardinality),
    )
    .with_layer(list.binding(Term::var("l"))?);
    Ok(PremiseQuery::new(
        vec![
            Premise::Assert(Proposition::Attribute(Box::new(layered))),
            Premise::Assert(Proposition::Attribute(Box::new(listed))),
        ],
        vec!["e", "v", "l"],
    )?)
}

fn rows(rows: &[&str]) -> Vec<String> {
    let mut rows: Vec<String> = rows.iter().map(|row| row.to_string()).collect();
    rows.sort();
    rows
}

/// Cardinality one: a row per cell, its value the one the
/// highest-ranked listed layer holding the cell elects, `?l` that layer.
/// `max` ranks the later listed layer higher, `min` the earlier, so
/// reversing the list swaps them. A claim held identically in two listed
/// layers binds the higher-ranked one. A cell held only in an unlisted
/// layer is not read; a listed layer the stack does not hold contributes
/// nothing; a list of one reads that layer; a durable layer ranks by its
/// place in the list like any other.
async fn cardinality_one_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    names(&stack, operator).await?;

    let highest = rows(&[
        "doc:1 s1 @session:",
        "doc:2 p2 @memory:",
        "doc:5 same @session:",
    ]);
    assert_eq!(
        read(&stack, operator, names_in(LayerList::max(vec![p(), s()])?)?).await?,
        highest,
        "max: session: outranks memory:, session:x is not read"
    );
    let lowest = rows(&[
        "doc:1 p1 @memory:",
        "doc:2 p2 @memory:",
        "doc:5 same @memory:",
    ]);
    assert_eq!(
        read(&stack, operator, names_in(LayerList::min(vec![p(), s()])?)?).await?,
        lowest,
        "min: the earlier listed layer outranks"
    );
    assert_eq!(
        read(&stack, operator, names_in(LayerList::max(vec![s(), p()])?)?).await?,
        lowest,
        "max over the reversed list is min over the list"
    );
    assert_eq!(
        read(&stack, operator, names_in(LayerList::min(vec![s(), p()])?)?).await?,
        highest,
        "and min over the reversed list is max over the list"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            names_in(LayerList::max(vec![p(), unheld(), s()])?)?
        )
        .await?,
        highest,
        "a listed layer the stack does not hold contributes nothing"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            names_in(LayerList::max(vec![p(), s(), unheld()])?)?
        )
        .await?,
        highest,
        "not even when it would outrank every other"
    );
    assert!(
        read(&stack, operator, names_in(LayerList::max(vec![unheld()])?)?)
            .await?
            .is_empty(),
        "a list of one unheld layer reads nothing"
    );
    assert_eq!(
        read(&stack, operator, names_in(LayerList::max(vec![x()])?)?).await?,
        rows(&["doc:1 x1 @session:x", "doc:3 x3 @session:x"]),
        "a list of one reads that layer"
    );
    assert_eq!(
        read(&stack, operator, names_in(LayerList::max(vec![d(), a()])?)?).await?,
        rows(&["doc:4 a4 @session:a"]),
        "a session layer listed after a durable one outranks it under max"
    );
    assert_eq!(
        read(&stack, operator, names_in(LayerList::max(vec![a(), d()])?)?).await?,
        rows(&["doc:4 d4 @memory:d"]),
        "and the durable layer outranks it listed after"
    );

    // The layer binding left blank: the same winners, no `?l`.
    assert_eq!(
        read(
            &stack,
            operator,
            premise(
                "bookmark/name",
                Cardinality::One,
                Term::var("e"),
                Term::var("v"),
                LayerList::max(vec![p(), s()])?,
            )?
        )
        .await?,
        rows(&["doc:1 s1 @-", "doc:2 p2 @-", "doc:5 same @-"]),
    );
    assert_eq!(
        read(
            &stack,
            operator,
            premise(
                "bookmark/name",
                Cardinality::One,
                Term::var("e"),
                Term::var("v"),
                LayerList::min(vec![p(), s()])?,
            )?
        )
        .await?,
        rows(&["doc:1 p1 @-", "doc:2 p2 @-", "doc:5 same @-"]),
    );

    // The value known: the claim must be the winner of the cell.
    let valued = |text: &str, list: LayerList| {
        premise(
            "bookmark/name",
            Cardinality::One,
            Term::var("e"),
            Term::Constant(Value::String(text.to_string())),
            list.binding(Term::var("l")).expect("a binding"),
        )
    };
    assert!(
        read(
            &stack,
            operator,
            valued("p1", LayerList::max(vec![p(), s()])?)?
        )
        .await?
        .is_empty(),
        "p1 is not the cell's winner under max: session: holds s1"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            valued("s1", LayerList::max(vec![p(), s()])?)?
        )
        .await?,
        rows(&["doc:1 - @session:"]),
    );
    assert_eq!(
        read(
            &stack,
            operator,
            valued("p1", LayerList::min(vec![p(), s()])?)?
        )
        .await?,
        rows(&["doc:1 - @memory:"]),
    );
    assert!(
        read(
            &stack,
            operator,
            valued("x1", LayerList::max(vec![p(), s()])?)?
        )
        .await?
        .is_empty(),
        "session:x holds x1, but it is not listed"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            valued("same", LayerList::max(vec![p(), s()])?)?
        )
        .await?,
        rows(&["doc:5 - @session:"]),
        "a claim held in two listed layers binds the higher-ranked"
    );

    // The entity and the value known.
    let pinned = |of: &str, text: &str, list: LayerList| {
        premise(
            "bookmark/name",
            Cardinality::One,
            Term::from(entity(of)),
            Term::Constant(Value::String(text.to_string())),
            list.binding(Term::var("l")).expect("a binding"),
        )
    };
    assert!(
        read(
            &stack,
            operator,
            pinned("doc:1", "p1", LayerList::max(vec![p(), s()])?)?
        )
        .await?
        .is_empty()
    );
    assert_eq!(
        read(
            &stack,
            operator,
            pinned("doc:1", "s1", LayerList::max(vec![p(), s()])?)?
        )
        .await?,
        rows(&["- - @session:"]),
    );
    Ok(())
}

#[dialog_common::test]
async fn it_elects_a_cardinality_one_cell_across_a_list_of_layers() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    cardinality_one_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_elects_a_cardinality_one_cell_across_a_list_of_layers` runs the
/// scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_elects_a_cardinality_one_cell_across_a_list_of_layers_on_the_filesystem() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    cardinality_one_scenario(&operator, &peer).await
}

/// Cardinality many: the values of the highest-ranked listed layer
/// holding any value for the cell, and no other layer's, not a union. A
/// known value is read only when that layer holds it. A list of one
/// reads that layer's values.
async fn cardinality_many_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    tags(&stack, operator).await?;

    let highest = rows(&["doc:1 y @session:", "doc:1 z @session:", "doc:3 k @memory:"]);
    assert_eq!(
        read(&stack, operator, tags_in(LayerList::max(vec![p(), s()])?)?).await?,
        highest,
        "max: session:'s values of doc:1, none of the primary's"
    );
    let lowest = rows(&["doc:1 x @memory:", "doc:1 y @memory:", "doc:3 k @memory:"]);
    assert_eq!(
        read(&stack, operator, tags_in(LayerList::min(vec![p(), s()])?)?).await?,
        lowest,
    );
    assert_eq!(
        read(&stack, operator, tags_in(LayerList::max(vec![s(), p()])?)?).await?,
        lowest,
        "the reversed list"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            tags_in(LayerList::max(vec![p(), s(), unheld()])?)?
        )
        .await?,
        highest,
        "an unheld listed layer contributes nothing"
    );
    assert_eq!(
        read(&stack, operator, tags_in(LayerList::max(vec![x()])?)?).await?,
        rows(&["doc:1 w @session:x", "doc:2 q @session:x"]),
        "a list of one"
    );

    let valued = |text: &str, list: LayerList| {
        premise(
            "bookmark/tag",
            Cardinality::Many,
            Term::var("e"),
            Term::Constant(Value::String(text.to_string())),
            list.binding(Term::var("l")).expect("a binding"),
        )
    };
    assert!(
        read(
            &stack,
            operator,
            valued("x", LayerList::max(vec![p(), s()])?)?
        )
        .await?
        .is_empty(),
        "the primary holds x, but session: holds the cell and not x"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            valued("x", LayerList::min(vec![p(), s()])?)?
        )
        .await?,
        rows(&["doc:1 - @memory:"]),
    );
    assert_eq!(
        read(
            &stack,
            operator,
            valued("y", LayerList::max(vec![p(), s()])?)?
        )
        .await?,
        rows(&["doc:1 - @session:"]),
        "y held in both listed layers binds the higher-ranked, once"
    );
    assert!(
        read(
            &stack,
            operator,
            valued("w", LayerList::max(vec![p(), s()])?)?
        )
        .await?
        .is_empty(),
        "session:x is not listed"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_cardinality_many_cell_from_the_highest_listed_layer() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    cardinality_many_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_reads_a_cardinality_many_cell_from_the_highest_listed_layer` runs
/// the scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_cardinality_many_cell_from_the_highest_listed_layer_on_the_filesystem()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    cardinality_many_scenario(&operator, &peer).await
}

/// No pick: the variable-layer read restricted to the listed layers.
/// Bound to a variable, cardinality one elects a winner in each listed
/// layer holding the cell, a row per layer; cardinality many returns a
/// row per claim and layer, a claim held in two listed layers coming
/// back twice. With the binding left blank, a claim two listed layers
/// hold, or elect, comes back once: cardinality many returns the set of
/// the listed layers' claims, cardinality one a row per distinct winner
/// of the listed layers (`doc:1 p1` and `doc:1 s1`, where a read with no
/// `in` gives the cell's one winner). The order of the list carries no
/// meaning, and an unlisted layer is not read.
async fn among_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    names(&stack, operator).await?;
    tags(&stack, operator).await?;

    let each = rows(&[
        "doc:1 p1 @memory:",
        "doc:1 s1 @session:",
        "doc:2 p2 @memory:",
        "doc:5 same @memory:",
        "doc:5 same @session:",
    ]);
    assert_eq!(
        read(
            &stack,
            operator,
            names_in(LayerList::among(vec![p(), s()])?)?
        )
        .await?,
        each,
        "a winner per listed layer holding the cell"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            names_in(LayerList::among(vec![s(), p()])?)?
        )
        .await?,
        each,
        "the order of the list carries no meaning"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            names_in(LayerList::among(vec![p(), unheld(), s()])?)?
        )
        .await?,
        each,
        "an unheld listed layer contributes nothing"
    );

    let tagged = rows(&[
        "doc:1 x @memory:",
        "doc:1 y @memory:",
        "doc:1 y @session:",
        "doc:1 z @session:",
        "doc:3 k @memory:",
    ]);
    assert_eq!(
        read(
            &stack,
            operator,
            tags_in(LayerList::among(vec![p(), s()])?)?
        )
        .await?,
        tagged,
        "a row per claim and layer: y, held in both, twice"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            tags_in(LayerList::among(vec![s(), p()])?)?
        )
        .await?,
        tagged,
    );
    assert_eq!(
        read(
            &stack,
            operator,
            premise(
                "bookmark/tag",
                Cardinality::Many,
                Term::var("e"),
                Term::Constant(Value::String("y".to_string())),
                LayerList::among(vec![p(), s()])?.binding(Term::var("l"))?,
            )?
        )
        .await?,
        rows(&["doc:1 - @memory:", "doc:1 - @session:"]),
        "y known, once per listed layer holding it"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            premise(
                "bookmark/name",
                Cardinality::One,
                Term::var("e"),
                Term::Constant(Value::String("p1".to_string())),
                LayerList::among(vec![p(), s()])?.binding(Term::var("l"))?,
            )?
        )
        .await?,
        rows(&["doc:1 - @memory:"]),
        "p1 known: the primary's winner, not session:'s"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            premise(
                "bookmark/name",
                Cardinality::One,
                Term::var("e"),
                Term::var("v"),
                LayerList::among(vec![p(), s()])?,
            )?
        )
        .await?,
        rows(&["doc:1 p1 @-", "doc:1 s1 @-", "doc:2 p2 @-", "doc:5 same @-"]),
        "the binding left blank: the set of the layers' winners, same held in both once"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            premise(
                "bookmark/tag",
                Cardinality::Many,
                Term::var("e"),
                Term::var("v"),
                LayerList::among(vec![s(), p()])?,
            )?
        )
        .await?,
        rows(&["doc:1 x @-", "doc:1 y @-", "doc:1 z @-", "doc:3 k @-"]),
        "the binding left blank: the set of the listed layers' tags, y held in both once"
    );

    // A row that binds the list's variable reads that layer, when the
    // list lists it, and nothing when it does not.
    assert_eq!(
        read(
            &stack,
            operator,
            joined(
                "bookmark/name",
                Cardinality::One,
                "doc:2",
                LayerList::among(vec![p(), s()])?
            )?
        )
        .await?,
        rows(&[
            "doc:1 p1 @memory:",
            "doc:2 p2 @memory:",
            "doc:5 same @memory:",
        ]),
        "?l bound to memory:, listed: memory:'s winners"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            joined(
                "bookmark/name",
                Cardinality::One,
                "doc:3",
                LayerList::among(vec![p(), s()])?
            )?
        )
        .await?,
        Vec::<String>::new(),
        "?l bound to session:x, not listed: nothing, though session:x holds names"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            joined(
                "bookmark/tag",
                Cardinality::Many,
                "doc:2",
                LayerList::among(vec![p(), s()])?
            )?
        )
        .await?,
        rows(&["doc:1 x @memory:", "doc:1 y @memory:", "doc:3 k @memory:"]),
        "?l bound to memory:, listed: memory:'s tags"
    );
    assert_eq!(
        read(
            &stack,
            operator,
            joined(
                "bookmark/tag",
                Cardinality::Many,
                "doc:3",
                LayerList::among(vec![p(), s()])?
            )?
        )
        .await?,
        Vec::<String>::new(),
        "?l bound to session:x, not listed: nothing, though session:x holds tags"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_premise_among_a_list_of_layers() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    among_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_reads_a_premise_among_a_list_of_layers` runs the scenario on the
/// web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_premise_among_a_list_of_layers_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    among_scenario(&operator, &peer).await
}

/// A list of no layers, a layer listed twice, and a constant for the
/// binding are each refused, by name.
#[dialog_common::test]
fn it_refuses_a_malformed_list_of_layers() {
    assert!(matches!(LayerList::max(vec![]), Err(LayerListError::Empty)));
    assert!(matches!(
        LayerList::among(vec![]),
        Err(LayerListError::Empty)
    ));
    assert!(matches!(
        LayerList::min(vec![p(), s(), p()]),
        Err(LayerListError::Repeated(layer)) if layer == p()
    ));
    assert!(matches!(
        LayerList::max(vec![p(), s()])
            .expect("a list")
            .binding(Term::from(s())),
        Err(LayerListError::ConstantBinding)
    ));
}

/// A concept premise reading `bookmark/name` of `?this` as `?name`, its
/// field descriptor's `in` the list `layering`, binding `?l`.
fn name_premise(layering: Json) -> Json {
    json!({
        "assert": { "with": { "name": {
            "the": "bookmark/name", "as": "text:", "cardinality": "one", "in": layering
        } } },
        "where": {
            "this": { "?": { "name": "this" } },
            "name": { "?": { "name": "name" } }
        }
    })
}

/// A concept premise reading `bookmark/tag` of `?this` as `?name`.
fn tag_premise(layering: Json) -> Json {
    json!({
        "assert": { "with": { "name": {
            "the": "bookmark/tag", "as": "text:", "cardinality": "many", "in": layering
        } } },
        "where": {
            "this": { "?": { "name": "this" } },
            "name": { "?": { "name": "name" } }
        }
    })
}

/// A rule deducing `out/label` of `?this` as the `?name` `premise` reads.
fn deducing(premise: Json) -> Json {
    json!({
        "deduce": { "with": { "name": {
            "the": "out/label", "as": "text:", "cardinality": "many"
        } } },
        "when": [premise]
    })
}

/// The `out/label` values deduced, each as `of value`, sorted.
async fn labels<S: PeerSpace>(stack: &Stack, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    concluded(stack, operator, "out/label").await
}

/// The values of `the` a concept reads, deduced or stored, each as `of
/// value`, sorted.
async fn concluded<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<String>> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "name": { "the": the, "as": "text:", "cardinality": "many" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    let rows: Vec<ConceptConclusion> = stack
        .query()
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut labels: Vec<String> = rows
        .iter()
        .map(|row| {
            let text = |key: &str| match row.source().value_of(key) {
                Some(Value::String(text)) => text.clone(),
                Some(Value::Entity(entity)) => entity.to_string(),
                other => format!("{other:?}"),
            };
            format!("{} {}", text("this"), text("name"))
        })
        .collect();
    labels.sort();
    Ok(labels)
}

/// The list in a deductive rule's premise reads as it does in a query.
/// The cases install rules apart only in their lists on one peer, in
/// turn: each reads its own list, so a rule's identity tells them apart
/// (a rule's identity is the key its body is kept under).
async fn deductive_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let cases = [
        (
            "max over names",
            name_premise(
                json!({ "max": ["memory:", "session:"], "bind": { "?": { "name": "l" } } }),
            ),
            rows(&["doc:1 s1", "doc:2 p2", "doc:5 same"]),
        ),
        (
            "min over names",
            name_premise(json!({ "min": ["memory:", "session:"] })),
            rows(&["doc:1 p1", "doc:2 p2", "doc:5 same"]),
        ),
        (
            "among names",
            name_premise(
                json!({ "among": ["memory:", "session:"], "bind": { "?": { "name": "l" } } }),
            ),
            rows(&["doc:1 p1", "doc:1 s1", "doc:2 p2", "doc:5 same"]),
        ),
        (
            "max over tags",
            tag_premise(json!({ "max": ["memory:", "session:"] })),
            rows(&["doc:1 y", "doc:1 z", "doc:3 k"]),
        ),
        (
            "among tags",
            tag_premise(json!({ "among": ["memory:", "session:"] })),
            rows(&["doc:1 x", "doc:1 y", "doc:1 z", "doc:3 k"]),
        ),
    ];
    let mut seen = Vec::new();
    let mut wanted = Vec::new();
    for (case, premise, expected) in cases {
        let (_branch, stack) = fixture(operator, peer, vec![deducing(premise)], vec![]).await?;
        names(&stack, operator).await?;
        tags(&stack, operator).await?;
        seen.push((case, labels(&stack, operator).await?));
        wanted.push((case, expected));
    }
    assert_eq!(seen, wanted);
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_list_of_layers_in_a_deductive_premise() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    deductive_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_reads_a_list_of_layers_in_a_deductive_premise` runs the scenario
/// on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_list_of_layers_in_a_deductive_premise_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    deductive_scenario(&operator, &peer).await
}

/// A rule writing `out/hit` of `?this` as the `?name` `premise` reads
/// into `session:out`.
fn inducing(premise: Json) -> Json {
    json!({
        "assert!": { "with": { "name": {
            "the": "out/hit", "as": "text:", "cardinality": "many", "in": "session:out"
        } } },
        "when": [premise]
    })
}

/// The `out/hit` values `session:out` holds, each as `of value @layer`.
async fn hits<S: PeerSpace>(stack: &Stack, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    read(
        stack,
        operator,
        premise(
            "out/hit",
            Cardinality::Many,
            Term::var("e"),
            Term::var("v"),
            Term::<Entity>::var("l"),
        )?,
    )
    .await
}

/// The list in an inductive rule's premise reads as it does in a query.
async fn inductive_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let cases = [
        (
            "max over names",
            name_premise(
                json!({ "max": ["memory:", "session:"], "bind": { "?": { "name": "l" } } }),
            ),
            rows(&[
                "doc:1 s1 @session:out",
                "doc:2 p2 @session:out",
                "doc:5 same @session:out",
            ]),
        ),
        (
            "among names",
            name_premise(
                json!({ "among": ["memory:", "session:"], "bind": { "?": { "name": "l" } } }),
            ),
            rows(&[
                "doc:1 p1 @session:out",
                "doc:1 s1 @session:out",
                "doc:2 p2 @session:out",
                "doc:5 same @session:out",
            ]),
        ),
        (
            "max over tags",
            tag_premise(json!({ "max": ["memory:", "session:"] })),
            rows(&[
                "doc:1 y @session:out",
                "doc:1 z @session:out",
                "doc:3 k @session:out",
            ]),
        ),
        (
            "among tags",
            tag_premise(json!({ "among": ["memory:", "session:"] })),
            rows(&[
                "doc:1 x @session:out",
                "doc:1 y @session:out",
                "doc:1 z @session:out",
                "doc:3 k @session:out",
            ]),
        ),
    ];
    for (case, premise, expected) in cases {
        let (_branch, stack) = fixture(operator, peer, vec![], vec![inducing(premise)]).await?;
        names(&stack, operator).await?;
        tags(&stack, operator).await?;
        assert_eq!(hits(&stack, operator).await?, expected, "{case}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_list_of_layers_in_an_inductive_premise() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    inductive_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_reads_a_list_of_layers_in_an_inductive_premise` runs the scenario
/// on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_list_of_layers_in_an_inductive_premise_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    inductive_scenario(&operator, &peer).await
}

/// The rows a subscription asserted and retracted on its next poll,
/// each shown and sorted; both empty when it delivered nothing.
async fn next<S: PeerSpace>(
    subscription: &mut crate::Subscription<PremiseQuery>,
    operator: &Peer<S, Session>,
) -> Result<(Vec<String>, Vec<String>)> {
    Ok(match subscription.poll(operator).await? {
        None => (vec![], vec![]),
        Some(delta) => {
            let mut asserted: Vec<String> = delta.asserted.iter().map(shown).collect();
            let mut retracted: Vec<String> = delta.retracted.iter().map(shown).collect();
            asserted.sort();
            retracted.sort();
            (asserted, retracted)
        }
    })
}

/// A subscription to a `max` read delivers the change when the
/// higher-ranked listed layer gains the cell, changes it and loses it,
/// for both cardinalities, and nothing when an unlisted layer does.
async fn ranked_subscription_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    names(&stack, operator).await?;
    tags(&stack, operator).await?;
    let mut named = stack.subscription(names_in(LayerList::max(vec![p(), s()])?)?);
    let mut tagged = stack.subscription(tags_in(LayerList::max(vec![p(), s()])?)?);
    let (initial, _) = next(&mut named, operator).await?;
    assert_eq!(
        initial,
        rows(&[
            "doc:1 s1 @session:",
            "doc:2 p2 @memory:",
            "doc:5 same @session:",
        ])
    );
    let (initial, _) = next(&mut tagged, operator).await?;
    assert_eq!(
        initial,
        rows(&["doc:1 y @session:", "doc:1 z @session:", "doc:3 k @memory:",])
    );

    // session: gains doc:2's name and doc:3's tags.
    stack
        .assert(name("doc:2", "s2", &s()))
        .assert(tag("doc:3", "n", &s()))
        .perform(operator)
        .await?;
    assert_eq!(
        next(&mut named, operator).await?,
        (rows(&["doc:2 s2 @session:"]), rows(&["doc:2 p2 @memory:"])),
        "the higher layer gains the cell"
    );
    assert_eq!(
        next(&mut tagged, operator).await?,
        (rows(&["doc:3 n @session:"]), rows(&["doc:3 k @memory:"])),
    );

    // session: changes them.
    stack
        .transaction()
        .retract(name("doc:2", "s2", &s()))
        .assert(name("doc:2", "s3", &s()))
        .retract(tag("doc:3", "n", &s()))
        .assert(tag("doc:3", "m", &s()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        next(&mut named, operator).await?,
        (rows(&["doc:2 s3 @session:"]), rows(&["doc:2 s2 @session:"])),
        "the higher layer changes the cell"
    );
    assert_eq!(
        next(&mut tagged, operator).await?,
        (rows(&["doc:3 m @session:"]), rows(&["doc:3 n @session:"])),
    );

    // An unlisted layer gains and changes cells: nothing.
    stack
        .assert(name("doc:2", "x2", &x()))
        .assert(tag("doc:3", "v", &x()))
        .perform(operator)
        .await?;
    assert_eq!(next(&mut named, operator).await?, (vec![], vec![]));
    assert_eq!(next(&mut tagged, operator).await?, (vec![], vec![]));

    // session: loses them: the primary's claims come back.
    stack
        .transaction()
        .retract(name("doc:2", "s3", &s()))
        .retract(tag("doc:3", "m", &s()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        next(&mut named, operator).await?,
        (rows(&["doc:2 p2 @memory:"]), rows(&["doc:2 s3 @session:"])),
        "the higher layer loses the cell"
    );
    assert_eq!(
        next(&mut tagged, operator).await?,
        (rows(&["doc:3 k @memory:"]), rows(&["doc:3 m @session:"])),
    );

    // The lower layer changes a cell the higher one holds: nothing.
    stack
        .assert(name("doc:1", "p1b", &p()))
        .assert(tag("doc:1", "u", &p()))
        .perform(operator)
        .await?;
    assert_eq!(next(&mut named, operator).await?, (vec![], vec![]));
    assert_eq!(next(&mut tagged, operator).await?, (vec![], vec![]));
    Ok(())
}

#[dialog_common::test]
async fn it_delivers_a_ranked_list_reads_change() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    ranked_subscription_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_delivers_a_ranked_list_reads_change` runs the scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_delivers_a_ranked_list_reads_change_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    ranked_subscription_scenario(&operator, &peer).await
}

/// A subscription to an `among` read delivers a listed layer's change
/// and nothing when an unlisted layer changes.
async fn among_subscription_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    names(&stack, operator).await?;
    tags(&stack, operator).await?;
    let mut named = stack.subscription(names_in(LayerList::among(vec![p(), s()])?)?);
    let mut tagged = stack.subscription(tags_in(LayerList::among(vec![p(), s()])?)?);
    next(&mut named, operator).await?;
    next(&mut tagged, operator).await?;

    stack
        .assert(name("doc:2", "s2", &s()))
        .assert(tag("doc:3", "k", &s()))
        .perform(operator)
        .await?;
    assert_eq!(
        next(&mut named, operator).await?,
        (rows(&["doc:2 s2 @session:"]), vec![]),
        "a listed layer gains the cell; the primary's row stays"
    );
    assert_eq!(
        next(&mut tagged, operator).await?,
        (rows(&["doc:3 k @session:"]), vec![]),
        "k, already in the primary, comes again from session:"
    );

    stack
        .assert(name("doc:2", "x2", &x()))
        .assert(tag("doc:3", "v", &x()))
        .perform(operator)
        .await?;
    assert_eq!(next(&mut named, operator).await?, (vec![], vec![]));
    assert_eq!(next(&mut tagged, operator).await?, (vec![], vec![]));

    stack
        .transaction()
        .retract(tag("doc:3", "k", &s()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        next(&mut tagged, operator).await?,
        (vec![], rows(&["doc:3 k @session:"])),
        "the listed layer loses its copy; the primary's stays"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_delivers_an_among_reads_change() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    among_subscription_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_delivers_an_among_reads_change` runs the scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_delivers_an_among_reads_change_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    among_subscription_scenario(&operator, &peer).await
}

/// `app/active` of `app:` as the layer `layer`, written into `at`.
fn active(layer: &Entity, at: &Entity) -> impl Statement + use<> {
    AttributeStatement {
        the: QueryRelation::from(
            "app/active"
                .parse::<dialog_corpus::Relation>()
                .expect("a relation"),
        ),
        of: entity("app:"),
        is: Value::Entity(layer.clone()),
        cause: None,
        cardinality: Some(Cardinality::One),
    }
    .at(at.clone())
}

/// The read of `app:`'s `app/active` over `[memory:, session:]` with
/// `max`: the override `session:` holds if it holds one, else the
/// default the primary holds.
fn active_read() -> Result<PremiseQuery> {
    premise(
        "app/active",
        Cardinality::One,
        Term::from(entity("app:")),
        Term::var("v"),
        LayerList::max(vec![p(), s()])?.binding(Term::var("l"))?,
    )
}

/// `max` reads "the override if there is one, else the default": the
/// primary holds `app/active` as `memory:` (the default), `session:` may
/// hold it as `session:drafts` (the override). The read returns
/// `session:drafts` with the override and `memory:` without, and a
/// subscription to the read flips to the override when it is asserted
/// and back when it is retracted.
///
/// Not pinned here: an inductive rule whose head's `in` is the variable
/// this read binds writing into the layer the read returns. A head whose
/// layer is a variable the body binds writes into the primary on main
/// whatever the body reads, a list or not (#1008, fixed on #974); the
/// read is what this change adds.
async fn override_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    // The default alone.
    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    stack.assert(active(&p(), &p())).perform(operator).await?;
    assert_eq!(
        read(&stack, operator, active_read()?).await?,
        rows(&["- memory: @memory:"]),
        "no override: the default"
    );

    // The override beside the default.
    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    stack
        .assert(active(&p(), &p()))
        .assert(active(&drafts(), &s()))
        .perform(operator)
        .await?;
    assert_eq!(
        read(&stack, operator, active_read()?).await?,
        rows(&["- session:drafts @session:"]),
        "the override"
    );

    // A subscription to the read flips with the override.
    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    stack.assert(active(&p(), &p())).perform(operator).await?;
    let mut subscription = stack.subscription(active_read()?);
    assert_eq!(
        next(&mut subscription, operator).await?,
        (rows(&["- memory: @memory:"]), vec![]),
        "the default, first"
    );
    stack
        .assert(active(&drafts(), &s()))
        .perform(operator)
        .await?;
    assert_eq!(
        next(&mut subscription, operator).await?,
        (
            rows(&["- session:drafts @session:"]),
            rows(&["- memory: @memory:"])
        ),
        "the override asserted: the read flips to it"
    );
    stack
        .transaction()
        .retract(active(&drafts(), &s()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        next(&mut subscription, operator).await?,
        (
            rows(&["- memory: @memory:"]),
            rows(&["- session:drafts @session:"])
        ),
        "the override retracted: the read flips back to the default"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_the_override_if_there_is_one_else_the_default() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    override_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_reads_the_override_if_there_is_one_else_the_default` runs the
/// scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_the_override_if_there_is_one_else_the_default_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    override_scenario(&operator, &peer).await
}

/// With the binding left blank, a subscription to an `among` read
/// follows the set the read is: a claim two listed layers hold stays
/// while either holds it, so one of them retracting it delivers nothing,
/// and the last retracting it delivers its retraction, under both
/// cardinalities. A listed layer gaining a claim another listed layer
/// holds delivers nothing either. The read agrees with the subscription
/// after each change.
async fn among_set_subscription_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    names(&stack, operator).await?;
    tags(&stack, operator).await?;
    let named_read = || {
        premise(
            "bookmark/name",
            Cardinality::One,
            Term::var("e"),
            Term::var("v"),
            LayerList::among(vec![p(), s()])?,
        )
    };
    let tagged_read = || {
        premise(
            "bookmark/tag",
            Cardinality::Many,
            Term::var("e"),
            Term::var("v"),
            LayerList::among(vec![p(), s()])?,
        )
    };
    let mut named = stack.subscription(named_read()?);
    let mut tagged = stack.subscription(tagged_read()?);
    let all_names = rows(&["doc:1 p1 @-", "doc:1 s1 @-", "doc:2 p2 @-", "doc:5 same @-"]);
    let all_tags = rows(&["doc:1 x @-", "doc:1 y @-", "doc:1 z @-", "doc:3 k @-"]);
    assert_eq!(
        next(&mut named, operator).await?,
        (all_names.clone(), vec![])
    );
    assert_eq!(
        next(&mut tagged, operator).await?,
        (all_tags.clone(), vec![])
    );

    // session: retracts `same` and `y`; the primary still holds both.
    stack
        .transaction()
        .retract(name("doc:5", "same", &s()))
        .retract(tag("doc:1", "y", &s()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        next(&mut named, operator).await?,
        (vec![], vec![]),
        "one of two holders retracts: nothing"
    );
    assert_eq!(next(&mut tagged, operator).await?, (vec![], vec![]));
    assert_eq!(read(&stack, operator, named_read()?).await?, all_names);
    assert_eq!(read(&stack, operator, tagged_read()?).await?, all_tags);

    // The primary retracts them too: the last holder.
    stack
        .transaction()
        .retract(name("doc:5", "same", &p()))
        .retract(tag("doc:1", "y", &p()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        next(&mut named, operator).await?,
        (vec![], rows(&["doc:5 same @-"])),
        "the last holder retracts: the claim's retraction"
    );
    assert_eq!(
        next(&mut tagged, operator).await?,
        (vec![], rows(&["doc:1 y @-"]))
    );
    let fewer_names = rows(&["doc:1 p1 @-", "doc:1 s1 @-", "doc:2 p2 @-"]);
    let fewer_tags = rows(&["doc:1 x @-", "doc:1 z @-", "doc:3 k @-"]);
    assert_eq!(read(&stack, operator, named_read()?).await?, fewer_names);
    assert_eq!(read(&stack, operator, tagged_read()?).await?, fewer_tags);

    // session: gains claims the primary holds, and an unlisted layer
    // gains others: nothing.
    stack
        .assert(name("doc:2", "p2", &s()))
        .assert(tag("doc:3", "k", &s()))
        .assert(name("doc:2", "x2", &x()))
        .assert(tag("doc:3", "v", &x()))
        .perform(operator)
        .await?;
    assert_eq!(
        next(&mut named, operator).await?,
        (vec![], vec![]),
        "a second holder asserts: nothing"
    );
    assert_eq!(next(&mut tagged, operator).await?, (vec![], vec![]));
    assert_eq!(read(&stack, operator, named_read()?).await?, fewer_names);
    assert_eq!(read(&stack, operator, tagged_read()?).await?, fewer_tags);
    Ok(())
}

#[dialog_common::test]
async fn it_delivers_the_set_an_among_read_with_no_binding_is() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    among_set_subscription_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_delivers_the_set_an_among_read_with_no_binding_is` runs the
/// scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_delivers_the_set_an_among_read_with_no_binding_is_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    among_set_subscription_scenario(&operator, &peer).await
}

/// `the` of `of` as `is`, a value of any type, written into `at`.
fn typed(
    the: &str,
    of: &str,
    is: Value,
    cardinality: Cardinality,
    at: &Entity,
) -> impl Statement + use<> {
    AttributeStatement {
        is,
        ..claim(the, of, "", cardinality)
    }
    .at(at.clone())
}

/// Cardinality many: a value an earlier premise binds reads as the same
/// value written as a constant does. `doc:1` holds the tag "x" in the
/// primary and the integer 42 in `session:`; a read of "x" over
/// `max [memory:, session:]` finds the primary the highest listed layer
/// holding a text tag, whether "x" is the constant or the value `doc:9`'s
/// tag (in the unlisted `session:x`) binds.
async fn bound_value_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    stack
        .assert(tag("doc:1", "x", &p()))
        .assert(typed(
            "bookmark/tag",
            "doc:1",
            Value::SignedInt(42),
            Cardinality::Many,
            &s(),
        ))
        .assert(tag("doc:9", "x", &x()))
        .perform(operator)
        .await?;
    let listed = || LayerList::max(vec![p(), s()])?.binding(Term::var("l"));
    let literal = premise(
        "bookmark/tag",
        Cardinality::Many,
        Term::var("e"),
        Term::Constant(Value::String("x".to_string())),
        listed()?,
    )?;
    assert_eq!(
        read(&stack, operator, literal).await?,
        rows(&["doc:1 - @memory:"]),
        "the constant"
    );
    let relation = || -> Result<Term<QueryRelation>> {
        Ok(Term::from(QueryRelation::from(
            "bookmark/tag".parse::<dialog_corpus::Relation>()?,
        )))
    };
    let binding = AttributeQuery::new(
        relation()?,
        Term::from(entity("doc:9")),
        Term::var("v"),
        Term::blank(),
        Some(Cardinality::Many),
    );
    let reading = AttributeQuery::new(
        relation()?,
        Term::var("e"),
        Term::var("v"),
        Term::blank(),
        Some(Cardinality::Many),
    )
    .with_layer(listed()?);
    let bound = PremiseQuery::new(
        vec![
            Premise::Assert(Proposition::Attribute(Box::new(binding))),
            Premise::Assert(Proposition::Attribute(Box::new(reading))),
        ],
        vec!["e", "v", "l"],
    )?;
    assert_eq!(
        read(&stack, operator, bound).await?,
        rows(&["doc:1 x @memory:"]),
        "the value an earlier premise binds: the same cell, layer and value"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_bound_value_as_the_constant_it_is() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    bound_value_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_reads_a_bound_value_as_the_constant_it_is` runs the scenario on
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_bound_value_as_the_constant_it_is_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    bound_value_scenario(&operator, &peer).await
}

/// A concept premise reading `out/label`, derived, of `?this` as
/// `?name`, its field's `in` `layering` (none when it is `None`).
fn label_premise(layering: Option<Json>) -> Json {
    let mut field = json!({ "the": "out/label", "as": "text:", "cardinality": "many" });
    if let Some(layering) = layering {
        field["in"] = layering;
    }
    json!({
        "assert": { "with": { "name": field } },
        "where": {
            "this": { "?": { "name": "this" } },
            "name": { "?": { "name": "name" } }
        }
    })
}

/// A rule deducing `out/best` of `?this` as the `?name` `premise` reads.
fn best_of(premise: Json) -> Json {
    json!({
        "deduce": { "with": { "name": {
            "the": "out/best", "as": "text:", "cardinality": "many"
        } } },
        "when": [premise]
    })
}

/// The `out/best` values deduced, each as `of value`, sorted.
async fn bests<S: PeerSpace>(stack: &Stack, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    concluded(stack, operator, "out/best").await
}

/// A list on a field whose attribute a rule derives: a deduced claim
/// lies in no layer, and the read reads every deduced claim whatever the
/// list names, as it reads them whatever a constant or variable layer
/// names, and as with no `in` at all. The rule reading through the list
/// is stratified after the rule deriving what it reads: both stand, and
/// the one reads all the other derives. `out/label` is derived from
/// every `bookmark/name` winner, read with no `in`.
async fn derived_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let label = deducing(json!({
        "assert": { "with": { "name": {
            "the": "bookmark/name", "as": "text:", "cardinality": "one"
        } } },
        "where": {
            "this": { "?": { "name": "this" } },
            "name": { "?": { "name": "name" } }
        }
    }));
    let derived = rows(&["doc:1 x1", "doc:2 p2", "doc:3 x3", "doc:4 a4", "doc:5 same"]);
    let cases = [
        ("no in", None),
        ("in memory:", Some(json!("memory:"))),
        ("in ?l", Some(json!({ "?": { "name": "l" } }))),
        ("max", Some(json!({ "max": ["memory:", "session:"] }))),
        (
            "max, binding ?l",
            Some(json!({ "max": ["memory:", "session:"], "bind": { "?": { "name": "l" } } })),
        ),
        ("min", Some(json!({ "min": ["session:"] }))),
        ("among", Some(json!({ "among": ["memory:", "session:"] }))),
    ];
    let mut seen = Vec::new();
    let mut wanted = Vec::new();
    for (case, layering) in cases {
        let best = best_of(label_premise(layering));
        let (_branch, stack) = fixture(operator, peer, vec![label.clone(), best], vec![]).await?;
        names(&stack, operator).await?;
        assert_eq!(labels(&stack, operator).await?, derived, "{case}");
        seen.push((case, bests(&stack, operator).await?));
        wanted.push((case, derived.clone()));
    }
    assert_eq!(seen, wanted);
    Ok(())
}

#[dialog_common::test]
async fn it_reads_every_derived_claim_whatever_the_list() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    derived_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_reads_every_derived_claim_whatever_the_list` runs the scenario on
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_every_derived_claim_whatever_the_list_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    derived_scenario(&operator, &peer).await
}

/// The rows a fold subscription asserted and retracted on its next
/// poll, each as `of count`, sorted.
async fn folded<S: PeerSpace>(
    subscription: &mut crate::Subscription<Fold<AttributeQuery, PremiseQuery>>,
    operator: &Peer<S, Session>,
) -> Result<(Vec<String>, Vec<String>)> {
    let shown = |row: &FoldConclusion| {
        let of = match row.get("e") {
            Some(Value::Entity(entity)) => entity.to_string(),
            other => format!("{other:?}"),
        };
        let count = match row.get("n") {
            Some(Value::UnsignedInt(count)) => count.to_string(),
            other => format!("{other:?}"),
        };
        format!("{of} {count}")
    };
    Ok(match subscription.poll(operator).await? {
        None => (vec![], vec![]),
        Some(delta) => {
            let mut asserted: Vec<String> = delta.asserted.iter().map(shown).collect();
            let mut retracted: Vec<String> = delta.retracted.iter().map(shown).collect();
            asserted.sort();
            retracted.sort();
            (asserted, retracted)
        }
    })
}

/// A fold over a list read: each named document with how many tags
/// `max [memory:, session:]` reads of it, none counted 0. A subscription
/// to it delivers a count when the highest listed layer holding the cell
/// changes what it holds, or the cell falls through to a lower one, and
/// nothing when an unlisted layer changes, or a listed one changes a
/// cell's tags and not their number.
async fn fold_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    names(&stack, operator).await?;
    tags(&stack, operator).await?;
    let documents = AttributeQuery::new(
        Term::from(QueryRelation::from(
            "bookmark/name".parse::<dialog_corpus::Relation>()?,
        )),
        Term::var("e"),
        Term::blank(),
        Term::blank(),
        Some(Cardinality::One),
    );
    let counted = Fold::new(
        documents,
        tags_in(LayerList::max(vec![p(), s()])?)?,
        Reduce::new(
            vec!["e".into()],
            vec![ReduceEntry::new("n", Aggregator::Count, Term::var("v"))],
        ),
    );
    let mut subscription = stack.subscription(counted);
    assert_eq!(
        folded(&mut subscription, operator).await?,
        (
            rows(&["doc:1 2", "doc:2 0", "doc:3 1", "doc:4 0", "doc:5 0"]),
            vec![]
        ),
        "doc:1 counts session:'s y and z, doc:3 the primary's k"
    );

    stack
        .assert(tag("doc:3", "n", &s()))
        .assert(tag("doc:3", "m", &s()))
        .perform(operator)
        .await?;
    assert_eq!(
        folded(&mut subscription, operator).await?,
        (rows(&["doc:3 2"]), rows(&["doc:3 1"])),
        "session: gains doc:3's cell: its two tags, the primary's passed over"
    );

    stack
        .transaction()
        .retract(tag("doc:1", "z", &s()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        folded(&mut subscription, operator).await?,
        (rows(&["doc:1 1"]), rows(&["doc:1 2"])),
        "session: holds doc:1's y alone"
    );

    stack
        .transaction()
        .retract(tag("doc:1", "y", &s()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        folded(&mut subscription, operator).await?,
        (rows(&["doc:1 2"]), rows(&["doc:1 1"])),
        "session: loses doc:1's cell: the primary's x and y"
    );

    stack
        .assert(tag("doc:1", "v", &x()))
        .assert(tag("doc:2", "v", &x()))
        .perform(operator)
        .await?;
    assert_eq!(
        folded(&mut subscription, operator).await?,
        (vec![], vec![]),
        "an unlisted layer gains tags: nothing"
    );

    stack
        .transaction()
        .retract(tag("doc:3", "n", &s()))
        .assert(tag("doc:3", "o", &s()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(
        folded(&mut subscription, operator).await?,
        (vec![], vec![]),
        "session: changes doc:3's tags, not their number: nothing"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_delivers_a_fold_over_a_list_read() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    fold_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_delivers_a_fold_over_a_list_read` runs the scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_delivers_a_fold_over_a_list_read_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    fold_scenario(&operator, &peer).await
}

/// A list in a rule's head is refused as the rule compiles, in a
/// deductive rule and in an inductive one of either polarity, by the
/// head field naming it: a list is read, and a conclusion is no read.
/// So is a list binding a slot the body binds, which names no more one
/// layer to write into than a list binding nothing. Refused as it
/// compiles, the rule is never installed, so nothing is written for
/// it, and an inductive rule read from its JSON is refused with the
/// same error. The same rule with no `in` in its head compiles.
#[dialog_common::test]
fn it_refuses_a_list_of_layers_in_a_rule_head() -> Result<()> {
    let head = |layering: Option<Json>| {
        let mut field = json!({ "the": "out/label", "as": "text:", "cardinality": "many" });
        if let Some(layering) = layering {
            field["in"] = layering;
        }
        json!({ "with": { "name": field } })
    };
    let refused = TypeError::ListedHead {
        field: "name".into(),
    }
    .to_string();
    let cases = [
        (
            "binding nothing",
            json!({ "max": ["memory:", "session:"] }),
            name_premise(json!("memory:")),
        ),
        (
            "binding a slot the body binds",
            json!({ "max": ["memory:", "session:"], "bind": { "?": { "name": "l" } } }),
            name_premise(json!({ "?": { "name": "l" } })),
        ),
    ];
    for (case, listed, body) in cases {
        let deductive: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": head(Some(listed.clone())), "when": [body.clone()]
        }))?;
        assert!(
            matches!(
                deductive.compile(),
                Err(TypeError::ListedHead { field }) if field == "name"
            ),
            "{case}"
        );
        for polarity in ["assert!", "retract!"] {
            let mut rule = json!({ "when": [body.clone()] });
            rule[polarity] = head(Some(listed.clone()));
            let inductive: InductiveRuleDescriptor = serde_json::from_value(rule.clone())?;
            assert!(
                matches!(
                    inductive.compile(),
                    Err(TypeError::ListedHead { field }) if field == "name"
                ),
                "{case}, {polarity}"
            );
            assert!(
                matches!(
                    serde_json::from_value::<InductiveRule>(rule),
                    Err(error) if error.to_string() == refused
                ),
                "{case}, {polarity}"
            );
        }
    }

    let plain: DeductiveRuleDescriptor = serde_json::from_value(
        json!({ "deduce": head(None), "when": [name_premise(json!("memory:"))] }),
    )?;
    plain.compile()?;
    Ok(())
}

/// A concept naming `bookmark/name` as its field `name`, the field's `in`
/// `layering` (none when it is `None`).
fn named_concept(layering: Option<Json>) -> Result<ConceptDescriptor> {
    let mut field = json!({ "the": "bookmark/name", "as": "text:", "cardinality": "one" });
    if let Some(layering) = layering {
        field["in"] = layering;
    }
    Ok(serde_json::from_value(
        json!({ "with": { "name": field } }),
    )?)
}

/// The rows `concept` reads back through `stack`, every field bound.
async fn instances<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    concept: &ConceptDescriptor,
) -> Result<usize> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    for (field, _) in concept.with().iter() {
        terms.insert(field.to_string(), Term::var(field));
    }
    let rows: Vec<ConceptConclusion> = stack
        .query()
        .select(ConceptQuery {
            predicate: concept.clone(),
            terms,
        })
        .perform(operator)
        .try_vec()
        .await?;
    Ok(rows.len())
}

/// Every `bookmark/name` the stack holds, in any layer, as `of value
/// @layer`.
async fn every_name<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
) -> Result<Vec<String>> {
    read(
        stack,
        operator,
        premise(
            "bookmark/name",
            Cardinality::One,
            Term::var("e"),
            Term::var("v"),
            Term::<Entity>::var("l"),
        )?,
    )
    .await
}

/// A list is read, never written through: a concept instance giving a
/// value to a field whose `in` is a list is refused as it is built
/// (`TypeError::ListedWrite`), whether the list binds a layer or not
/// and whatever layer the instance binds it to, so nothing is written
/// to any layer. The same concept with no `in` writes, and reads its
/// instance back.
async fn instance_write_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let cases = [
        ("max, no binding", json!({ "max": ["session:"] }), None),
        (
            "among, bound to an unlisted layer",
            json!({ "among": ["session:"], "bind": { "?": { "name": "l" } } }),
            Some(x()),
        ),
        (
            "among, bound to a listed layer",
            json!({ "among": ["session:"], "bind": { "?": { "name": "l" } } }),
            Some(s()),
        ),
    ];
    for (case, layering, bound) in cases {
        let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
        let concept = named_concept(Some(layering))?;
        let mut builder = concept
            .edit(entity("doc:1"))
            .with("name", "hello".to_string());
        if let Some(layer) = bound {
            builder = builder.with("l", layer);
        }
        assert!(
            matches!(
                builder.build(),
                Err(TypeError::ListedWrite { field }) if field == "name"
            ),
            "{case}"
        );
        assert_eq!(
            every_name(&stack, operator).await?,
            Vec::<String>::new(),
            "{case}"
        );
        assert_eq!(instances(&stack, operator, &concept).await?, 0, "{case}");
    }

    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    let plain = named_concept(None)?;
    stack
        .assert(
            plain
                .edit(entity("doc:1"))
                .with("name", "hello".to_string())
                .build()?,
        )
        .perform(operator)
        .await?;
    assert_eq!(
        every_name(&stack, operator).await?,
        rows(&["doc:1 hello @memory:"])
    );
    assert_eq!(instances(&stack, operator, &plain).await?, 1);
    Ok(())
}

/// A concept reading a field through a list is read-only for that field;
/// the field's claims are written and retracted through a statement
/// naming the one layer.
///
/// - A required listed field: the concept reads an instance it can
///   neither build nor retract, since a retraction through a concept is
///   a built instance. Left out, the field is `OmittedRequirement`;
///   given, it is `ListedWrite`. Nothing changes, and the claim is
///   retracted through `session:`.
/// - An optional listed field: an instance builds without it, writes
///   and retracts its other fields and leaves the listed claim alone,
///   and is refused with it.
async fn listed_field_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let listed = || json!({ "max": ["memory:", "session:"] });
    let held = || rows(&["doc:1 hello @session:"]);

    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    stack
        .assert(name("doc:1", "hello", &s()))
        .perform(operator)
        .await?;
    let required = named_concept(Some(listed()))?;
    assert_eq!(instances(&stack, operator, &required).await?, 1);
    assert!(matches!(
        required.edit(entity("doc:1")).build(),
        Err(TypeError::OmittedRequirement { binding }) if binding == "name"
    ));
    assert!(matches!(
        required
            .edit(entity("doc:1"))
            .with("name", "hello".to_string())
            .build(),
        Err(TypeError::ListedWrite { field }) if field == "name"
    ));
    assert_eq!(every_name(&stack, operator).await?, held());
    assert_eq!(instances(&stack, operator, &required).await?, 1);
    stack
        .transaction()
        .retract(name("doc:1", "hello", &s()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(every_name(&stack, operator).await?, Vec::<String>::new());
    assert_eq!(instances(&stack, operator, &required).await?, 0);

    let (_branch, stack) = fixture(operator, peer, vec![], vec![]).await?;
    stack
        .assert(name("doc:1", "hello", &s()))
        .perform(operator)
        .await?;
    let optional: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        "title": { "the": "bookmark/title", "as": "text:", "cardinality": "one" },
        "name": {
            "the": "bookmark/name", "as": "text:", "cardinality": "one",
            "in": listed(), "optional": true
        }
    } }))?;
    assert!(matches!(
        optional
            .edit(entity("doc:1"))
            .with("title", "a title".to_string())
            .with("name", "hello".to_string())
            .build(),
        Err(TypeError::ListedWrite { field }) if field == "name"
    ));
    assert_eq!(instances(&stack, operator, &optional).await?, 0);
    let titled = optional
        .edit(entity("doc:1"))
        .with("title", "a title".to_string())
        .build()?;
    stack.assert(titled.clone()).perform(operator).await?;
    assert_eq!(instances(&stack, operator, &optional).await?, 1);
    assert_eq!(every_name(&stack, operator).await?, held());
    stack
        .transaction()
        .retract(titled)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(instances(&stack, operator, &optional).await?, 0);
    assert_eq!(every_name(&stack, operator).await?, held());
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_listed_field_it_does_not_write() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    listed_field_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_reads_a_listed_field_it_does_not_write` runs the scenario on the
/// web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_listed_field_it_does_not_write_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    listed_field_scenario(&operator, &peer).await
}

#[dialog_common::test]
async fn it_refuses_to_write_through_a_list_of_layers() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    instance_write_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_refuses_to_write_through_a_list_of_layers` runs the scenario on
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_to_write_through_a_list_of_layers_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    instance_write_scenario(&operator, &peer).await
}

/// A deductive premise reading `bookmark/name` through `list`, which
/// binds `?l`, the premise binding the slot `l` to `layer`.
fn listed_slot_bound(list: Json, layer: Json) -> Json {
    let mut premise = name_premise(list);
    premise["where"]["l"] = layer;
    premise
}

/// A list's slot the premise binds to a layer reads the list, and keeps
/// the rows whose layer the list's read binds is that layer: under a
/// pick, the cells the highest-ranked listed layer holding them is that
/// one; under `among`, that layer's rows. Bound to a layer the list
/// does not name, it reads nothing, where the field reading that layer
/// itself (`in: session:x`) reads its rows. Each case installs its own
/// rule on the peer, apart only in its list or the layer, so each
/// reads its own.
async fn listed_slot_bound_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let bound = |pick: &str, listed: &[&str], layer: &str| {
        let mut list = json!({ "bind": { "?": { "name": "l" } } });
        list[pick] = json!(listed);
        listed_slot_bound(list, json!(layer))
    };
    let cases = [
        (
            "max [session:x memory:], bound to session:x",
            bound("max", &["session:x", "memory:"], "session:x"),
            rows(&["doc:3 x3"]),
        ),
        (
            "max [memory: session:], bound to session:",
            bound("max", &["memory:", "session:"], "session:"),
            rows(&["doc:1 s1", "doc:5 same"]),
        ),
        (
            "min [memory: session:], bound to session:",
            bound("min", &["memory:", "session:"], "session:"),
            rows(&[]),
        ),
        (
            "among [memory: session:], bound to memory:",
            bound("among", &["memory:", "session:"], "memory:"),
            rows(&["doc:1 p1", "doc:2 p2", "doc:5 same"]),
        ),
        (
            "max [memory: session:], bound to session:x, which it does not name",
            bound("max", &["memory:", "session:"], "session:x"),
            rows(&[]),
        ),
        (
            "session:x itself",
            name_premise(json!("session:x")),
            rows(&["doc:1 x1", "doc:3 x3"]),
        ),
    ];
    let mut seen = Vec::new();
    let mut wanted = Vec::new();
    for (case, premise, expected) in cases {
        let (_branch, stack) = fixture(operator, peer, vec![deducing(premise)], vec![]).await?;
        names(&stack, operator).await?;
        seen.push((case, labels(&stack, operator).await?));
        wanted.push((case, expected));
    }
    assert_eq!(seen, wanted);
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_list_whose_slot_a_premise_binds_to_a_layer() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    listed_slot_bound_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_reads_a_list_whose_slot_a_premise_binds_to_a_layer` runs the
/// scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_list_whose_slot_a_premise_binds_to_a_layer_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    listed_slot_bound_scenario(&operator, &peer).await
}

/// A deductive premise reading `bookmark/name` of `?this` as `?name` in
/// `name_layer` and `bookmark/tag` in `tag_layer`, binding each of
/// `extra` too.
fn name_and_tag(name_layer: Json, tag_layer: Json, extra: Json) -> Json {
    let mut terms = json!({
        "this": { "?": { "name": "this" } },
        "name": { "?": { "name": "name" } }
    });
    for (key, value) in extra.as_object().expect("terms") {
        terms[key] = value.clone();
    }
    json!({
        "assert": { "with": {
            "name": { "the": "bookmark/name", "as": "text:", "cardinality": "one", "in": name_layer },
            "tag": { "the": "bookmark/tag", "as": "text:", "cardinality": "many", "in": tag_layer }
        } },
        "where": terms
    })
}

/// A list and a variable layer sharing one slot read the name and the
/// tag in one layer: the layer the list elects the name from. In two
/// slots they read each in any layer of its own, and two slots the
/// premise binds to one variable, or to one layer, are one slot.
/// `doc:7` is named in `session:` and tagged in the primary, `doc:8`
/// named and tagged in `session:`.
async fn shared_slot_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let list =
        |slot: &str| json!({ "max": ["memory:", "session:"], "bind": { "?": { "name": slot } } });
    let var = |slot: &str| json!({ "?": { "name": slot } });
    let cases = [
        (
            "one slot",
            name_and_tag(list("l"), var("l"), json!({})),
            rows(&["doc:8 n8"]),
        ),
        (
            "a slot each",
            name_and_tag(list("l"), var("m"), json!({})),
            rows(&["doc:7 n7", "doc:8 n8"]),
        ),
        (
            "two slots bound to one variable",
            name_and_tag(
                list("l"),
                var("m"),
                json!({ "l": { "?": { "name": "x" } }, "m": { "?": { "name": "x" } } }),
            ),
            rows(&["doc:8 n8"]),
        ),
        (
            "two slots bound to session:",
            name_and_tag(
                list("l"),
                var("m"),
                json!({ "l": "session:", "m": "session:" }),
            ),
            rows(&["doc:8 n8"]),
        ),
        (
            "two slots bound to memory:, which elects no name",
            name_and_tag(
                list("l"),
                var("m"),
                json!({ "l": "memory:", "m": "memory:" }),
            ),
            rows(&[]),
        ),
    ];
    let mut seen = Vec::new();
    let mut wanted = Vec::new();
    for (case, premise, expected) in cases {
        let (_branch, stack) = fixture(operator, peer, vec![deducing(premise)], vec![]).await?;
        stack
            .assert(name("doc:7", "n7", &s()))
            .assert(tag("doc:7", "t", &p()))
            .assert(name("doc:8", "n8", &s()))
            .assert(tag("doc:8", "u", &s()))
            .perform(operator)
            .await?;
        seen.push((case, labels(&stack, operator).await?));
        wanted.push((case, expected));
    }
    assert_eq!(seen, wanted);
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_list_and_a_variable_layer_sharing_a_slot_in_one_layer() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    shared_slot_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_reads_a_list_and_a_variable_layer_sharing_a_slot_in_one_layer`
/// runs the scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_list_and_a_variable_layer_sharing_a_slot_in_one_layer_on_the_filesystem()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    shared_slot_scenario(&operator, &peer).await
}

/// A rule reading `bookmark/name` of `?this` twice, through `max` and
/// through `min` over `[memory: session:]`, binding the slots
/// `high_slot` and `low_slot`, and deducing the first as `out/hi`, the
/// second as `out/lo`.
fn ranked_both_ways(high_slot: &str, low_slot: &str) -> Json {
    let read = |pick: &str, slot: &str| {
        let mut list = json!({ "bind": { "?": { "name": slot } } });
        list[pick] = json!(["memory:", "session:"]);
        json!({ "the": "bookmark/name", "as": "text:", "cardinality": "one", "in": list })
    };
    json!({
        "deduce": { "with": {
            "hi": { "the": "out/hi", "as": "text:", "cardinality": "many" },
            "lo": { "the": "out/lo", "as": "text:", "cardinality": "many" }
        } },
        "when": [{
            "assert": { "with": { "x": read("max", high_slot), "y": read("min", low_slot) } },
            "where": {
                "this": { "?": { "name": "this" } },
                "x": { "?": { "name": "hi" } },
                "y": { "?": { "name": "lo" } }
            }
        }]
    })
}

/// Two lists over one attribute, each binding a slot of its own, read
/// each cell's highest-ranked and lowest-ranked claims whatever layers
/// they come from; sharing one slot, they read a cell only where both
/// come from one layer, which is a cell one layer holds alone (`doc:2`).
async fn two_list_slots_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let cases = [
        (
            "a slot each",
            ranked_both_ways("a", "b"),
            rows(&["doc:1 s1", "doc:2 p2", "doc:5 same"]),
            rows(&["doc:1 p1", "doc:2 p2", "doc:5 same"]),
        ),
        (
            "one slot",
            ranked_both_ways("a", "a"),
            rows(&["doc:2 p2"]),
            rows(&["doc:2 p2"]),
        ),
    ];
    let mut seen = Vec::new();
    let mut wanted = Vec::new();
    for (case, rule, high, low) in cases {
        let (_branch, stack) = fixture(operator, peer, vec![rule], vec![]).await?;
        names(&stack, operator).await?;
        seen.push((
            case,
            concluded(&stack, operator, "out/hi").await?,
            concluded(&stack, operator, "out/lo").await?,
        ));
        wanted.push((case, high, low));
    }
    assert_eq!(seen, wanted);
    Ok(())
}

#[dialog_common::test]
async fn it_reads_two_lists_over_one_attribute_in_their_own_slots() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    two_list_slots_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_reads_two_lists_over_one_attribute_in_their_own_slots` runs the
/// scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_two_lists_over_one_attribute_in_their_own_slots_on_the_filesystem() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    two_list_slots_scenario(&operator, &peer).await
}

/// The `out/label` rows a concept reading the label `in` `layering`
/// gives, each as `of value`, sorted, its `?l` bound to `layer` when
/// there is one.
async fn labels_in<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
    layering: Json,
    layer: Option<Entity>,
) -> Result<Vec<String>> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": { "name": {
        "the": "out/label", "as": "text:", "cardinality": "many", "in": layering
    } } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    if let Some(layer) = layer {
        terms.insert("l".into(), Term::<Any>::constant(layer));
    }
    let rows: Vec<ConceptConclusion> = stack
        .query()
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut labels: Vec<String> = rows
        .iter()
        .map(|row| {
            let text = |key: &str| match row.source().value_of(key) {
                Some(Value::String(text)) => text.clone(),
                Some(Value::Entity(entity)) => entity.to_string(),
                other => format!("{other:?}"),
            };
            format!("{} {}", text("this"), text("name"))
        })
        .collect();
    labels.sort();
    Ok(labels)
}

/// A concept reading through a list an attribute the one rule deriving
/// it writes into the layer its body reads in (`in: ?at`) reads every
/// deduced claim, as a variable layer and no `in` do. The list is no
/// renaming of the head's layer, so the rule is not re-headed onto the
/// concept, which would read the list's slot as the head's layer and
/// drop the list. A deduced claim lies in no layer, so the list with
/// its slot bound to a layer reads nothing, whether the list names the
/// layer (`session:`) or not (`session:x`), where the variable layer
/// bound to it, which the rule is re-headed onto, reads the names the
/// rule reads there.
async fn covering_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = json!({
        "deduce": { "with": { "name": {
            "the": "out/label", "as": "text:", "cardinality": "many",
            "in": { "?": { "name": "at" } }
        } } },
        "when": [{
            "assert": { "with": { "name": {
                "the": "bookmark/name", "as": "text:", "cardinality": "one",
                "in": { "?": { "name": "at" } }
            } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "name" } },
                "at": { "?": { "name": "at" } }
            }
        }]
    });
    let (_branch, stack) = fixture(operator, peer, vec![rule], vec![]).await?;
    names(&stack, operator).await?;
    let every = labels(&stack, operator).await?;
    let mut seen = Vec::new();
    let mut wanted = Vec::new();
    for (case, layering) in [
        ("in ?l", json!({ "?": { "name": "l" } })),
        (
            "max, binding ?l",
            json!({ "max": ["memory:", "session:"], "bind": { "?": { "name": "l" } } }),
        ),
        ("max", json!({ "max": ["memory:", "session:"] })),
        (
            "among, binding ?l",
            json!({ "among": ["memory:", "session:"], "bind": { "?": { "name": "l" } } }),
        ),
    ] {
        seen.push((case, labels_in(&stack, operator, layering, None).await?));
        wanted.push((case, every.clone()));
    }
    for (case, layering, layer, expected) in [
        (
            "in ?l, l = session:x",
            json!({ "?": { "name": "l" } }),
            x(),
            rows(&["doc:1 x1", "doc:3 x3"]),
        ),
        (
            "max, binding ?l, l = session:x, which it does not name",
            json!({ "max": ["memory:", "session:"], "bind": { "?": { "name": "l" } } }),
            x(),
            rows(&[]),
        ),
        (
            "in ?l, l = session:",
            json!({ "?": { "name": "l" } }),
            s(),
            rows(&["doc:1 s1", "doc:5 same"]),
        ),
        (
            "max, binding ?l, l = session:, which it names",
            json!({ "max": ["memory:", "session:"], "bind": { "?": { "name": "l" } } }),
            s(),
            rows(&[]),
        ),
    ] {
        seen.push((
            case,
            labels_in(&stack, operator, layering, Some(layer)).await?,
        ));
        wanted.push((case, expected));
    }
    assert_eq!(seen, wanted);
    Ok(())
}

#[dialog_common::test]
async fn it_reads_every_claim_a_rule_writing_into_a_layer_derives_through_a_list() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    covering_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_reads_every_claim_a_rule_writing_into_a_layer_derives_through_a_list`
/// runs the scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_every_claim_a_rule_writing_into_a_layer_derives_through_a_list_on_the_filesystem()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    covering_scenario(&operator, &peer).await
}

/// An inductive rule whose head writes into `?at`, the layer a list
/// read's `bind` elects: each claim lands in the layer its name was
/// elected from, `doc:1`'s in `session:`, which outranks the primary,
/// `doc:2`'s in the primary, which alone holds it.
async fn inductive_into_elected_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = json!({
        "assert!": { "with": { "name": {
            "the": "out/hit", "as": "text:", "cardinality": "many",
            "in": { "?": { "name": "at" } }
        } } },
        "when": [listed_slot_bound(
            json!({ "max": ["memory:", "session:"], "bind": { "?": { "name": "l" } } }),
            json!({ "?": { "name": "at" } }),
        )]
    });
    let (_branch, stack) = fixture(operator, peer, vec![], vec![rule]).await?;
    stack
        .assert(name("doc:1", "p1", &p()))
        .assert(name("doc:1", "s1", &s()))
        .assert(name("doc:2", "p2", &p()))
        .perform(operator)
        .await?;
    assert_eq!(
        hits(&stack, operator).await?,
        rows(&["doc:1 s1 @session:", "doc:2 p2 @memory:"])
    );
    Ok(())
}

#[dialog_common::test]
async fn it_writes_an_inductive_head_into_the_layer_a_list_elects() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    inductive_into_elected_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one.
/// `it_writes_an_inductive_head_into_the_layer_a_list_elects` runs the
/// scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_an_inductive_head_into_the_layer_a_list_elects_on_the_filesystem() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    inductive_into_elected_scenario(&operator, &peer).await
}
