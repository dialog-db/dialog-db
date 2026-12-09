//! What a subscription over a stack observes when its layers change.
//!
//! Diagnosis tests: each pins, with exact deliveries, what a live
//! subscription ([`Stack::subscribe`], polled by [`Stack::settle`]) and a
//! direct query see when a layer is written, a durable layer is pointed
//! elsewhere, the selection moves, a declaration moves, a layer is added
//! after the stack opened, and a row that binds a variable layer changes.
//!
//! A case whose right behaviour is not yet what happens is two tests: a
//! `known_fault` test asserting what happens today, and an ignored test
//! asserting the right behaviour, whose reason names the fault and what
//! fixes it. Fixing the fault turns the first red and the second green.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::slice::from_ref;

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeQuery, Cardinality, Claim, ConceptConclusion, ConceptDescriptor, ConceptQuery,
    DeductiveRule, Parameters, Term,
};

use super::tests::Operator;
use crate::helpers::test_repo;
use crate::placement::Pointer;
use crate::{Branch, CommitError, Delta, LayerDeclaration, LayerType, Stack, session_layer};

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

fn a() -> Entity {
    entity("session:a")
}

fn b() -> Entity {
    entity("session:b")
}

fn notes() -> Entity {
    entity("memory:notes")
}

/// `doc/title` of `doc` as `text`, with no layer named.
fn title(doc: &Entity, text: &str) -> impl Statement + use<> {
    dialog_query::the!("doc/title")
        .of(doc.clone())
        .is(text.to_string())
}

/// `doc/title` of `doc` as `text`, written into `at`.
fn title_at(doc: &Entity, text: &str, at: &Entity) -> impl Statement + use<> {
    title(doc, text).at(at.clone())
}

/// `cfg/layer` of `doc` naming `layer`, many-valued, written into `at`
/// (`None`: no layer named, the primary).
fn binding(doc: &Entity, layer: &Entity, at: Option<&Entity>) -> Changes {
    let mut changes = Changes::new();
    let row = dialog_query::the!("cfg/layer")
        .of(doc.clone())
        .is(layer.clone());
    match at {
        Some(at) => row.at(at.clone()).assert(&mut changes),
        None => row.assert(&mut changes),
    }
    changes
}

/// The retraction of [`binding`].
fn unbinding(doc: &Entity, layer: &Entity, at: Option<&Entity>) -> Changes {
    let mut changes = Changes::new();
    let row = dialog_query::the!("cfg/layer")
        .of(doc.clone())
        .is(layer.clone());
    match at {
        Some(at) => row.at(at.clone()).retract(&mut changes),
        None => row.retract(&mut changes),
    }
    changes
}

/// `cfg/layer` of `doc` naming `layer`, single-valued under `last`,
/// written into `at` (`None`: the primary).
fn active(doc: &Entity, layer: &Entity, at: Option<&Entity>) -> Changes {
    let mut changes = Changes::new();
    let row = AttributeStatement {
        the: QueryRelation::from("cfg/layer".parse::<dialog_corpus::Relation>().unwrap()),
        of: doc.clone(),
        is: dialog_corpus::Value::Entity(layer.clone()),
        cause: None,
        cardinality: Some(Cardinality::One),
    };
    match at {
        Some(at) => row.at(at.clone()).assert(&mut changes),
        None => row.assert(&mut changes),
    }
    changes
}

/// `doc/title` of every entity, `in` as `layer` (none: no layer named).
fn titles(layer: Option<Term<Entity>>) -> AttributeQuery {
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from(
            "doc/title".parse::<dialog_corpus::Relation>().unwrap(),
        ))
        .of(Term::<Entity>::var("e"))
        .is(Term::<String>::var("t")),
    );
    match layer {
        Some(layer) => query.with_layer(layer),
        None => query,
    }
}

fn titles_in(layer: &Entity) -> AttributeQuery {
    titles(Some(Term::Constant(dialog_corpus::Value::Entity(
        layer.clone(),
    ))))
}

/// `view/shown`: the concept the variable-layer rule derives.
fn shown() -> ConceptDescriptor {
    serde_json::from_value(serde_json::json!({
        "with": { "shown": { "the": "view/shown", "as": "text:" } }
    }))
    .expect("a concept")
}

/// `view/shown(e) := t :- cfg/layer(e) = ?l, doc/title(e) = t in ?l`;
/// with `last`, `cfg/layer` is read single-valued under `last`.
fn shown_rule(last: bool) -> Result<DeductiveRule> {
    let mut layer = serde_json::json!({ "the": "cfg/layer", "as": "entity:" });
    if last {
        layer["pick"] = serde_json::json!("last");
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "shown": { "the": "view/shown", "as": "text:" } } },
        "when": [
            {
                "assert": { "with": { "layer": layer } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "layer": { "?": { "name": "l" } }
                }
            },
            {
                "assert": { "with": { "title": {
                    "the": "doc/title", "as": "text:", "in": { "?": { "name": "at" } }
                } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "shown" } },
                    "at": { "?": { "name": "l" } }
                }
            }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// `view/shown(e) := t :- doc/title(e) = t in <layer>`: a rule whose
/// descriptor places its read on one layer.
fn placed_rule(layer: &Entity) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "shown": { "the": "view/shown", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "title": {
                "the": "doc/title", "as": "text:", "in": layer.to_string()
            } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "shown" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

fn shown_query() -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("shown".into(), Term::var("shown"));
    ConceptQuery {
        predicate: shown(),
        terms,
    }
}

fn claims(rows: &[Claim]) -> Vec<String> {
    let mut rows: Vec<String> = rows
        .iter()
        .map(|claim| format!("{} {:?}", claim.of, claim.is))
        .collect();
    rows.sort();
    rows
}

fn concepts(rows: &[ConceptConclusion]) -> Vec<String> {
    let mut rows: Vec<String> = rows
        .iter()
        .map(|row| {
            format!(
                "{} {:?}",
                row.entity(),
                row.source().value_of("shown").expect("shown")
            )
        })
        .collect();
    rows.sort();
    rows
}

type Spelled = Vec<(Vec<String>, Vec<String>)>;

fn spell<C>(deltas: &[Delta<C>], each: fn(&[C]) -> Vec<String>) -> Spelled {
    deltas
        .iter()
        .map(|delta| (each(&delta.asserted), each(&delta.retracted)))
        .collect()
}

fn s(text: &str) -> String {
    format!("String({text:?})")
}

fn row(doc: &Entity, text: &str) -> String {
    format!("{doc} {}", s(text))
}

fn asserting(rows: &[String]) -> Spelled {
    vec![(rows.to_vec(), Vec::new())]
}

fn retracting(rows: &[String]) -> Spelled {
    vec![(Vec::new(), rows.to_vec())]
}

fn moving(asserted: &[String], retracted: &[String]) -> Spelled {
    vec![(asserted.to_vec(), retracted.to_vec())]
}

async fn fresh_claims(stack: &Stack, env: &Operator, query: AttributeQuery) -> Result<Vec<String>> {
    let rows: Vec<Claim> = stack.query().select(query).perform(env).try_vec().await?;
    Ok(claims(&rows))
}

async fn fresh_shown(stack: &Stack, env: &Operator) -> Result<Vec<String>> {
    let rows: Vec<ConceptConclusion> = stack
        .query()
        .select(shown_query())
        .perform(env)
        .try_vec()
        .await?;
    Ok(concepts(&rows))
}

/// A branch whose schema declares `layers` and holds `rules`, and the
/// operator.
async fn primary(
    layers: &[(Entity, LayerType)],
    rules: &[DeductiveRule],
) -> Result<(
    Operator,
    crate::Repository<dialog_credentials::Credential>,
    Branch,
)> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for (layer, kind) in layers {
        transaction = transaction.assert(LayerDeclaration::new(layer.clone(), *kind));
    }
    for rule in rules {
        transaction = transaction.assert(rule);
    }
    transaction.commit().publish().perform(&operator).await?;
    branch.refresh(&operator).await?;
    Ok((operator, repo, branch))
}

/// Case 1: a row asserted then retracted in `layer` reaches a
/// subscription naming no layer, one naming the layer by constant, and
/// one reading it through a variable bound from a `cfg/layer` row, each
/// after `settle`.
async fn write_into(layer: Entity, kind: LayerType) -> Result<()> {
    let (operator, _repo, branch) =
        primary(&[(layer.clone(), kind)], &[shown_rule(false)?]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let doc = entity("doc:1");
    stack
        .assert(binding(&doc, &layer, None))
        .perform(&operator)
        .await?;
    let mut none = stack.subscribe(titles(None));
    let mut constant = stack.subscribe(titles_in(&layer));
    let mut variable = stack.subscribe(shown_query());
    stack.settle(&operator).await?;
    assert_eq!(spell(&none.poll(), claims), asserting(&[]));
    assert_eq!(spell(&constant.poll(), claims), asserting(&[]));
    assert_eq!(spell(&variable.poll(), concepts), asserting(&[]));

    stack
        .assert(title_at(&doc, "T", &layer))
        .perform(&operator)
        .await?;
    assert!(stack.poll_scheduled(), "the write scheduled a poll");
    stack.settle(&operator).await?;
    let written = [row(&doc, "T")];
    assert_eq!(spell(&none.poll(), claims), asserting(&written), "no layer");
    assert_eq!(
        spell(&constant.poll(), claims),
        asserting(&written),
        "constant"
    );
    assert_eq!(
        spell(&variable.poll(), concepts),
        asserting(&written),
        "variable"
    );

    stack
        .assert(Changes::new())
        .retract(title_at(&doc, "T", &layer))
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    assert_eq!(
        spell(&none.poll(), claims),
        retracting(&written),
        "no layer"
    );
    assert_eq!(
        spell(&constant.poll(), claims),
        retracting(&written),
        "constant"
    );
    assert_eq!(
        spell(&variable.poll(), concepts),
        retracting(&written),
        "variable"
    );
    Ok(())
}

#[dialog_common::test]
async fn q1_a_write_into_a_session_layer_reaches_every_query_shape() -> Result<()> {
    write_into(a(), LayerType::Session).await
}

#[dialog_common::test]
async fn q1_a_write_into_a_durable_layer_reaches_every_query_shape() -> Result<()> {
    write_into(notes(), LayerType::Branch).await
}

/// A stack over `memory:notes` whose layer has stood at `one`, then at
/// `two` (`doc:1` titled "one", then "two"), with the revisions.
async fn two_revisions(
    stack: &Stack,
    env: &Operator,
) -> Result<(crate::Revision, crate::Revision)> {
    let doc = entity("doc:1");
    stack
        .assert(title_at(&doc, "one", &notes()))
        .perform(env)
        .await?;
    let one = stack.pointed(&notes()).expect("pointed");
    stack
        .assert(title_at(&doc, "two", &notes()))
        .retract(title_at(&doc, "one", &notes()))
        .perform(env)
        .await?;
    let two = stack.pointed(&notes()).expect("pointed");
    Ok((one, two))
}

/// Case 2a: a dispatch through the stack that writes the primary's
/// pointer facts of a durable layer back at an earlier revision (what a
/// sync's merge writes, with no write into the layer itself).
#[dialog_common::test]
async fn q2_a_pointer_rewritten_by_a_dispatch_through_the_stack() -> Result<()> {
    let (operator, _repo, branch) = primary(&[(notes(), LayerType::Branch)], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let (one, two) = two_revisions(&stack, &operator).await?;
    let doc = entity("doc:1");
    let mut reader = stack.subscribe(titles(None));
    stack.settle(&operator).await?;
    assert_eq!(
        spell(&reader.poll(), claims),
        asserting(&[row(&doc, "two")])
    );

    stack
        .assert(Pointer {
            layer: &notes(),
            revision: &one,
        })
        .retract(Pointer {
            layer: &notes(),
            revision: &two,
        })
        .perform(&operator)
        .await?;
    assert_eq!(
        fresh_claims(&stack, &operator, titles(None)).await?,
        vec![row(&doc, "one")],
        "a direct read through the stack, right after the dispatch, reads the layer where it now stands"
    );
    let reopened = branch.stack().perform(&operator).await?;
    assert_eq!(
        fresh_claims(&reopened, &operator, titles(None)).await?,
        vec![row(&doc, "one")],
        "a stack opened afresh reads the layer where the primary now points it"
    );
    let scheduled = stack.poll_scheduled();
    stack.settle(&operator).await?;
    let delivered = spell(&reader.poll(), claims);
    let direct = fresh_claims(&stack, &operator, titles(None)).await?;
    let pinned = stack.pointed(&notes()).map(|revision| revision.edition);
    assert_eq!(
        (scheduled, delivered, direct, pinned),
        (
            true,
            moving(&[row(&doc, "one")], &[row(&doc, "two")]),
            vec![row(&doc, "one")],
            Some(one.edition),
        ),
        "(scheduled, delivered, direct read, edition the stack holds the layer at)"
    );
    Ok(())
}

/// Case 2b: a sync whose pull moves the primary to a head that points
/// the durable layer at a tree another replica wrote.
#[dialog_common::test]
async fn q2_a_durable_layer_moved_by_a_sync() -> Result<()> {
    let (operator, repo, branch) = primary(&[(notes(), LayerType::Branch)], &[]).await?;
    let upstream = repo.branch("upstream").open().perform(&operator).await?;
    branch.set_upstream(&upstream).perform(&operator).await?;
    branch.push().perform(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;
    let mut reader = stack.subscribe(titles(None));
    stack.settle(&operator).await?;
    assert_eq!(spell(&reader.poll(), claims), asserting(&[]));

    let replica = repo.branch("replica").open().perform(&operator).await?;
    replica.set_upstream(&upstream).perform(&operator).await?;
    let other = replica
        .stack()
        .declare(LayerDeclaration::new(notes(), LayerType::Branch))
        .perform(&operator)
        .await?;
    other
        .sync(crate::Download::QueriedRanges)
        .perform(&operator)
        .await?;
    let doc = entity("doc:1");
    other
        .assert(title_at(&doc, "remote", &notes()))
        .perform(&operator)
        .await?;
    other
        .sync(crate::Download::QueriedRanges)
        .perform(&operator)
        .await?;

    stack
        .sync(crate::Download::QueriedRanges)
        .perform(&operator)
        .await?;
    let scheduled = stack.poll_scheduled();
    stack.settle(&operator).await?;
    assert_eq!(
        (scheduled, spell(&reader.poll(), claims)),
        (true, asserting(&[row(&doc, "remote")])),
        "(scheduled, delivered)"
    );
    Ok(())
}

/// What a stack `stack` that did not write the durable layer sees once
/// another writer moved it on the primary its handle shares, step by
/// step (see [`Foreign`]).
async fn observe_foreign_move(
    stack: &Stack,
    reader: &mut super::Subscriber<AttributeQuery>,
    env: &Operator,
) -> Result<Foreign> {
    let scheduled = stack.poll_scheduled();
    stack.schedule_poll();
    stack.settle(env).await?;
    let on_schedule = spell(&reader.poll(), claims);
    let direct = fresh_claims(stack, env, titles(None)).await?;
    stack.assert(Changes::new()).perform(env).await?;
    let dispatch_scheduled = stack.poll_scheduled();
    stack.settle(env).await?;
    let on_dispatch = spell(&reader.poll(), claims);
    let direct_after = fresh_claims(stack, env, titles(None)).await?;
    stack.schedule_poll();
    stack.settle(env).await?;
    let on_reschedule = spell(&reader.poll(), claims);
    Ok((
        scheduled,
        on_schedule,
        direct,
        dispatch_scheduled,
        on_dispatch,
        direct_after,
        on_reschedule,
    ))
}

/// What [`observe_foreign_move`] sees: whether the move scheduled a
/// poll; what `schedule_poll` + `settle` delivered; what a direct query
/// read; whether the stack's next empty dispatch scheduled a poll; what
/// `settle` delivered after it; what a direct query read after it; what
/// one more `schedule_poll` + `settle` delivered.
type Foreign = (
    bool,
    Spelled,
    Vec<String>,
    bool,
    Spelled,
    Vec<String>,
    Spelled,
);

/// What [`observe_foreign_move`] sees once `doc:1` is titled "other" in
/// the layer: nothing schedules (a move outside the stack is the
/// embedder's to schedule), the first poll the embedder schedules
/// delivers it, its pointer fact being in the subscription's demand
/// cover, and a direct read, which reads the pointer at the head it
/// reads, finds it.
fn foreign_expected() -> Foreign {
    let other = vec![row(&entity("doc:1"), "other")];
    (
        false,
        asserting(&other),
        other.clone(),
        false,
        Vec::new(),
        other,
        Vec::new(),
    )
}

/// Case 2c: a second stack opened on the same branch handle writes into
/// the durable layer; what the first stack sees.
async fn moved_by_another_stack_on_the_same_handle() -> Result<Foreign> {
    let (operator, _repo, branch) = primary(&[(notes(), LayerType::Branch)], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let other = branch.stack().perform(&operator).await?;
    let mut reader = stack.subscribe(titles(None));
    stack.settle(&operator).await?;
    assert_eq!(spell(&reader.poll(), claims), asserting(&[]));
    let doc = entity("doc:1");
    other
        .assert(title_at(&doc, "other", &notes()))
        .perform(&operator)
        .await?;
    assert_eq!(
        branch.revision(),
        stack.primary().revision(),
        "the handle is shared"
    );
    observe_foreign_move(&stack, &mut reader, &operator).await
}

/// What the tuple [`observe_foreign_move`] answers holds, in order.
const FOREIGN_FIELDS: &str = "(move scheduled, delivered on schedule_poll+settle, direct read, \
     empty dispatch scheduled, delivered after it, direct read after it, delivered on one more \
     schedule_poll+settle)";

/// Case 2c: the first poll the embedder schedules delivers the row
/// another stack on the same handle wrote, a direct read finds it before
/// any dispatch, and the stack's next dispatch, which reads the pointer
/// where the poll left it, schedules nothing more.
#[dialog_common::test]
async fn q2_a_durable_layer_moved_by_another_stack_on_the_same_handle() -> Result<()> {
    assert_eq!(
        moved_by_another_stack_on_the_same_handle().await?,
        foreign_expected(),
        "{FOREIGN_FIELDS}"
    );
    Ok(())
}

/// Case 2d: a stack on another handle of the same branch writes into
/// the durable layer; the stack's handle is refreshed by the embedder;
/// what the stack sees.
async fn moved_through_another_handle() -> Result<Foreign> {
    let (operator, repo, branch) = primary(&[(notes(), LayerType::Branch)], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let mut reader = stack.subscribe(titles(None));
    stack.settle(&operator).await?;
    assert_eq!(spell(&reader.poll(), claims), asserting(&[]));
    let handle = repo.branch("main").open().perform(&operator).await?;
    let other = handle.stack().perform(&operator).await?;
    let doc = entity("doc:1");
    other
        .assert(title_at(&doc, "other", &notes()))
        .perform(&operator)
        .await?;
    assert_ne!(branch.revision(), handle.revision(), "not yet seen");
    branch.refresh(&operator).await?;
    assert_eq!(branch.revision(), handle.revision(), "refreshed");
    observe_foreign_move(&stack, &mut reader, &operator).await
}

/// Case 2d: once the embedder refreshed the handle, the first poll it
/// schedules delivers the row the other handle's stack wrote, and a
/// direct read finds it before any dispatch.
#[dialog_common::test]
async fn q2_a_durable_layer_moved_through_another_handle() -> Result<()> {
    assert_eq!(
        moved_through_another_handle().await?,
        foreign_expected(),
        "{FOREIGN_FIELDS}"
    );
    Ok(())
}

/// Case 3: the selection moves while a subscription naming no layer is
/// live. A write naming no layer follows the selection; the read set of
/// a layer-less read does not.
#[dialog_common::test]
async fn q3_a_layerless_read_reads_every_layer_whatever_is_selected() -> Result<()> {
    let (operator, _repo, branch) =
        primary(&[(a(), LayerType::Session), (b(), LayerType::Session)], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let (one, two, three) = (entity("doc:1"), entity("doc:2"), entity("doc:3"));
    let mut reader = stack.subscribe(titles(None));
    let mut in_a = stack.subscribe(titles_in(&a()));
    stack.settle(&operator).await?;
    reader.poll();
    in_a.poll();

    stack.select(Some(a())).perform(&operator).await?;
    stack.settle(&operator).await?;
    assert!(reader.poll().is_empty(), "selecting changes no row read");
    stack.assert(title(&one, "x")).perform(&operator).await?;
    stack.settle(&operator).await?;
    assert_eq!(
        spell(&reader.poll(), claims),
        asserting(&[row(&one, "x")]),
        "written into a, read"
    );
    assert_eq!(spell(&in_a.poll(), claims), asserting(&[row(&one, "x")]));

    stack.select(Some(b())).perform(&operator).await?;
    stack.settle(&operator).await?;
    assert!(
        reader.poll().is_empty(),
        "a's row is still read with b selected"
    );
    stack.assert(title(&two, "y")).perform(&operator).await?;
    stack.select(None).perform(&operator).await?;
    stack.assert(title(&three, "z")).perform(&operator).await?;
    stack.settle(&operator).await?;
    let mut both = vec![row(&two, "y"), row(&three, "z")];
    both.sort();
    assert_eq!(
        spell(&reader.poll(), claims),
        asserting(&both),
        "b's and the primary's"
    );
    assert!(in_a.poll().is_empty(), "neither landed in a");
    assert_eq!(
        fresh_claims(&stack, &operator, titles_in(&b())).await?,
        vec![row(&two, "y")]
    );
    assert_eq!(
        fresh_claims(&stack, &operator, titles_in(&crate::memory_layer())).await?,
        vec![row(&three, "z")]
    );
    let mut every = vec![row(&one, "x"), row(&two, "y"), row(&three, "z")];
    every.sort();
    assert_eq!(claims(&reader.results()), every);
    Ok(())
}

/// Case 4a: the declaration that makes `session:a` a layer is retracted
/// from the primary while subscriptions are live. The stack holds the
/// layer no more: its row is retracted from a subscription naming no
/// layer and from one naming it, a write into it is refused with
/// `UnboundLayer` and lands nowhere, and a stack opened afresh does not
/// hold it either.
#[dialog_common::test]
async fn q4_a_layer_declaration_retracted_while_live() -> Result<()> {
    let (operator, _repo, branch) = primary(&[(a(), LayerType::Session)], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let (one, two) = (entity("doc:1"), entity("doc:2"));
    stack
        .assert(title_at(&one, "x", &a()))
        .perform(&operator)
        .await?;
    let mut reader = stack.subscribe(titles(None));
    let mut in_a = stack.subscribe(titles_in(&a()));
    stack.settle(&operator).await?;
    assert_eq!(spell(&reader.poll(), claims), asserting(&[row(&one, "x")]));
    assert_eq!(spell(&in_a.poll(), claims), asserting(&[row(&one, "x")]));

    stack
        .assert(Changes::new())
        .retract(LayerDeclaration::new(a(), LayerType::Session))
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    let on_retraction = (spell(&reader.poll(), claims), spell(&in_a.poll(), claims));
    let held = stack.layers().contains(&a());
    let head = stack.primary().revision();
    let write = stack
        .assert(title_at(&two, "y", &a()))
        .perform(&operator)
        .await;
    let refused =
        matches!(&write, Err(CommitError::UnboundLayer { layer, .. }) if *layer == a().to_string());
    assert_eq!(
        stack.primary().revision(),
        head,
        "the refused write committed nothing"
    );
    stack.settle(&operator).await?;
    let after_write = (spell(&reader.poll(), claims), spell(&in_a.poll(), claims));
    let named = fresh_claims(&stack, &operator, titles_in(&a())).await?;
    let reopened = branch.stack().perform(&operator).await?;
    let reopened_holds = reopened.layers().contains(&a());
    let retracted = retracting(&[row(&one, "x")]);
    assert_eq!(
        (
            on_retraction,
            held,
            refused,
            after_write,
            named,
            reopened_holds
        ),
        (
            (retracted.clone(), retracted),
            false,
            true,
            (Vec::new(), Vec::new()),
            Vec::new(),
            false
        ),
        "(delivered on retraction: no layer, in a; stack still holds a, write refused with UnboundLayer, delivered after, a read naming a, reopened stack holds a); write: {:?}",
        write.err()
    );
    Ok(())
}

/// Case 4c: a declaration replaced while subscriptions are live. The
/// primary declares `mail:a` a session layer; the stack declares it a
/// channel, which outranks the primary. The session layer is dropped,
/// its row retracted from every subscription, and the name stands for a
/// channel from then on.
#[dialog_common::test]
async fn q4_a_layer_declaration_replaced_while_live() -> Result<()> {
    let mail = entity("mail:a");
    let (operator, _repo, branch) = primary(&[(mail.clone(), LayerType::Session)], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let doc = entity("doc:1");
    stack
        .assert(title_at(&doc, "x", &mail))
        .perform(&operator)
        .await?;
    let mut reader = stack.subscribe(titles(None));
    let mut named = stack.subscribe(titles_in(&mail));
    stack.settle(&operator).await?;
    assert_eq!(spell(&reader.poll(), claims), asserting(&[row(&doc, "x")]));
    assert_eq!(spell(&named.poll(), claims), asserting(&[row(&doc, "x")]));

    stack.declare(LayerDeclaration::new(mail.clone(), LayerType::Channel));
    assert!(stack.poll_scheduled(), "the replacement schedules a poll");
    stack.settle(&operator).await?;
    let retracted = retracting(&[row(&doc, "x")]);
    assert_eq!(spell(&reader.poll(), claims), retracted, "no layer");
    assert_eq!(spell(&named.poll(), claims), retracted, "naming it");
    let kind = stack.layer(&mail).map(|layer| layer.channel().is_some());
    assert_eq!(kind, Some(true), "the name stands for a channel");
    // A write into it now lives one tick, as a channel's does.
    stack
        .assert(title_at(&doc, "sent", &mail))
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    assert!(reader.poll().iter().all(|delta| delta.asserted.is_empty()));
    assert!(
        fresh_claims(&stack, &operator, titles_in(&mail))
            .await?
            .is_empty()
    );
    Ok(())
}

/// What case 4b observes: what the subscription is delivered, a fresh
/// read, a fresh read on a reopened stack, and whether the two rules
/// share an entity.
type PremiseMove = (Spelled, Vec<String>, Vec<String>, bool);

/// Case 4b: the rule a concept subscription reads moves the layer its
/// premise is placed on, from `session:a` to `session:b`, in one
/// dispatch.
async fn premise_moves_to_another_layer() -> Result<PremiseMove> {
    let on_a = placed_rule(&a())?;
    let on_b = placed_rule(&b())?;
    let (operator, _repo, branch) = primary(
        &[(a(), LayerType::Session), (b(), LayerType::Session)],
        from_ref(&on_a),
    )
    .await?;
    let stack = branch.stack().perform(&operator).await?;
    let doc = entity("doc:1");
    stack
        .assert(title_at(&doc, "A", &a()))
        .assert(title_at(&doc, "B", &b()))
        .perform(&operator)
        .await?;
    let mut reader = stack.subscribe(shown_query());
    stack.settle(&operator).await?;
    assert_eq!(
        spell(&reader.poll(), concepts),
        asserting(&[row(&doc, "A")])
    );
    stack
        .assert(&on_b)
        .retract(&on_a)
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    let delivered = spell(&reader.poll(), concepts);
    let fresh = fresh_shown(&stack, &operator).await?;
    let reopened = stack.primary().stack().perform(&operator).await?;
    reopened
        .assert(title_at(&doc, "A", &a()))
        .assert(title_at(&doc, "B", &b()))
        .perform(&operator)
        .await?;
    let reopened_fresh = fresh_shown(&reopened, &operator).await?;
    Ok((delivered, fresh, reopened_fresh, on_a.this() == on_b.this()))
}

/// What the tuple of case 4b holds, in order.
const PREMISE_MOVE_FIELDS: &str =
    "(delivered, fresh read, fresh read on a reopened stack, the two rules share an entity)";

/// Case 4b, pinning a known fault: a rule's identity leaves out the
/// layer its premise reads (`AttributeDescriptor::reference` and
/// `field_reference` in `dialog-query`), so the rule placed on b is the
/// entity of the rule placed on a, and asserting it while retracting
/// the other in one dispatch retracts the one rule: the concept loses
/// its row, read fresh or on a reopened stack. The right behaviour is
/// [`q4_a_rule_whose_premise_moves_to_another_layer`]'s, which pull
/// request 974 (`fix/rule-layer-identity`) gives.
#[dialog_common::test]
async fn q4_known_fault_a_rule_whose_premise_moves_to_another_layer_is_retracted() -> Result<()> {
    let doc = entity("doc:1");
    assert_eq!(
        premise_moves_to_another_layer().await?,
        (retracting(&[row(&doc, "A")]), Vec::new(), Vec::new(), true),
        "{PREMISE_MOVE_FIELDS}"
    );
    Ok(())
}

/// Case 4b, the right behaviour: the rule placed on b replaces the one
/// placed on a, and the concept's row moves from a's title to b's.
#[dialog_common::test]
#[ignore = "known fault: a rule's identity leaves out the layer its premise reads, so rules differing only in that layer are one rule; fixed by pull request 974 (fix/rule-layer-identity)"]
async fn q4_a_rule_whose_premise_moves_to_another_layer() -> Result<()> {
    let doc = entity("doc:1");
    assert_eq!(
        premise_moves_to_another_layer().await?,
        (
            moving(&[row(&doc, "B")], &[row(&doc, "A")]),
            vec![row(&doc, "B")],
            vec![row(&doc, "B")],
            false
        ),
        "{PREMISE_MOVE_FIELDS}"
    );
    Ok(())
}

/// Where a layer is declared after a stack opened on the primary.
#[derive(Clone, Copy, Debug)]
enum Declarer {
    /// The stack itself, with `Stack::declare`.
    Stack,
    /// A dispatch through the stack, committing the declaration to the
    /// primary.
    Dispatch,
    /// The embedder, into the primary's session store.
    Overlay,
    /// A commit through another handle of the primary, which the
    /// embedder refreshes the stack's handle to.
    Handle,
    /// Another replica, whose commit a sync of the stack pulls.
    Pull,
}

/// Declare `declaration` as `declarer` does, after `stack` opened on
/// `branch`.
async fn declare(
    declarer: Declarer,
    declaration: LayerDeclaration,
    stack: &Stack,
    repo: &crate::Repository<dialog_credentials::Credential>,
    branch: &Branch,
    upstream: Option<&Branch>,
    operator: &Operator,
) -> Result<()> {
    match declarer {
        Declarer::Stack => {
            stack.declare(declaration);
        }
        Declarer::Dispatch => {
            stack.assert(declaration).perform(operator).await?;
        }
        Declarer::Overlay => {
            branch.overlay().assert(declaration)?;
            stack.schedule_poll();
        }
        Declarer::Handle => {
            let handle = repo.branch("main").open().perform(operator).await?;
            handle
                .transaction()
                .assert(declaration)
                .commit()
                .publish()
                .perform(operator)
                .await?;
            branch.refresh(operator).await?;
            stack.schedule_poll();
        }
        Declarer::Pull => {
            let upstream = upstream.expect("an upstream");
            let replica = repo.branch("replica").open().perform(operator).await?;
            replica.set_upstream(upstream).perform(operator).await?;
            let other = replica.stack().perform(operator).await?;
            other
                .sync(crate::Download::QueriedRanges)
                .perform(operator)
                .await?;
            other.assert(declaration).perform(operator).await?;
            other
                .sync(crate::Download::QueriedRanges)
                .perform(operator)
                .await?;
            stack
                .sync(crate::Download::QueriedRanges)
                .perform(operator)
                .await?;
        }
    }
    Ok(())
}

/// What a subscription over a stack sees of a layer `late`, of `kind`,
/// declared by `declarer` after the stack opened: before the
/// declaration a write into it is refused with `UnboundLayer` and lands
/// nowhere, and a subscription naming it, one naming no layer and one
/// reading it through a variable each read nothing; once it is declared,
/// a write into it succeeds and reaches each of them.
async fn declared_late(declarer: Declarer, late: Entity, kind: LayerType) -> Result<()> {
    let (operator, repo, branch) = primary(&[], &[]).await?;
    let upstream = match declarer {
        Declarer::Pull => {
            let upstream = repo.branch("upstream").open().perform(&operator).await?;
            branch.set_upstream(&upstream).perform(&operator).await?;
            branch.push().perform(&operator).await?;
            Some(upstream)
        }
        _ => None,
    };
    let stack = branch.stack().perform(&operator).await?;
    let doc = entity("doc:1");
    let mut named = stack.subscribe(titles_in(&late));
    let mut none = stack.subscribe(titles(None));
    let mut variable = stack.subscribe(titles(Some(Term::var("where"))));
    stack.settle(&operator).await?;
    assert_eq!(spell(&named.poll(), claims), asserting(&[]));
    assert_eq!(spell(&none.poll(), claims), asserting(&[]));
    assert_eq!(spell(&variable.poll(), claims), asserting(&[]));

    // Before the declaration the name stands for no layer: the write is
    // refused, and nothing is written anywhere.
    let head = stack.primary().revision();
    let refused = stack
        .assert(title_at(&doc, "late", &late))
        .perform(&operator)
        .await;
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { layer, .. }) if *layer == late.to_string()),
        "refused with UnboundLayer: {refused:?}"
    );
    assert_eq!(stack.primary().revision(), head, "nothing committed");
    assert!(!stack.layers().contains(&late), "not held");
    assert!(
        fresh_claims(&stack, &operator, titles(None))
            .await?
            .is_empty()
    );
    stack.schedule_poll();
    stack.settle(&operator).await?;
    assert!(named.poll().is_empty(), "nothing delivered naming it");
    assert!(none.poll().is_empty(), "nothing delivered naming no layer");

    Box::pin(declare(
        declarer,
        LayerDeclaration::new(late.clone(), kind),
        &stack,
        &repo,
        &branch,
        upstream.as_ref(),
        &operator,
    ))
    .await?;
    stack.settle(&operator).await?;
    assert!(
        stack.layers().contains(&late),
        "{declarer:?}: held once declared"
    );
    for (name, reader) in [("named", &mut named), ("none", &mut none)] {
        reader.poll();
        assert!(
            reader.results().is_empty(),
            "{declarer:?}: {name} reads nothing yet"
        );
    }
    variable.poll();

    stack
        .assert(title_at(&doc, "late", &late))
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    let written = asserting(&[row(&doc, "late")]);
    assert_eq!(
        spell(&named.poll(), claims),
        written,
        "{declarer:?}: naming it"
    );
    assert_eq!(
        spell(&none.poll(), claims),
        written,
        "{declarer:?}: naming no layer"
    );
    assert_eq!(
        spell(&variable.poll(), claims),
        written,
        "{declarer:?}: through a variable"
    );
    assert_eq!(
        fresh_claims(&stack, &operator, titles_in(&late)).await?,
        vec![row(&doc, "late")],
        "{declarer:?}: a read naming it"
    );
    // The resolution moves no more: the next write into the layer is
    // maintained, not evaluated afresh.
    let recomputes = named.recomputes();
    stack
        .assert(title_at(&entity("doc:2"), "next", &late))
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    assert_eq!(
        spell(&named.poll(), claims),
        asserting(&[row(&entity("doc:2"), "next")])
    );
    // A write into a durable layer moves its pointer, which decided the
    // read, so it evaluates afresh whether or not the layer was declared
    // late (maintaining a moved durable layer incrementally is not done).
    if kind == LayerType::Session {
        assert_eq!(named.recomputes(), recomputes, "{declarer:?}: maintained");
    }
    Ok(())
}

fn late_session() -> Entity {
    entity("session:late")
}

/// Case 5a: a session layer declared with `Stack::declare` after the
/// stack opened is built at once.
#[dialog_common::test]
async fn q5_a_session_layer_declared_on_a_live_stack() -> Result<()> {
    declared_late(Declarer::Stack, late_session(), LayerType::Session).await
}

/// Case 5b: a session layer declared by a dispatch asserting its
/// `dialog.layer/type` row after the stack opened is built once the
/// dispatch has published.
#[dialog_common::test]
async fn q5_a_session_layer_declared_by_a_dispatch_on_a_live_stack() -> Result<()> {
    declared_late(Declarer::Dispatch, late_session(), LayerType::Session).await
}

/// A session layer declared in the primary's session store after the
/// stack opened is built at the stack's next read.
#[dialog_common::test]
async fn q5_a_session_layer_declared_in_the_session_store_on_a_live_stack() -> Result<()> {
    declared_late(Declarer::Overlay, late_session(), LayerType::Session).await
}

/// A session layer another handle of the primary declares is built
/// once the stack's handle is refreshed and the stack next reads.
#[dialog_common::test]
async fn q5_a_session_layer_declared_through_another_handle() -> Result<()> {
    declared_late(Declarer::Handle, late_session(), LayerType::Session).await
}

/// A session layer another replica declares is built once a sync of
/// the stack pulls the declaration.
#[dialog_common::test]
async fn q5_a_session_layer_declared_by_a_pull() -> Result<()> {
    declared_late(Declarer::Pull, late_session(), LayerType::Session).await
}

/// A durable layer declared with `Stack::declare` after the stack
/// opened is built at once, and read where the primary points it.
#[dialog_common::test]
async fn q5_a_durable_layer_declared_on_a_live_stack() -> Result<()> {
    declared_late(Declarer::Stack, entity("memory:late"), LayerType::Branch).await
}

/// A durable layer declared by a dispatch after the stack opened.
#[dialog_common::test]
async fn q5_a_durable_layer_declared_by_a_dispatch_on_a_live_stack() -> Result<()> {
    declared_late(Declarer::Dispatch, entity("memory:late"), LayerType::Branch).await
}

/// A durable layer another replica declares, pulled by a sync.
#[dialog_common::test]
async fn q5_a_durable_layer_declared_by_a_pull() -> Result<()> {
    declared_late(Declarer::Pull, entity("memory:late"), LayerType::Branch).await
}

/// A channel declared with `Stack::declare` after the stack opened is
/// built at once: a write into it, refused before, lands on its outside
/// end, and no subscription reads it after its tick.
#[dialog_common::test]
async fn q5_a_channel_declared_on_a_live_stack() -> Result<()> {
    let (operator, _repo, branch) = primary(&[], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let mailbox = entity("mail:late");
    let doc = entity("doc:1");
    let refused = stack
        .assert(title_at(&doc, "early", &mailbox))
        .perform(&operator)
        .await;
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { layer, .. }) if *layer == mailbox.to_string()),
        "refused with UnboundLayer: {refused:?}"
    );
    let mut none = stack.subscribe(titles(None));
    stack.settle(&operator).await?;
    none.poll();

    stack.declare(LayerDeclaration::new(mailbox.clone(), LayerType::Channel));
    assert!(
        stack
            .layer(&mailbox)
            .is_some_and(|layer| layer.channel().is_some()),
        "a channel"
    );
    let mut arrivals = stack.arrivals_rows(&mailbox).expect("its outside end");
    stack
        .assert(title_at(&doc, "sent", &mailbox))
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    assert!(
        none.poll().iter().all(|delta| delta.asserted.is_empty()),
        "a channel's row lives one tick"
    );
    let landed: Vec<String> = arrivals
        .rows()
        .into_iter()
        .map(|fact| format!("{} {:?}", fact.of, fact.is))
        .collect();
    assert_eq!(landed, vec![row(&doc, "sent")], "landed on its outside end");
    Ok(())
}

/// Case 5c: a channel created with `Stack::channel` after subscriptions
/// exist (the subscription sizes its memory sequences when created).
#[dialog_common::test]
async fn q5_a_channel_created_after_a_subscription() -> Result<()> {
    let (operator, _repo, branch) = primary(&[(a(), LayerType::Session)], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let types = || {
        AttributeQuery::from(
            Term::<QueryRelation>::from(QueryRelation::from(
                "dialog.layer/type"
                    .parse::<dialog_corpus::Relation>()
                    .unwrap(),
            ))
            .of(Term::<Entity>::var("e"))
            .is(Term::<Entity>::var("v")),
        )
        .with_layer(Term::var("where"))
    };
    let mut kinds = stack.subscribe(types());
    let mut none = stack.subscribe(titles(None));
    stack.settle(&operator).await?;
    kinds.poll();
    none.poll();

    let mailbox = entity("mail:box");
    stack.channel(&mailbox)?;
    assert!(
        stack.poll_scheduled(),
        "creating a channel schedules a poll"
    );
    stack.settle(&operator).await?;
    assert_eq!(
        spell(&kinds.poll(), claims),
        asserting(&["mail:box Entity(channel:)".to_string()])
    );
    let doc = entity("doc:1");
    stack
        .assert(title_at(&doc, "sent", &mailbox))
        .assert(title_at(&doc, "kept", &a()))
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    assert_eq!(
        spell(&none.poll(), claims),
        asserting(&[row(&doc, "kept")]),
        "the channel's row lived one tick; the memory layer's is read"
    );
    Ok(())
}

/// `doc/copy(e) in <to> := t :- doc/title(e) = t`: an inductive rule
/// copying every title written, wherever, into `to`.
fn copy_into(to: &Entity) -> Result<dialog_query::InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": {
            "with": { "copy": { "the": "doc/copy", "as": "Text", "in": to.to_string() } }
        },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "Text" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "copy" } }
            }
        }]
    }))?)
}

/// `doc/seen(e) := t :- doc/copy(e) = t in <from>`: an inductive rule
/// marking, in the primary, every copy written into `from`.
fn seen_in(from: &Entity) -> Result<dialog_query::InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "seen": { "the": "doc/seen", "as": "Text" } } },
        "when": [{
            "assert": { "with": { "copy": {
                "the": "doc/copy", "as": "Text", "in": from.to_string()
            } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "copy": { "?": { "name": "seen" } }
            }
        }]
    }))?)
}

/// `view/shown(e) := t :- doc/copy(e) = t in <from>`: a deductive rule
/// reading the copies in `from`.
fn copied_rule(from: &Entity) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "shown": { "the": "view/shown", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "copy": {
                "the": "doc/copy", "as": "text:", "in": from.to_string()
            } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "copy": { "?": { "name": "shown" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// `the` of every entity, read in `layer` (none: no layer named).
fn rows_of(the: &str, layer: Option<&Entity>) -> AttributeQuery {
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from(
            the.parse::<dialog_corpus::Relation>().unwrap(),
        ))
        .of(Term::<Entity>::var("e"))
        .is(Term::<String>::var("t")),
    );
    match layer {
        Some(layer) => {
            query.with_layer(Term::Constant(dialog_corpus::Value::Entity(layer.clone())))
        }
        None => query,
    }
}

/// Case 8: rules over a layer `late`, of `kind`, that does not exist
/// when they run. An inductive rule whose head names it does not fire:
/// a dispatch whose write it would have copied there commits the write,
/// and is neither refused nor writes the copy anywhere. An inductive
/// rule and a deductive rule reading it find nothing. Once it is
/// declared on the live stack, the same rules fire on the next write
/// and the same subscriptions deliver, none of them subscribed again.
async fn rules_over_a_missing_layer(late: Entity, kind: LayerType) -> Result<()> {
    let (operator, _repo, branch) = primary(&[], &[copied_rule(&late)?]).await?;
    branch
        .transaction()
        .assert(copy_into(&late)?)
        .assert(seen_in(&late)?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;
    let mut copies = stack.subscribe(rows_of("doc/copy", Some(&late)));
    let mut seen = stack.subscribe(rows_of("doc/seen", None));
    let mut shown = stack.subscribe(shown_query());
    stack.settle(&operator).await?;
    assert_eq!(spell(&copies.poll(), claims), asserting(&[]));
    assert_eq!(spell(&seen.poll(), claims), asserting(&[]));
    assert_eq!(spell(&shown.poll(), concepts), asserting(&[]));

    // The rule copying the title names a layer that does not exist: the
    // title commits, and the copy lands nowhere.
    let early = entity("doc:1");
    let head = stack.primary().revision();
    stack
        .assert(title(&early, "early"))
        .perform(&operator)
        .await?;
    assert_ne!(stack.primary().revision(), head, "the write committed");
    assert!(!stack.layers().contains(&late), "{kind:?}: not held");
    assert_eq!(
        fresh_claims(&stack, &operator, titles(None)).await?,
        vec![row(&early, "early")],
        "{kind:?}: the unrelated write landed"
    );
    assert!(
        fresh_claims(&stack, &operator, rows_of("doc/copy", None))
            .await?
            .is_empty(),
        "{kind:?}: no copy anywhere"
    );
    assert!(
        fresh_claims(&stack, &operator, rows_of("doc/seen", None))
            .await?
            .is_empty(),
        "{kind:?}: the rule reading the layer did not fire"
    );
    assert!(fresh_shown(&stack, &operator).await?.is_empty());
    stack.settle(&operator).await?;
    assert!(copies.poll().is_empty(), "{kind:?}: no copy delivered");
    assert!(seen.poll().is_empty(), "{kind:?}: nothing seen delivered");
    assert!(shown.poll().is_empty(), "{kind:?}: nothing shown delivered");

    stack.declare(LayerDeclaration::new(late.clone(), kind));
    stack.settle(&operator).await?;
    assert!(stack.layers().contains(&late), "{kind:?}: held");
    for (name, reader) in [("copies", &mut copies), ("seen", &mut seen)] {
        reader.poll();
        assert!(
            reader.results().is_empty(),
            "{kind:?}: {name} reads nothing yet"
        );
    }
    shown.poll();
    assert!(shown.results().is_empty(), "{kind:?}: nothing shown yet");

    let late_doc = entity("doc:2");
    stack
        .assert(title(&late_doc, "late"))
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    let copied = asserting(&[row(&late_doc, "late")]);
    assert_eq!(
        spell(&copies.poll(), claims),
        copied,
        "{kind:?}: the copy delivered"
    );
    assert_eq!(
        spell(&seen.poll(), claims),
        copied,
        "{kind:?}: the rule reading the layer fired"
    );
    assert_eq!(
        spell(&shown.poll(), concepts),
        copied,
        "{kind:?}: the deductive rule reads it"
    );
    assert_eq!(
        fresh_claims(&stack, &operator, rows_of("doc/copy", Some(&late))).await?,
        vec![row(&late_doc, "late")],
        "{kind:?}: a read naming it"
    );
    Ok(())
}

#[dialog_common::test]
async fn q8_rules_over_a_session_layer_that_does_not_exist() -> Result<()> {
    rules_over_a_missing_layer(late_session(), LayerType::Session).await
}

#[dialog_common::test]
async fn q8_rules_over_a_durable_layer_that_does_not_exist() -> Result<()> {
    rules_over_a_missing_layer(entity("memory:late"), LayerType::Branch).await
}

/// Case 8, a channel: an inductive rule whose head names a channel the
/// stack has not opened does not fire, and the dispatch commits; once
/// the channel is opened, the same rule's head lands on its outside end.
#[dialog_common::test]
async fn q8_a_rule_into_a_channel_not_yet_opened() -> Result<()> {
    let mailbox = entity("mail:late");
    let (operator, _repo, branch) = primary(&[], &[]).await?;
    branch
        .transaction()
        .assert(copy_into(&mailbox)?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;

    let early = entity("doc:1");
    let head = stack.primary().revision();
    stack
        .assert(title(&early, "early"))
        .perform(&operator)
        .await?;
    assert_ne!(stack.primary().revision(), head, "the write committed");
    assert!(
        fresh_claims(&stack, &operator, rows_of("doc/copy", None))
            .await?
            .is_empty(),
        "no copy anywhere"
    );

    stack.channel(&mailbox)?;
    let mut arrivals = stack.arrivals_rows(&mailbox).expect("its outside end");
    let late = entity("doc:2");
    stack
        .assert(title(&late, "late"))
        .perform(&operator)
        .await?;
    let landed: Vec<String> = arrivals
        .rows()
        .into_iter()
        .map(|fact| format!("{} {:?}", fact.of, fact.is))
        .collect();
    assert_eq!(
        landed,
        vec![row(&late, "late")],
        "landed on its outside end"
    );
    Ok(())
}

/// Where the `cfg/layer` row lives in a case 6 run.
#[derive(Clone, Copy)]
enum Binding {
    Primary,
    Session,
}

impl Binding {
    fn at(self) -> Option<Entity> {
        match self {
            Binding::Primary => None,
            Binding::Session => Some(session_layer()),
        }
    }
}

/// Case 6: `view/shown(e) := t :- cfg/layer(e) = ?l, doc/title(e) = t
/// in ?l`, `doc:1` titled "A" in `session:a` and "B" in `session:b`, its
/// `cfg/layer` row in `binding`. The row is switched from a to b, then
/// back, each switch alone or, with `with_title`, in the same dispatch
/// as a title write into the layer switched to. With `last`, the row is
/// single-valued under `last` and switched by asserting the new value
/// alone; otherwise by retracting the old and asserting the new.
async fn switch(place: Binding, with_title: bool, last: bool) -> Result<()> {
    let (operator, _repo, branch) = primary(
        &[(a(), LayerType::Session), (b(), LayerType::Session)],
        &[shown_rule(last)?],
    )
    .await?;
    let stack = branch.stack().perform(&operator).await?;
    let doc = entity("doc:1");
    let at = place.at();
    let set = |from: &Entity, to: &Entity| {
        let mut changes = if last {
            active(&doc, to, at.as_ref())
        } else {
            binding_changes(&doc, from, to, at.as_ref())
        };
        if with_title {
            let mut title = Changes::new();
            title_at(&doc, &format!("{}2", label(to)), to).assert(&mut title);
            changes.merge(title);
        }
        changes
    };
    let first = if last {
        active(&doc, &a(), at.as_ref())
    } else {
        binding(&doc, &a(), at.as_ref())
    };
    stack
        .assert(title_at(&doc, "A", &a()))
        .assert(title_at(&doc, "B", &b()))
        .assert(first)
        .perform(&operator)
        .await?;
    let mut reader = stack.subscribe(shown_query());
    stack.settle(&operator).await?;
    assert_eq!(
        spell(&reader.poll(), concepts),
        asserting(&[row(&doc, "A")]),
        "initial"
    );

    stack.assert(set(&a(), &b())).perform(&operator).await?;
    stack.settle(&operator).await?;
    // What the layer switched to holds, as a read naming it finds it.
    let now_b = fresh_claims(&stack, &operator, titles_in(&b())).await?;
    let fresh_b = fresh_shown(&stack, &operator).await?;
    let to_b = (
        spell(&reader.poll(), concepts),
        concepts(&reader.results()),
        fresh_b.clone(),
    );

    stack.assert(set(&b(), &a())).perform(&operator).await?;
    stack.settle(&operator).await?;
    let now_a = fresh_claims(&stack, &operator, titles_in(&a())).await?;
    let fresh_a = fresh_shown(&stack, &operator).await?;
    let to_a = (
        spell(&reader.poll(), concepts),
        concepts(&reader.results()),
        fresh_a.clone(),
    );
    assert_eq!(
        (to_b, to_a),
        (
            (
                moving(&fresh_b, &[row(&doc, "A")]),
                fresh_b.clone(),
                fresh_b.clone()
            ),
            (moving(&fresh_a, &fresh_b), fresh_a.clone(), fresh_a.clone()),
        ),
        "((delivered, kept results, fresh read) switching to b, then back to a); \
         b held {now_b:?}, a held {now_a:?}; a fresh read of the rule gave {fresh_b:?} then {fresh_a:?}"
    );
    Ok(())
}

fn label(layer: &Entity) -> &'static str {
    if *layer == a() { "A" } else { "B" }
}

fn binding_changes(doc: &Entity, from: &Entity, to: &Entity, at: Option<&Entity>) -> Changes {
    let mut changes = unbinding(doc, from, at);
    changes.merge(binding(doc, to, at));
    changes
}

#[dialog_common::test]
async fn q6_switch_a_primary_binding_alone() -> Result<()> {
    switch(Binding::Primary, false, false).await
}

#[dialog_common::test]
async fn q6_switch_a_primary_binding_with_a_title_write() -> Result<()> {
    switch(Binding::Primary, true, false).await
}

#[dialog_common::test]
async fn q6_switch_a_session_binding_alone() -> Result<()> {
    switch(Binding::Session, false, false).await
}

#[dialog_common::test]
async fn q6_switch_a_session_binding_with_a_title_write() -> Result<()> {
    switch(Binding::Session, true, false).await
}

#[dialog_common::test]
async fn q6_switch_a_last_primary_binding_alone() -> Result<()> {
    switch(Binding::Primary, false, true).await
}

#[dialog_common::test]
async fn q6_switch_a_last_session_binding_alone() -> Result<()> {
    switch(Binding::Session, false, true).await
}

/// `view/shown(e) := t :- dialog.session/layer(s) = ?l, doc/title(e) = t
/// in ?l`: the titles of the layer `Stack::select` selected, read through
/// the selection row itself. With `last`, the selection is read
/// single-valued under `last`.
fn selected_rule(last: bool) -> Result<DeductiveRule> {
    let mut layer = serde_json::json!({ "the": "dialog.session/layer", "as": "entity:" });
    if last {
        layer["pick"] = serde_json::json!("last");
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "shown": { "the": "view/shown", "as": "text:" } } },
        "when": [
            {
                "assert": { "with": { "layer": layer } },
                "where": {
                    "this": { "?": { "name": "s" } },
                    "layer": { "?": { "name": "l" } }
                }
            },
            {
                "assert": { "with": { "title": {
                    "the": "doc/title", "as": "text:", "in": { "?": { "name": "at" } }
                } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "shown" } },
                    "at": { "?": { "name": "l" } }
                }
            }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// What a reader of the selected layer's titles is delivered as the
/// selection moves a, b, none: `(delivered, fresh read)` after each.
type Moves = Vec<(Spelled, Vec<String>)>;

/// The expected [`Moves`] of case 7.
fn selection_moves() -> Moves {
    let (one, two) = (entity("doc:1"), entity("doc:2"));
    vec![
        (asserting(&[row(&one, "A")]), vec![row(&one, "A")]),
        (
            moving(&[row(&two, "B")], &[row(&one, "A")]),
            vec![row(&two, "B")],
        ),
        (retracting(&[row(&two, "B")]), Vec::new()),
    ]
}

/// A stack with `doc:1` titled "A" in `session:a` and `doc:2` "B" in
/// `session:b`, the primary holding `rules`.
async fn selection_stack(rules: &[DeductiveRule]) -> Result<(Operator, Stack)> {
    let (operator, _repo, branch) = primary(
        &[(a(), LayerType::Session), (b(), LayerType::Session)],
        rules,
    )
    .await?;
    let stack = branch.stack().perform(&operator).await?;
    stack
        .assert(title_at(&entity("doc:1"), "A", &a()))
        .assert(title_at(&entity("doc:2"), "B", &b()))
        .perform(&operator)
        .await?;
    Ok((operator, stack))
}

/// Case 7, stored: the selection rule committed in the primary, read
/// by a shared subscription as the selection moves a, b, none.
async fn follow_the_selection(last: bool) -> Result<()> {
    let (operator, stack) = selection_stack(&[selected_rule(last)?]).await?;
    let mut reader = stack.subscribe(shown_query());
    stack.settle(&operator).await?;
    assert_eq!(spell(&reader.poll(), concepts), asserting(&[]), "initial");
    let mut moves = Vec::new();
    for layer in [Some(a()), Some(b()), None] {
        stack.select(layer).perform(&operator).await?;
        stack.settle(&operator).await?;
        moves.push((
            spell(&reader.poll(), concepts),
            fresh_shown(&stack, &operator).await?,
        ));
    }
    assert_eq!(
        moves,
        selection_moves(),
        "(delivered, fresh read) after select a, b, none; recomputes {}, maintenances {}",
        reader.recomputes(),
        reader.maintenances()
    );
    Ok(())
}

#[dialog_common::test]
async fn q7_a_stored_rule_follows_the_selection_row() -> Result<()> {
    follow_the_selection(false).await
}

#[dialog_common::test]
async fn q7_a_stored_rule_follows_the_selection_row_under_last() -> Result<()> {
    follow_the_selection(true).await
}

/// Case 7, laid: the same body laid over an unshared subscription
/// (`Subscription::with`), committed nowhere, polled after each move.
#[dialog_common::test]
async fn q7_a_laid_rule_follows_the_selection_row() -> Result<()> {
    let (operator, stack) = selection_stack(&[]).await?;
    let mut subscription = stack
        .subscription(shown_query())
        .with(selected_rule(false)?);
    let initial = subscription.poll(&operator).await?.expect("initial");
    assert_eq!(concepts(&initial.asserted), Vec::<String>::new());
    let mut moves = Vec::new();
    for layer in [Some(a()), Some(b()), None] {
        stack.select(layer).perform(&operator).await?;
        let delta = subscription.poll(&operator).await?;
        let delivered = delta
            .map(|delta| vec![(concepts(&delta.asserted), concepts(&delta.retracted))])
            .unwrap_or_default();
        moves.push((delivered, concepts(subscription.results())));
    }
    assert_eq!(
        moves,
        selection_moves(),
        "(delivered, kept results) after select a, b, none; recomputes {}, maintenances {}",
        subscription.recomputes(),
        subscription.maintenances()
    );
    Ok(())
}

/// Case 4c: two rules deducing one concept whose bodies differ only in
/// the layer their premise names: whether they share an entity, whether
/// they store one body, and what the one placed on b, committed alone,
/// reads.
async fn rules_differing_only_in_their_premise_layer() -> Result<(bool, bool, Vec<String>)> {
    let on_a = placed_rule(&a())?;
    let on_b = placed_rule(&b())?;
    let (operator, _repo, branch) = primary(
        &[(a(), LayerType::Session), (b(), LayerType::Session)],
        from_ref(&on_b),
    )
    .await?;
    let stack = branch.stack().perform(&operator).await?;
    let doc = entity("doc:1");
    stack
        .assert(title_at(&doc, "A", &a()))
        .assert(title_at(&doc, "B", &b()))
        .perform(&operator)
        .await?;
    Ok((
        on_a.this() == on_b.this(),
        on_a.encode() == on_b.encode(),
        fresh_shown(&stack, &operator).await?,
    ))
}

/// Case 4c, pinning a known fault: the two rules store different
/// bodies, and each reads its layer, but they share one entity, since
/// a rule's identity leaves out the layer its premise reads. The right
/// behaviour is
/// [`q4_rules_differing_only_in_their_premise_layer_are_two_rules`]'s,
/// which pull request 974 (`fix/rule-layer-identity`) gives.
#[dialog_common::test]
async fn q4_known_fault_rules_differing_only_in_their_premise_layer_share_an_entity() -> Result<()>
{
    assert_eq!(
        rules_differing_only_in_their_premise_layer().await?,
        (true, false, vec![row(&entity("doc:1"), "B")]),
        "(same entity, same stored body, what the rule placed on b reads)"
    );
    Ok(())
}

/// Case 4c, the right behaviour: two rules whose bodies differ only in
/// the layer their premise names are two rules, each reading its layer.
#[dialog_common::test]
#[ignore = "known fault: a rule's identity leaves out the layer its premise reads, so rules differing only in that layer are one rule; fixed by pull request 974 (fix/rule-layer-identity)"]
async fn q4_rules_differing_only_in_their_premise_layer_are_two_rules() -> Result<()> {
    assert_eq!(
        rules_differing_only_in_their_premise_layer().await?,
        (false, false, vec![row(&entity("doc:1"), "B")]),
        "(same entity, same stored body, what the rule placed on b reads)"
    );
    Ok(())
}

/// `doc/title` of `doc` as `text`, written into `at` under `cardinality`.
fn titled(doc: &Entity, text: &str, at: &Entity, cardinality: Cardinality) -> Changes {
    let mut changes = Changes::new();
    AttributeStatement {
        the: QueryRelation::from("doc/title".parse::<dialog_corpus::Relation>().unwrap()),
        of: doc.clone(),
        is: dialog_corpus::Value::String(text.into()),
        cause: None,
        cardinality: Some(cardinality),
    }
    .at(at.clone())
    .assert(&mut changes);
    changes
}

/// What a session layer `a` holds of `doc:1`'s `doc/title` once each
/// of `texts` landed there, one dispatch each, under `cardinality`, and
/// what a rule reading it under cardinality one (the attribute's
/// default, [`placed_rule`]) reads: `(a read of every value, the rule's
/// read)`.
async fn titles_after(
    texts: &[&str],
    cardinality: Cardinality,
) -> Result<(Vec<String>, Vec<String>)> {
    let (operator, _repo, branch) =
        primary(&[(a(), LayerType::Session)], &[placed_rule(&a())?]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let doc = entity("doc:1");
    for text in texts {
        stack
            .assert(titled(&doc, text, &a(), cardinality))
            .perform(&operator)
            .await?;
    }
    Ok((
        fresh_claims(&stack, &operator, titles_in(&a())).await?,
        fresh_shown(&stack, &operator).await?,
    ))
}

/// Case 6's two titles in one layer, settled. `doc/title` written as
/// case 6 writes it ([`title_at`], cardinality many) holds both values,
/// neither succeeding the other, and the rule reads it under
/// cardinality one, the attribute's default. A cardinality-one read of
/// a cell whose claims none succeeds another, none versioned and none
/// caused (a session layer's), elects by the value's hash
/// ([`dialog_corpus::Value::tiebreak`]): the same value whatever order
/// the claims were written in, on every visit. That is the read's
/// defined election, not a fault. The read follows the newest write
/// when the write is under cardinality one, which succeeds the title
/// the layer holds.
#[dialog_common::test]
async fn q6_a_one_read_of_two_unsucceeded_titles_elects_by_value_hash() -> Result<()> {
    let doc = entity("doc:1");
    let elected = |one: &'static str, two: &'static str| {
        let (one_hash, two_hash) = (
            dialog_corpus::Value::String(one.into()).tiebreak(),
            dialog_corpus::Value::String(two.into()).tiebreak(),
        );
        if one_hash > two_hash { one } else { two }
    };
    for (first, second) in [("A", "A2"), ("B", "B2")] {
        let mut both = vec![row(&doc, first), row(&doc, second)];
        both.sort();
        let winner = vec![row(&doc, elected(first, second))];
        let in_order = titles_after(&[first, second], Cardinality::Many).await?;
        let reversed = titles_after(&[second, first], Cardinality::Many).await?;
        assert_eq!(
            (in_order, reversed),
            ((both.clone(), winner.clone()), (both, winner)),
            "(held, read) for {first} then {second}, then for {second} then {first}"
        );
        assert_eq!(
            titles_after(&[first, second], Cardinality::One).await?,
            (vec![row(&doc, second)], vec![row(&doc, second)]),
            "written under cardinality one, {second} succeeds {first}"
        );
    }
    // The pairs case 6 wrote elect as it observed: B2 over B, A over A2.
    assert_eq!((elected("B", "B2"), elected("A", "A2")), ("B2", "A"));
    Ok(())
}

mod declarations;
mod lifecycle;
mod selection;
