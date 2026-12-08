//! A premise reading an attribute in the layer a variable names, the
//! variable bound from data by another premise:
//!
//! ```text
//! this cfg/layer ?l
//! this doc/title ?t   in ?l
//! ```
//!
//! matches only a `doc/title` row lying in the layer `?l` names. Pinned
//! for a stored inductive rule (whatever commit order brings the rows
//! in), a deductive rule and a direct query, on a stack's ordinary
//! session layers and its primary.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Selector, Statement as _};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    ConceptConclusion, ConceptDescriptor, ConceptQuery, InductiveRule, Parameters, Term, the,
};
use dialog_query::{Premise, Proposition};
use serde_json::{Value as Json, json};

use crate::helpers::test_repo;
use crate::{Branch, LayerDeclaration, LayerType, Stack};

/// Where the `doc/title` row lies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Placement {
    /// The layer `cfg/layer` names.
    A,
    /// The primary, `memory:`.
    Primary,
    /// A session layer `cfg/layer` does not name.
    B,
}

/// The commits the two rows land in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Order {
    /// One commit holds both.
    Together,
    /// The title row first, the `cfg/layer` row in a later commit.
    TitleFirst,
    /// The `cfg/layer` row first, the title row in a later commit.
    ConfigFirst,
}

/// The order of the two premises in the rule body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Premises {
    ConfigFirst,
    TitleFirst,
}

/// What names the layer the title premise reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum In {
    /// `in ?l`, bound by the `cfg/layer` premise.
    Variable,
    /// `in <A>`, a constant: the control.
    Constant,
}

const PLACEMENTS: [Placement; 3] = [Placement::A, Placement::Primary, Placement::B];
const ORDERS: [Order; 3] = [Order::Together, Order::TitleFirst, Order::ConfigFirst];

fn layer_a() -> Entity {
    "session:a".parse().expect("an entity")
}

fn layer_b() -> Entity {
    "session:b".parse().expect("an entity")
}

fn layer_out() -> Entity {
    "session:out".parse().expect("an entity")
}

fn doc() -> Entity {
    "doc:1".parse().expect("an entity")
}

/// The two premises of the body, in `order`, the title read in the
/// layer `layer` names.
fn body(order: Premises, layer: In, title_binds: &str) -> Json {
    let config = json!({
        "assert": { "with": { "layer": { "the": "cfg/layer", "as": "Entity" } } },
        "where": {
            "this": { "?": { "name": "this" } },
            "layer": { "?": { "name": "l" } }
        }
    });
    let title = match layer {
        In::Variable => json!({
            "assert": {
                "with": {
                    "title": {
                        "the": "doc/title", "as": "text:",
                        "in": { "?": { "name": "at" } }
                    }
                }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": title_binds } },
                "at": { "?": { "name": "l" } }
            }
        }),
        In::Constant => json!({
            "assert": {
                "with": { "title": { "the": "doc/title", "as": "text:", "in": "session:a" } }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": title_binds } }
            }
        }),
    };
    match order {
        Premises::ConfigFirst => json!([config, title]),
        Premises::TitleFirst => json!([title, config]),
    }
}

/// `out/hit` of the document, in `session:out`, is its title read in
/// the layer its `cfg/layer` names.
fn inductive(order: Premises, layer: In) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": {
            "with": { "hit": { "the": "out/hit", "as": "text:", "in": "session:out" } }
        },
        "when": body(order, layer, "hit")
    }))?)
}

/// `out/label` of the document is its title read in the layer its
/// `cfg/layer` names.
fn deductive(order: Premises, layer: In) -> Result<dialog_query::DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": {
            "with": { "label": { "the": "out/label", "as": "text:", "cardinality": "one" } }
        },
        "when": body(order, layer, "label")
    }))?;
    Ok(descriptor.compile()?)
}

/// Declare the layers `a`, `b` and `out`, and the rules.
async fn declare<S: PeerSpace>(
    branch: &Branch,
    env: &Peer<S, Session>,
    order: Premises,
    layer: In,
) -> Result<()> {
    branch
        .transaction()
        .assert(LayerDeclaration::new(layer_a(), LayerType::Session))
        .assert(LayerDeclaration::new(layer_b(), LayerType::Session))
        .assert(LayerDeclaration::new(layer_out(), LayerType::Session))
        .assert(inductive(order, layer)?)
        .assert(deductive(order, layer)?)
        .commit()
        .publish()
        .perform(env)
        .await?;
    branch.refresh(env).await?;
    Ok(())
}

/// The title row, in `placement`.
fn title_row(placement: Placement) -> dialog_corpus::Changes {
    let row = the!("doc/title").of(doc()).is("Hello".to_string());
    let mut changes = dialog_corpus::Changes::new();
    match placement {
        Placement::A => row.at(layer_a()).assert(&mut changes),
        Placement::B => row.at(layer_b()).assert(&mut changes),
        Placement::Primary => row.assert(&mut changes),
    }
    changes
}

/// The `cfg/layer` row, in the primary, naming `named`.
fn config_row(named: &Entity) -> dialog_corpus::Changes {
    let mut changes = dialog_corpus::Changes::new();
    the!("cfg/layer")
        .of(doc())
        .is(named.clone())
        .assert(&mut changes);
    changes
}

/// Land the two rows through `stack` in `order`.
async fn land<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    placement: Placement,
    order: Order,
    named: &Entity,
) -> Result<()> {
    let commits = match order {
        Order::Together => {
            let mut both = title_row(placement);
            config_row(named).assert(&mut both);
            vec![both]
        }
        Order::TitleFirst => vec![title_row(placement), config_row(named)],
        Order::ConfigFirst => vec![config_row(named), title_row(placement)],
    };
    for changes in commits {
        stack
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(env)
            .await?;
    }
    Ok(())
}

/// The `out/hit` values `session:out` holds of the document.
fn hits(stack: &Stack) -> Vec<String> {
    let out = stack
        .layer(&layer_out())
        .and_then(|layer| layer.ephemeral().cloned())
        .expect("the out layer is held in memory");
    let mut rows: Vec<String> = out
        .scan(
            &Selector::new()
                .the(
                    "out/hit"
                        .parse::<dialog_corpus::Relation>()
                        .expect("a relation"),
                )
                .of(doc()),
        )
        .into_iter()
        .map(|fact| format!("{:?}", fact.is))
        .collect();
    rows.sort();
    rows
}

/// The `out/label` values the stack's query derives, as `entity label`.
async fn labels<S: PeerSpace>(stack: &Stack, env: &Peer<S, Session>) -> Result<Vec<String>> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "label": { "the": "out/label", "as": "text:", "cardinality": "one" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("label".into(), Term::var("label"));
    let rows: Vec<ConceptConclusion> = stack
        .query()
        .select(ConceptQuery { predicate, terms })
        .perform(env)
        .try_vec()
        .await?;
    let mut labels: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            let label = row.source().value_of("label")?;
            Some(format!("{} {label:?}", row.entity()))
        })
        .collect();
    labels.sort();
    Ok(labels)
}

/// The titles a direct query of the body's premises reads, as
/// `entity title`.
async fn queried<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    premises: Premises,
    layer: In,
) -> Result<Vec<String>> {
    let propositions: Vec<Proposition> = serde_json::from_value(body(premises, layer, "t"))?;
    let query = PremiseQuery::new(
        propositions.into_iter().map(Premise::Assert).collect(),
        ["this", "t"],
    )?;
    let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
    let mut titles: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            let this = row.get("this")?;
            let title = row.get("t")?;
            Some(format!("{this:?} {title:?}"))
        })
        .collect();
    titles.sort();
    Ok(titles)
}

/// The titles a direct query, the body as one concept, reads: the
/// document's `cfg/layer` and its title in the layer that names.
async fn conceived<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    layer: In,
) -> Result<Vec<String>> {
    let title = match layer {
        In::Variable => {
            json!({ "the": "doc/title", "as": "text:", "in": { "?": { "name": "at" } } })
        }
        In::Constant => json!({ "the": "doc/title", "as": "text:", "in": "session:a" }),
    };
    let predicate: ConceptDescriptor = serde_json::from_value(json!({
        "with": {
            "layer": { "the": "cfg/layer", "as": "Entity" },
            "title": title
        }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("layer".into(), Term::var("l"));
    terms.insert("title".into(), Term::var("t"));
    if layer == In::Variable {
        terms.insert("at".into(), Term::var("l"));
    }
    let rows: Vec<ConceptConclusion> = stack
        .query()
        .select(ConceptQuery { predicate, terms })
        .perform(env)
        .try_vec()
        .await?;
    let mut titles: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            let title = row.source().value_of("t")?;
            Some(format!("{} {title:?}", row.entity()))
        })
        .collect();
    titles.sort();
    Ok(titles)
}

/// What one scenario derived, by path.
struct Derived {
    inductive: Vec<String>,
    deductive: Vec<String>,
    query: Vec<String>,
    concept: Vec<String>,
}

async fn scenario(
    placement: Placement,
    order: Order,
    premises: Premises,
    layer: In,
    named: &Entity,
) -> Result<Derived> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    declare(&branch, &operator, premises, layer).await?;
    let stack = branch.stack().perform(&operator).await?;
    land(&stack, &operator, placement, order, named).await?;
    Ok(Derived {
        inductive: hits(&stack),
        deductive: labels(&stack, &operator).await?,
        query: queried(&stack, &operator, premises, layer).await?,
        concept: conceived(&stack, &operator, layer).await?,
    })
}

/// Run every placement and commit order for `premises` and `layer`,
/// `cfg/layer` naming `a`, and fail listing every path that derived
/// otherwise than expected: the title when it lies in `a`, nothing
/// otherwise.
async fn check(premises: Premises, layer: In) -> Result<()> {
    check_naming(premises, layer, &layer_a(), |placement| {
        placement == Placement::A
    })
    .await
}

/// [`check`], `cfg/layer` naming `named`, the title expected where
/// `fires` says.
async fn check_naming(
    premises: Premises,
    layer: In,
    named: &Entity,
    fires: fn(Placement) -> bool,
) -> Result<()> {
    let mut wrong = Vec::new();
    for placement in PLACEMENTS {
        for order in ORDERS {
            let derived = scenario(placement, order, premises, layer, named).await?;
            let fires = fires(placement);
            let hit = if fires {
                vec!["String(\"Hello\")".to_string()]
            } else {
                vec![]
            };
            let answer = if fires {
                vec![format!("{} String(\"Hello\")", doc())]
            } else {
                vec![]
            };
            let row = if fires {
                vec![format!("Entity({}) String(\"Hello\")", doc())]
            } else {
                vec![]
            };
            for (path, got, expected) in [
                ("inductive", &derived.inductive, &hit),
                ("deductive", &derived.deductive, &answer),
                ("query", &derived.query, &row),
                ("concept", &derived.concept, &answer),
            ] {
                if got != expected {
                    wrong.push(format!(
                        "{path} title in {placement:?}, {order:?}, premises {premises:?}, in {layer:?}, \
                         cfg/layer {named}: \
                         derived {got:?}, expected {expected:?}"
                    ));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_title_only_in_the_variable_layer_config_premise_first() -> Result<()> {
    check(Premises::ConfigFirst, In::Variable).await
}

#[dialog_common::test]
async fn it_reads_a_title_only_in_the_variable_layer_title_premise_first() -> Result<()> {
    check(Premises::TitleFirst, In::Variable).await
}

#[dialog_common::test]
async fn it_reads_a_title_only_in_the_constant_layer_config_premise_first() -> Result<()> {
    check(Premises::ConfigFirst, In::Constant).await
}

#[dialog_common::test]
async fn it_reads_a_title_only_in_the_constant_layer_title_premise_first() -> Result<()> {
    check(Premises::TitleFirst, In::Constant).await
}

/// A `cfg/layer` naming a layer the stack does not hold: no row lies in
/// it, so the variable-layer premise matches no title, wherever the
/// title lies and whichever commit brings it.
#[dialog_common::test]
async fn it_reads_no_title_in_a_layer_the_stack_does_not_hold() -> Result<()> {
    let nowhere: Entity = "session:nowhere".parse()?;
    for premises in [Premises::ConfigFirst, Premises::TitleFirst] {
        check_naming(premises, In::Variable, &nowhere, |_| false).await?;
    }
    Ok(())
}
