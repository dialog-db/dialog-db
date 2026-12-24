//! What two rules of one round leave of a cell both write. The rules fire
//! at one instant, so neither comes last: whatever they are named, and
//! whichever layer they write into, a write under cardinality one takes
//! out the value a read returned before the round, every write of the round
//! stands beside the others, and a retraction takes out nothing the round
//! asserts.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeQuery, InductiveRule, Premise, Proposition, Term};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{LayerDeclaration, LayerType, Stack, memory_layer};

/// How many names each case gives its two rules, which fire in the order of
/// their identities.
const NAMINGS: usize = 6;

fn entity(name: &str) -> Entity {
    name.parse().expect("an entity")
}

fn relation(name: &str) -> Relation {
    name.parse().expect("a relation")
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// What a rule does to the cell.
#[derive(Clone, Copy, Debug)]
enum Act {
    One(&'static str),
    Many(&'static str),
    Retract(&'static str),
}

const ACTS: [Act; 6] = [
    Act::One("v"),
    Act::One("w"),
    Act::Many("v"),
    Act::Many("w"),
    Act::Retract("v"),
    Act::Retract("w"),
];

/// The relation of the cell.
#[derive(Clone, Copy, Debug)]
enum Cell {
    Attribute,
    /// An entry of a dictionary, written by its collection and key.
    Entry,
}

impl Cell {
    fn relation(self) -> &'static str {
        match self {
            Self::Attribute => "out/title",
            Self::Entry => "out.titles/a",
        }
    }
}

impl Act {
    fn value(self) -> &'static str {
        match self {
            Self::One(value) | Self::Many(value) | Self::Retract(value) => value,
        }
    }

    /// The rule that does this to `cell` in `layer`, with the text a put
    /// carries under `field`.
    fn rule(self, cell: Cell, field: &str, layer: &str) -> Result<InductiveRule> {
        let (head, cardinality) = match self {
            Self::One(_) => ("assert!", "one"),
            Self::Many(_) => ("assert!", "many"),
            Self::Retract(_) => ("retract!", "many"),
        };
        let the = match cell {
            Cell::Attribute => json!(cell.relation()),
            Cell::Entry => json!({ "domain": "out.titles", "keyed": "dictionary" }),
        };
        let mut with = json!({
            "text": { "the": field, "as": "text:", "in": "channel:" },
            "target": { "the": "cmd.put/target", "as": "Entity", "in": "channel:" }
        });
        let mut bound = json!({ "this": var("put"), "text": var("title"), "target": var("this") });
        if let Cell::Entry = cell {
            with["key"] = json!({ "the": "cmd.put/key", "as": "text:", "in": "channel:" });
            bound["key"] = var("title/key");
        }
        Ok(serde_json::from_value(json!({
            head: { "with": { "title": {
                "the": the, "as": "text:", "cardinality": cardinality, "in": layer
            } } },
            "when": [{ "assert": { "with": with }, "where": bound }]
        }))?)
    }
}

/// Copies what `channel` holds of `cell` for a round into `heard/title` of
/// the primary, as a read of `cardinality` answers it.
fn heard(cell: Cell, channel: &str, cardinality: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "title": {
            "the": format!("heard/{cardinality}"), "as": "text:", "cardinality": "many"
        } } },
        "when": [{
            "assert": { "with": { "title": {
                "the": cell.relation(), "as": "text:", "cardinality": cardinality, "in": channel
            } } },
            "where": { "this": var("this"), "title": var("title") }
        }]
    }))?)
}

/// What `layer` answers for `the` of `doc:1`, sorted.
async fn read<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    the: &str,
    layer: &str,
    cardinality: dialog_query::Cardinality,
) -> Result<Vec<String>> {
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from(relation(the))),
        Term::from(entity("doc:1")),
        Term::var("v"),
        Term::blank(),
        Some(cardinality),
    )
    .with_layer(Term::Constant(Value::Entity(entity(layer))));
    let query = PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
        ["v"],
    )?;
    let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
    let mut values: Vec<String> = rows
        .iter()
        .filter_map(|row| match row.get("v") {
            Some(Value::String(value)) => Some(value.clone()),
            _ => None,
        })
        .collect();
    values.sort();
    Ok(values)
}

/// Every value a layer holds of the cell, and the one a read of one value
/// answers.
type Left = (Vec<String>, Vec<String>);

/// What `layer` is left with of `cell`, holding `held` (each committed after
/// the one before it) when a round fires the rules of `pair`.
async fn left<S: PeerSpace>(
    (env, peer): &(Peer<S, Session>, Peer<S>),
    cell: Cell,
    layer: &str,
    held: &[&str],
    pair: [Act; 2],
    naming: usize,
) -> Result<Left> {
    use dialog_query::Cardinality::{Many, One};

    let fields = [format!("cmd.put/a{naming}"), format!("cmd.put/b{naming}")];
    let channel = layer.starts_with("channel:");
    let repo = test_repo(env, peer).await;
    let branch = repo.branch("main").open().perform(env).await?;
    let mut installing = branch.transaction().assert(LayerDeclaration::new(
        entity("memory:notes"),
        LayerType::Branch,
    ));
    for (act, field) in pair.iter().zip(&fields) {
        installing = installing.assert(act.rule(cell, field, layer)?);
    }
    if channel {
        for cardinality in ["one", "many"] {
            installing = installing.assert(heard(cell, layer, cardinality)?);
        }
    }
    installing.commit().publish().perform(env).await?;
    branch.refresh(env).await?;
    let stack = branch.stack().perform(env).await?;
    for held in held {
        let (the, of, is) = (relation(cell.relation()), entity("doc:1"), text(held));
        let mut rows = Changes::new();
        match entity(layer) == memory_layer() {
            true => rows.associate(the, of, is, Cardinality::Many),
            false => rows.associate_in(entity(layer), the, of, is, Cardinality::Many),
        }
        stack.assert(rows).perform(env).await?;
    }
    let mut puts = Changes::new();
    for ((act, field), put) in pair.iter().zip(&fields).zip(["put:1", "put:2"]) {
        for (the, is) in [
            (field.as_str(), text(act.value())),
            ("cmd.put/key", text("a")),
            ("cmd.put/target", Value::Entity(entity("doc:1"))),
        ] {
            puts.associate(relation(the), entity(put), is, Cardinality::One);
        }
    }
    stack.invoke(puts).perform(env).await?;
    if channel {
        return Ok((
            read(&stack, env, "heard/many", "memory:", Many).await?,
            read(&stack, env, "heard/one", "memory:", Many).await?,
        ));
    }
    Ok((
        read(&stack, env, cell.relation(), layer, Many).await?,
        read(&stack, env, cell.relation(), layer, One).await?,
    ))
}

/// Every pair of acts leaves in each layer what it leaves in the primary,
/// whatever its rules are named, where the layer holds `held`.
async fn settles_every_pair_alike(cell: Cell, held: &[&str]) -> Result<()> {
    let mut wrong = Vec::new();
    for (at, a) in ACTS.iter().enumerate() {
        for b in &ACTS[at + 1..] {
            // A store of its own for each pair.
            let peers = test_session_with_peer().await;
            let pair = [*a, *b];
            let primary = left(&peers, cell, "memory:", held, pair, 0).await?;
            for layer in [
                "memory:",
                "memory:notes",
                "session:",
                "session:a",
                "channel:",
                "channel:box",
            ] {
                if layer.starts_with("channel:") && !held.is_empty() {
                    continue;
                }
                let mut first: Option<Left> = None;
                for naming in 0..NAMINGS {
                    let left = left(&peers, cell, layer, held, pair, naming).await?;
                    let first = first.get_or_insert_with(|| left.clone());
                    if left != *first || left != primary {
                        wrong.push(format!(
                            "{pair:?} over {held:?}, {layer} named {naming}: {left:?}, \
                             first {first:?}, primary {primary:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{cell:?}\n{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_settles_every_pair_of_an_attribute_over_nothing() -> Result<()> {
    settles_every_pair_alike(Cell::Attribute, &[]).await
}

#[dialog_common::test]
async fn it_settles_every_pair_of_an_attribute_over_one_it_writes() -> Result<()> {
    settles_every_pair_alike(Cell::Attribute, &["v"]).await
}

#[dialog_common::test]
async fn it_settles_every_pair_of_an_attribute_over_another() -> Result<()> {
    settles_every_pair_alike(Cell::Attribute, &["x"]).await
}

#[dialog_common::test]
async fn it_settles_every_pair_of_an_attribute_over_two_the_newer_another() -> Result<()> {
    settles_every_pair_alike(Cell::Attribute, &["v", "x"]).await
}

#[dialog_common::test]
async fn it_settles_every_pair_of_an_attribute_over_two_the_newer_one_it_writes() -> Result<()> {
    settles_every_pair_alike(Cell::Attribute, &["x", "v"]).await
}

#[dialog_common::test]
async fn it_settles_every_pair_of_an_entry_over_nothing() -> Result<()> {
    settles_every_pair_alike(Cell::Entry, &[]).await
}

#[dialog_common::test]
async fn it_settles_every_pair_of_an_entry_over_one_it_writes() -> Result<()> {
    settles_every_pair_alike(Cell::Entry, &["v"]).await
}

#[dialog_common::test]
async fn it_settles_every_pair_of_an_entry_over_another() -> Result<()> {
    settles_every_pair_alike(Cell::Entry, &["x"]).await
}

#[dialog_common::test]
async fn it_settles_every_pair_of_an_entry_over_two_the_newer_another() -> Result<()> {
    settles_every_pair_alike(Cell::Entry, &["v", "x"]).await
}

#[dialog_common::test]
async fn it_settles_every_pair_of_an_entry_over_two_the_newer_one_it_writes() -> Result<()> {
    settles_every_pair_alike(Cell::Entry, &["x", "v"]).await
}

/// On the filesystem, the pairs of writes under one, over nothing and over a
/// value: a durable layer keeps both writes, as the primary does.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_both_writes_of_a_round_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let peers = filesystem_session_with_peer(root.path()).await?;
    let both = vec!["v".to_string(), "w".to_string()];
    for held in [&[][..], &["x"]] {
        for second in [Act::One("w"), Act::Many("w")] {
            for layer in ["memory:", "memory:notes"] {
                for naming in 0..NAMINGS {
                    let pair = [Act::One("v"), second];
                    let (all, one) =
                        left(&peers, Cell::Attribute, layer, held, pair, naming).await?;
                    assert_eq!(all, both, "{pair:?} over {held:?} in {layer}");
                    assert_eq!(one.len(), 1);
                }
            }
        }
    }
    Ok(())
}
