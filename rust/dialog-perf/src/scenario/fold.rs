//! Standing folds: a nested fold that reports a change at the level it
//! happened, and a flat fold whose groups keep a running value. Each
//! scenario reports what its poll did by the subscription's own counts
//! (groups folded again, groups stepped, whole evaluations), in its
//! outcome, so a poll that folds more than the group a change is of, or
//! evaluates a level again whole, changes the outcome.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Composite, Entity, Instruction, Value};
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::types::Any;
use dialog_query::{AttributeQuery, ConceptQuery, Fold, MapPattern, Parameters, Term, the};
use dialog_repository::{FoldSubscription, LevelBroadcast, LevelChange, LevelSubscription};

use super::{Outcome, Prepared};
use crate::env::{Env, entity, fact, text};

/// A concept query of `with` on `?t`, each field bound to the variable
/// `names` gives it.
fn concept(with: serde_json::Value, names: &[(&str, &str)]) -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("t"));
    for (field, variable) in names {
        terms.insert((*field).into(), Term::var(*variable));
    }
    ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({ "with": with }))
            .expect("a scenario's concept parses"),
        terms,
    }
}

/// The notebooks with a title, as a groups query.
fn titled_notebooks() -> AttributeQuery {
    AttributeQuery::new(
        Term::from(the!("notebook/title")),
        Term::<Entity>::var("notebook"),
        Term::<Any>::blank(),
        Term::blank(),
        None,
    )
}

/// The cards of a notebook: each card in each notebook it is in, its
/// title and its distinct tags, projected as `{id, title, tags}`.
fn cards() -> Result<Fold<ConceptQuery, ConceptQuery>> {
    let card = concept(
        serde_json::json!({
            "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
            "title": { "the": "todo/title", "as": "text:" }
        }),
        &[("notebook", "notebook"), ("title", "todo-title")],
    );
    let tagged = concept(
        serde_json::json!({
            "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
            "tag": { "the": "todo/tag", "as": "text:", "cardinality": "many" }
        }),
        &[("notebook", "notebook"), ("tag", "tag")],
    );
    Ok(Fold::new(
        card,
        tagged,
        Reduce::new(
            vec!["t".into(), "notebook".into()],
            vec![
                ReduceEntry::new("title", Aggregator::Min, Term::var("todo-title")),
                ReduceEntry::new("tags", Aggregator::Distinct, Term::var("tag")),
            ],
        ),
    )
    .with_projection(
        "card",
        MapPattern::new([
            (text("id"), Term::var("t").into()),
            (text("title"), Term::var("title").into()),
            (text("tags"), Term::var("tags").into()),
        ])?,
    )?)
}

type Notebooks = Fold<AttributeQuery, Fold<ConceptQuery, ConceptQuery>>;

/// Each notebook with its cards: two levels, the outer one collecting.
fn notebooks() -> Result<Notebooks> {
    Ok(Fold::new(
        titled_notebooks(),
        cards()?,
        Reduce::new(
            vec!["notebook".into()],
            vec![ReduceEntry::new(
                "cards",
                Aggregator::Distinct,
                Term::var("card"),
            )],
        ),
    ))
}

/// The tag every card starts with, and the one the measured commit adds.
const TAG: &str = "todo";
const ADDED: &str = "urgent";

/// The card of `subscribe-levels` the measured commit tags.
fn tagged(size: usize) -> Entity {
    entity("card", size / 2)
}

struct Levels {
    env: Env,
    subscription: LevelSubscription<AttributeQuery, Fold<ConceptQuery, ConceptQuery>>,
    size: usize,
}

impl Prepared for Levels {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let before = self.subscription.counts();
            let built = self.subscription.rows_built();
            let card = tagged(self.size);
            self.env
                .commit(
                    [Instruction::Assert(
                        fact(&card, "todo/tag", text(ADDED)),
                        Cardinality::Many,
                    )]
                    .into_iter()
                    .collect(),
                )
                .await?;
            let broadcast = self.subscription.poll(&self.env.operator).await?;
            let Some(LevelBroadcast::Changes(batch)) = broadcast else {
                anyhow::bail!("the poll broadcasts a batch, not {broadcast:?}");
            };
            let mut outcome = Outcome::new();
            for change in &batch.changes {
                let kind = match change {
                    LevelChange::Asserted { .. } => "asserted",
                    LevelChange::Retracted { .. } => "retracted",
                    LevelChange::Changed { .. } => "changed",
                };
                *outcome.entry(kind.into()).or_insert(0) += 1;
            }
            // The one change is the card's tags, now both, under the one
            // notebook: anything else is a wrong answer, not a cost.
            let [LevelChange::Changed { parents, holes, .. }] = batch.changes.as_slice() else {
                anyhow::bail!("one changed card, got {:?}", batch.changes);
            };
            let tags = Value::Composite(Composite::list([text(TAG), text(ADDED)])?);
            anyhow::ensure!(
                parents.len() == 1 && holes == &BTreeMap::from([("tags".into(), Some(tags))]),
                "the change is the card's tags under its notebook: {parents:?} {holes:?}"
            );
            let after = self.subscription.counts();
            anyhow::ensure!(after.len() == 2, "two levels");
            outcome.insert(
                "refolds.notebooks".into(),
                (after[0].refolds - before[0].refolds) as u64,
            );
            outcome.insert(
                "refolds.cards".into(),
                (after[1].refolds - before[1].refolds) as u64,
            );
            outcome.insert(
                "recomputes".into(),
                after
                    .iter()
                    .zip(&before)
                    .map(|(after, before)| (after.recomputes - before.recomputes) as u64)
                    .sum(),
            );
            outcome.insert(
                "rows.built".into(),
                (self.subscription.rows_built() - built) as u64,
            );
            Ok(outcome)
        })
    }
}

/// `subscribe-levels`: one notebook of `size` cards, each titled and
/// tagged, and a level subscription to the notebook and its cards
/// (#939), polled once; then a commit adding a tag to one card and the
/// poll, which reports the one card's tags and folds that card alone.
pub async fn levels(size: usize) -> Result<Box<dyn Prepared>> {
    let mut env = Env::open().await?;
    let notebook = entity("notebook", 0);
    let mut seed = vec![Instruction::Assert(
        fact(&notebook, "notebook/title", text("Notebook")),
        Cardinality::One,
    )];
    for index in 0..size {
        let card = entity("card", index);
        seed.extend([
            Instruction::Assert(
                fact(&card, "todo/notebook", Value::Entity(notebook.clone())),
                Cardinality::Many,
            ),
            Instruction::Assert(
                fact(&card, "todo/title", text(format!("Card {index}"))),
                Cardinality::One,
            ),
            Instruction::Assert(fact(&card, "todo/tag", text(TAG)), Cardinality::Many),
        ]);
    }
    env.commit(seed.into_iter().collect()).await?;
    env.reopen().await?;
    let mut subscription = env.branch.subscribe_levels(notebooks()?);
    let first = subscription.poll(&env.operator).await?;
    let Some(LevelBroadcast::Full(snapshot)) = first else {
        anyhow::bail!("the first poll broadcasts a snapshot, not {first:?}");
    };
    anyhow::ensure!(
        snapshot.rows.len() == 1 && snapshot.rows[0].children.len() == size,
        "the snapshot holds the notebook and its {size} cards"
    );
    Ok(Box::new(Levels {
        env,
        subscription,
        size,
    }))
}

/// How many groups `subscribe-fold` spreads its rows over.
const GROUPS: usize = 64;

/// The group of the fold: `?g` with a name.
fn groups() -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("g"));
    terms.insert("name".into(), Term::var("name"));
    ConceptQuery {
        predicate: crate::env::concept(serde_json::json!({ "with": {
            "name": { "the": "group/name", "as": "text:" }
        }})),
        terms,
    }
}

/// The rows of the fold: each item of `?g`, with its score.
fn items() -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("item"));
    terms.insert("group".into(), Term::var("g"));
    terms.insert("score".into(), Term::var("score"));
    ConceptQuery {
        predicate: crate::env::concept(serde_json::json!({ "with": {
            "group": { "the": "item/group", "as": "entity:" },
            "score": { "the": "item/score", "as": "integer:" }
        }})),
        terms,
    }
}

/// Each group, how many items it has and the greatest score among them:
/// a fold every entry of which keeps a running value.
fn scored() -> Fold<ConceptQuery, ConceptQuery> {
    Fold::new(
        groups(),
        items(),
        Reduce::new(
            vec!["g".into()],
            vec![
                ReduceEntry::new("count", Aggregator::Count, Term::var("item")),
                ReduceEntry::new("best", Aggregator::Max, Term::var("score")),
            ],
        ),
    )
}

/// The score of item `index` as seeded: its index.
fn score(value: usize) -> Value {
    Value::SignedInt(value as i128)
}

/// Item `index`'s score set to `value`, standing in for the one before.
fn rescore(index: usize, value: usize) -> Changes {
    [Instruction::Assert(
        fact(&entity("item", index), "item/score", score(value)),
        Cardinality::One,
    )]
    .into_iter()
    .collect()
}

struct Folded {
    env: Env,
    subscription: FoldSubscription<ConceptQuery, ConceptQuery>,
    size: usize,
}

impl Prepared for Folded {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let (refolds, steps) = (self.subscription.refolds(), self.subscription.steps());
            let (recomputes, maintenances) = (
                self.subscription.recomputes(),
                self.subscription.maintenances(),
            );
            // A second item of group 0 overtakes the first: the group's
            // best score moves, its count does not.
            self.env.commit(rescore(GROUPS, self.size + 2)).await?;
            let delta = self
                .subscription
                .poll(&self.env.operator)
                .await?
                .ok_or_else(|| anyhow::anyhow!("the poll reports the group"))?;
            let best = |rows: &[dialog_query::FoldConclusion]| {
                rows.iter()
                    .map(|row| row.get("best").cloned())
                    .collect::<Vec<_>>()
            };
            anyhow::ensure!(
                best(&delta.asserted) == [Some(score(self.size + 2))]
                    && best(&delta.retracted) == [Some(score(self.size + 1))],
                "the group's best moves from {} to {}",
                self.size + 1,
                self.size + 2
            );
            Ok(Outcome::from([
                ("asserted".into(), delta.asserted.len() as u64),
                ("retracted".into(), delta.retracted.len() as u64),
                (
                    "refolds".into(),
                    (self.subscription.refolds() - refolds) as u64,
                ),
                ("steps".into(), (self.subscription.steps() - steps) as u64),
                (
                    "recomputes".into(),
                    (self.subscription.recomputes() - recomputes) as u64,
                ),
                (
                    "maintenances".into(),
                    (self.subscription.maintenances() - maintenances) as u64,
                ),
            ]))
        })
    }
}

/// `subscribe-fold`: `size` items spread over [`GROUPS`] groups, each
/// item's score its index, and a standing fold of each group's count and
/// best score (#856), polled once; one item of group 0 then raised past
/// the group's best, off the record, so the group holds a running value;
/// then a second item of the group raised past that, and the poll, which
/// steps the group's value and folds nothing again.
pub async fn fold(size: usize) -> Result<Box<dyn Prepared>> {
    let mut env = Env::open().await?;
    let mut seed: Vec<Instruction> = (0..GROUPS)
        .map(|group| {
            Instruction::Assert(
                fact(
                    &entity("group", group),
                    "group/name",
                    text(format!("Group {group}")),
                ),
                Cardinality::One,
            )
        })
        .collect();
    for index in 0..size {
        let item = entity("item", index);
        seed.extend([
            Instruction::Assert(
                fact(
                    &item,
                    "item/group",
                    Value::Entity(entity("group", index % GROUPS)),
                ),
                Cardinality::One,
            ),
            Instruction::Assert(fact(&item, "item/score", score(index)), Cardinality::One),
        ]);
    }
    env.commit(seed.into_iter().collect()).await?;
    env.reopen().await?;
    let mut subscription = env.branch.subscribe_fold(scored());
    let first = subscription.poll(&env.operator).await?;
    anyhow::ensure!(
        first.is_some_and(|delta| delta.asserted.len() == GROUPS),
        "the first poll answers every group"
    );
    // The first change to a group builds its running value from its rows.
    env.commit(rescore(0, size + 1)).await?;
    subscription
        .poll(&env.operator)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the warm-up poll reports the group"))?;
    Ok(Box::new(Folded {
        env,
        subscription,
        size,
    }))
}
