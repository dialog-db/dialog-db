//! A standing nested fold reporting each change at the level it happened:
//! a receiver that holds the first snapshot and applies every batch holds
//! what a select gives, and a change below a large record is one change,
//! not the record again.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;

use crate::helpers::test_repo;
use crate::{Branch, Stack, session_layer};
use dialog_corpus::{Changes, Composite, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::attribute::Relation as AttributeRelation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::error::EvaluationError;
use dialog_query::query::PremiseQuery;
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, ConceptQuery, Conclusion as _, DeductiveRule, Fold, FoldConclusion, MapPattern,
    Output as _, Parameters, Premise, Proposition, Term, the,
};
use dialog_storage::provider::storage::VolatileSpace;

use super::{
    LevelBatch, LevelBroadcast, LevelChange, LevelRefused, LevelReplica, LevelRow, Lineage, RowKey,
};

type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

async fn opened() -> anyhow::Result<(Operator, Branch)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    Ok((operator, branch))
}

fn text(s: &str) -> Value {
    Value::String(s.into())
}

fn entity(name: &str) -> anyhow::Result<Entity> {
    Ok(format!("id:{name}").parse()?)
}

/// A concept query of `with` on `?t`, each field bound to the variable
/// `names` gives it.
fn concept(with: serde_json::Value, names: &[(&str, &str)]) -> anyhow::Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("t"));
    for (field, variable) in names {
        terms.insert((*field).into(), Term::var(*variable));
    }
    Ok(ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({ "with": with }))?,
        terms,
    })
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

/// The cards of a notebook: each to-do in each notebook it is in, its
/// title (`min` of the title its groups query binds) and its distinct
/// tags, projected as `{id, title, tags}`.
fn cards() -> anyhow::Result<Fold<ConceptQuery, ConceptQuery>> {
    let card = concept(
        serde_json::json!({
            "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
            "title": { "the": "todo/title", "as": "text:" }
        }),
        &[("notebook", "notebook"), ("title", "todo-title")],
    )?;
    let tagged = concept(
        serde_json::json!({
            "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
            "tag": { "the": "todo/tag", "as": "text:", "cardinality": "many" }
        }),
        &[("notebook", "notebook"), ("tag", "tag")],
    )?;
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
fn notebooks() -> anyhow::Result<Notebooks> {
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

/// Each author of each card in each notebook the card is in, with the
/// author's name: a row for each pairing, joining the card to another
/// entity, its author.
fn authorship() -> anyhow::Result<PremiseQuery> {
    let card = concept(
        serde_json::json!({
            "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
            "author": { "the": "todo/author", "as": "entity:", "cardinality": "many" }
        }),
        &[("notebook", "notebook"), ("author", "author")],
    )?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("author"));
    terms.insert("name".into(), Term::var("author-name"));
    let author = ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({
            "with": { "name": { "the": "author/name", "as": "text:" } }
        }))?,
        terms,
    };
    Ok(PremiseQuery::new(
        vec![
            Premise::Assert(Proposition::Concept(card)),
            Premise::Assert(Proposition::Concept(author)),
        ],
        ["t", "notebook", "author", "author-name"],
    )?
    .this("t")?)
}

type Authored = Fold<AttributeQuery, Fold<ConceptQuery, Fold<PremiseQuery, PremiseQuery>>>;

/// Each notebook, its cards, each card's title and its bylines, each
/// byline its author's name: three levels, a repeat under a repeat.
fn authored() -> anyhow::Result<Authored> {
    let bylines = Fold::new(
        authorship()?,
        authorship()?,
        Reduce::new(
            vec!["t".into(), "notebook".into(), "author".into()],
            vec![ReduceEntry::new(
                "name",
                Aggregator::Min,
                Term::var("author-name"),
            )],
        ),
    )
    .with_projection(
        "byline",
        MapPattern::new([
            (text("id"), Term::var("author").into()),
            (text("name"), Term::var("name").into()),
        ])?,
    )?;
    let card = concept(
        serde_json::json!({
            "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
            "title": { "the": "todo/title", "as": "text:" }
        }),
        &[("notebook", "notebook"), ("title", "todo-title")],
    )?;
    let cards = Fold::new(
        card,
        bylines,
        Reduce::new(
            vec!["t".into(), "notebook".into()],
            vec![
                ReduceEntry::new("title", Aggregator::Min, Term::var("todo-title")),
                ReduceEntry::new("authors", Aggregator::Distinct, Term::var("byline")),
            ],
        ),
    )
    .with_projection(
        "card",
        MapPattern::new([
            (text("id"), Term::var("t").into()),
            (text("title"), Term::var("title").into()),
            (text("authors"), Term::var("authors").into()),
        ])?,
    )?;
    Ok(Fold::new(
        titled_notebooks(),
        cards,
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

/// The value of the grouping field `field` in `key`.
fn value_of(key: &RowKey, field: &str) -> anyhow::Result<Value> {
    key.values()
        .iter()
        .find(|(name, _)| name == field)
        .and_then(|(_, value)| value.clone())
        .ok_or_else(|| anyhow::anyhow!("{key:?} has no {field}"))
}

/// Each card and each of its holes but its collections, flattened from
/// a record or a mirror node.
type Card = BTreeMap<String, Value>;

/// Notebooks by entity, each its cards by entity, each card its holes:
/// what a receiver renders.
type Rendered = BTreeMap<Entity, BTreeMap<Entity, Card>>;

fn as_entity(value: Value) -> anyhow::Result<Entity> {
    match value {
        Value::Entity(entity) => Ok(entity),
        other => anyhow::bail!("not an entity: {other:?}"),
    }
}

/// What a mirror of [`notebooks`] or [`authored`] holds, rendered: a
/// card's bylines, where it has them, as `authors`, the list of
/// `{id, name}` records in the order of their identity, as a select
/// gives them.
fn mirrored(mirror: &LevelReplica) -> anyhow::Result<Rendered> {
    let mut rendered = BTreeMap::new();
    for (key, notebook) in mirror.rows() {
        let mut cards = BTreeMap::new();
        for (key, card) in &notebook.children {
            let mut holes: Card = card
                .holes
                .iter()
                .filter_map(|(name, value)| Some((name.clone(), value.clone()?)))
                .collect();
            if !card.children.is_empty() || !holes.contains_key("tags") {
                let mut bylines = Vec::new();
                for (key, byline) in &card.children {
                    let name = byline
                        .holes
                        .get("name")
                        .cloned()
                        .flatten()
                        .ok_or_else(|| anyhow::anyhow!("a byline with no name"))?;
                    bylines.push(Value::Composite(Composite::map([
                        (text("id"), value_of(key, "author")?),
                        (text("name"), name),
                    ])?));
                }
                bylines.sort_by_key(Value::identity_key);
                holes.insert(
                    "authors".into(),
                    Value::Composite(Composite::list(bylines)?),
                );
            }
            cards.insert(as_entity(value_of(key, "t")?)?, holes);
        }
        rendered.insert(as_entity(value_of(key, "notebook")?)?, cards);
    }
    Ok(rendered)
}

/// What a select of [`notebooks`] or [`authored`] gives, rendered as
/// [`mirrored`] renders a mirror.
fn selected(rows: &[FoldConclusion]) -> anyhow::Result<Rendered> {
    let mut rendered = BTreeMap::new();
    for row in rows {
        let Some(Value::Composite(items)) = row.get("cards") else {
            anyhow::bail!("a notebook with no cards collection");
        };
        let mut cards = BTreeMap::new();
        for item in items.items() {
            let Value::Composite(card) = item else {
                anyhow::bail!("a card is a record");
            };
            let mut holes = Card::new();
            let mut id = None;
            for (name, value) in card.entries() {
                let Value::String(name) = name else {
                    anyhow::bail!("a card's field is named by text");
                };
                if name == "id" {
                    id = Some(as_entity(value)?);
                } else {
                    holes.insert(name.to_string(), value);
                }
            }
            cards.insert(
                id.ok_or_else(|| anyhow::anyhow!("a card with no id"))?,
                holes,
            );
        }
        rendered.insert(row.this().clone(), cards);
    }
    Ok(rendered)
}

/// The first broadcast of `subscription`, a snapshot, as a mirror.
macro_rules! mirror_of {
    ($subscription:expr, $operator:expr) => {
        match $subscription.poll($operator).await? {
            Some(LevelBroadcast::Full(snapshot)) => LevelReplica::new(&snapshot),
            other => anyhow::bail!("a first broadcast that is no snapshot: {other:?}"),
        }
    };
}

/// The one batch `subscription` broadcasts for a commit.
macro_rules! batch_of {
    ($subscription:expr, $operator:expr) => {
        match $subscription.poll($operator).await? {
            Some(LevelBroadcast::Changes(batch)) => batch,
            other => anyhow::bail!("expected a batch of changes, got {other:?}"),
        }
    };
}

async fn commit(branch: &Branch, operator: &Operator, changes: Changes) -> anyhow::Result<()> {
    branch
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(())
}

fn asserting(statements: impl FnOnce(&mut Changes)) -> Changes {
    let mut changes = Changes::new();
    statements(&mut changes);
    changes
}

/// `notebook` titled, and each of `cards` in it, titled `title` and
/// tagged `tags`.
fn notebook_with(changes: &mut Changes, notebook: &Entity, cards: &[(&Entity, &str, &[&str])]) {
    the!("notebook/title")
        .of(notebook.clone())
        .is("Notebook".to_string())
        .assert(changes);
    for (card, title, tags) in cards {
        the!("todo/notebook")
            .of((*card).clone())
            .is(notebook.clone())
            .assert(changes);
        the!("todo/title")
            .of((*card).clone())
            .is(title.to_string())
            .assert(changes);
        for tag in *tags {
            the!("todo/tag")
                .of((*card).clone())
                .is(tag.to_string())
                .assert(changes);
        }
    }
}

/// The key of the card `card` under a notebook.
fn card_key(row: &LevelRow) -> anyhow::Result<Entity> {
    as_entity(value_of(&row.key, "t")?)
}

/// The first poll builds each row of the snapshot once: a notebook of 64
/// cards is 65 rows, not the rows of a batch of asserts dropped for the
/// snapshot and the snapshot's rows again. A later change of one card's
/// tags builds no row, since it is a change of a hole.
#[dialog_common::test]
async fn it_builds_each_row_once_on_the_first_render() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let work = entity("work")?;
    let cards: Vec<Entity> = (0..64)
        .map(|n| entity(&format!("card-{n:02}")))
        .collect::<anyhow::Result<_>>()?;
    let titles: Vec<String> = (0..64).map(|n| format!("Card {n}")).collect();
    let rows: Vec<(&Entity, &str, &[&str])> = cards
        .iter()
        .zip(&titles)
        .map(|(card, title)| (card, title.as_str(), &["todo"][..]))
        .collect();
    commit(
        &branch,
        &operator,
        asserting(|changes| notebook_with(changes, &work, &rows)),
    )
    .await?;
    let mut subscription = branch.subscribe_levels(notebooks()?);
    let mirror = mirror_of!(subscription, &operator);
    assert_eq!(
        mirror
            .rows
            .values()
            .map(|notebook| notebook.children.len())
            .sum::<usize>(),
        64
    );
    assert_eq!(subscription.rows_built(), 65, "each row built once");
    commit(
        &branch,
        &operator,
        asserting(|changes| {
            the!("todo/tag")
                .of(cards[7].clone())
                .is("urgent".to_string())
                .assert(changes)
        }),
    )
    .await?;
    let batch = batch_of!(subscription, &operator);
    assert!(matches!(
        batch.changes.as_slice(),
        [LevelChange::Changed { .. }]
    ));
    assert_eq!(
        subscription.rows_built(),
        65,
        "a changed hole builds no row"
    );
    Ok(())
}

/// One tag added to one of 512 cards in a notebook is one change, at the
/// card's level: the card's `tags` hole with its new value. The notebook
/// is neither reported again nor folded again, and no level is evaluated
/// again whole.
#[dialog_common::test]
async fn it_reports_one_tag_as_one_change_in_a_large_notebook() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let work = entity("work")?;
    let cards: Vec<Entity> = (0..512)
        .map(|n| entity(&format!("card-{n:03}")))
        .collect::<anyhow::Result<_>>()?;
    let titles: Vec<String> = (0..512).map(|n| format!("Card {n}")).collect();
    let rows: Vec<(&Entity, &str, &[&str])> = cards
        .iter()
        .zip(&titles)
        .map(|(card, title)| (card, title.as_str(), &["todo"][..]))
        .collect();
    commit(
        &branch,
        &operator,
        asserting(|changes| notebook_with(changes, &work, &rows)),
    )
    .await?;
    let mut subscription = branch.subscribe_levels(notebooks()?);
    let mut mirror = mirror_of!(subscription, &operator);
    let [outer, inner] = subscription.counts()[..] else {
        anyhow::bail!("two levels");
    };

    let card = &cards[17];
    commit(
        &branch,
        &operator,
        asserting(|changes| {
            the!("todo/tag")
                .of(card.clone())
                .is("urgent".to_string())
                .assert(changes)
        }),
    )
    .await?;
    let batch = batch_of!(subscription, &operator);
    let [
        LevelChange::Changed {
            parents,
            key,
            holes,
        },
    ] = batch.changes.as_slice()
    else {
        anyhow::bail!("one change, got {:?}", batch.changes);
    };
    assert_eq!(parents.len(), 1);
    assert_eq!(as_entity(value_of(&parents[0], "notebook")?)?, work);
    assert_eq!(as_entity(value_of(key, "t")?)?, *card);
    assert_eq!(
        holes,
        &BTreeMap::from([(
            "tags".to_string(),
            Some(Value::Composite(Composite::list([
                text("todo"),
                text("urgent")
            ])?))
        )])
    );
    let [now_outer, now_inner] = subscription.counts()[..] else {
        anyhow::bail!("two levels");
    };
    assert_eq!(
        now_outer.recomputes, outer.recomputes,
        "no level evaluated again"
    );
    assert_eq!(
        now_outer.refolds, outer.refolds,
        "the notebook not folded again"
    );
    assert_eq!(
        now_inner.refolds,
        inner.refolds + 1,
        "the one card folded again"
    );

    mirror.apply(LevelBroadcast::Changes(batch))?;
    let selected_rows = branch
        .query()
        .select(notebooks()?)
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(mirrored(&mirror)?, selected(&selected_rows)?);
    Ok(())
}

/// A card moved from one notebook to another in one commit is a retract
/// under the one and an assert under the other, in one batch and with
/// the same key: what the mount layer makes a move of.
#[dialog_common::test]
async fn it_reports_a_move_between_notebooks_as_a_retract_and_an_assert_in_one_batch()
-> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, work, milk) = (entity("home")?, entity("work")?, entity("milk")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| {
            notebook_with(changes, &home, &[(&milk, "Buy milk", &["errand"])]);
            notebook_with(changes, &work, &[]);
        }),
    )
    .await?;
    let mut subscription = branch.subscribe_levels(notebooks()?);
    let mut mirror = mirror_of!(subscription, &operator);

    commit(
        &branch,
        &operator,
        asserting(|changes| {
            the!("todo/notebook")
                .of(milk.clone())
                .is(home.clone())
                .retract(changes);
            the!("todo/notebook")
                .of(milk.clone())
                .is(work.clone())
                .assert(changes);
        }),
    )
    .await?;
    let batch = batch_of!(subscription, &operator);
    let mut retracted = Vec::new();
    let mut asserted = Vec::new();
    for change in &batch.changes {
        match change {
            LevelChange::Retracted { parents, key } => {
                retracted.push((parents.clone(), key.clone()))
            }
            LevelChange::Asserted { parents, row } => asserted.push((parents.clone(), row.clone())),
            LevelChange::Changed { .. } => {
                anyhow::bail!("a move is no change of holes: {change:?}")
            }
        }
    }
    let [(from, key)] = retracted.as_slice() else {
        anyhow::bail!("one retract, got {retracted:?}");
    };
    let [(to, row)] = asserted.as_slice() else {
        anyhow::bail!("one assert, got {asserted:?}");
    };
    assert_eq!(as_entity(value_of(&from[0], "notebook")?)?, home);
    assert_eq!(as_entity(value_of(&to[0], "notebook")?)?, work);
    assert_eq!(key, &row.key, "one key under both parents");
    assert_eq!(card_key(row)?, milk);

    mirror.apply(LevelBroadcast::Changes(batch))?;
    let selected_rows = branch
        .query()
        .select(notebooks()?)
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(mirrored(&mirror)?, selected(&selected_rows)?);
    Ok(())
}

/// A retitle changes a hole of the card, not its key: it is one
/// `Changed` with the `title` hole, not a retract of one row and an
/// assert of another, which would make a renderer rebuild the card.
#[dialog_common::test]
async fn it_reports_a_retitle_as_one_changed_hole_not_a_new_row() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, milk) = (entity("home")?, entity("milk")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| notebook_with(changes, &home, &[(&milk, "Buy milk", &[])])),
    )
    .await?;
    let mut subscription = branch.subscribe_levels(notebooks()?);
    let mut mirror = mirror_of!(subscription, &operator);

    commit(
        &branch,
        &operator,
        asserting(|changes| {
            the!("todo/title")
                .of(milk.clone())
                .is("Buy milk".to_string())
                .retract(changes);
            the!("todo/title")
                .of(milk.clone())
                .is("Buy oat milk".to_string())
                .assert(changes);
        }),
    )
    .await?;
    let batch = batch_of!(subscription, &operator);
    let [LevelChange::Changed { key, holes, .. }] = batch.changes.as_slice() else {
        anyhow::bail!("one change of holes, got {:?}", batch.changes);
    };
    assert_eq!(as_entity(value_of(key, "t")?)?, milk);
    assert_eq!(
        holes,
        &BTreeMap::from([("title".to_string(), Some(text("Buy oat milk")))])
    );
    mirror.apply(LevelBroadcast::Changes(batch))?;
    let selected_rows = branch
        .query()
        .select(notebooks()?)
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(mirrored(&mirror)?, selected(&selected_rows)?);
    Ok(())
}

/// A card in two notebooks retitled is one `Changed` of its `title` under
/// each notebook, with one key.
#[dialog_common::test]
async fn it_reports_a_retitle_of_a_shared_card_under_each_parent() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, work, shared) = (entity("home")?, entity("work")?, entity("shared")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| {
            notebook_with(changes, &home, &[(&shared, "Plan", &["both"])]);
            notebook_with(changes, &work, &[(&shared, "Plan", &[])]);
        }),
    )
    .await?;
    let mut subscription = branch.subscribe_levels(notebooks()?);
    let mut mirror = mirror_of!(subscription, &operator);

    commit(
        &branch,
        &operator,
        asserting(|changes| {
            the!("todo/title")
                .of(shared.clone())
                .is("Plan".to_string())
                .retract(changes);
            the!("todo/title")
                .of(shared.clone())
                .is("Plan it".to_string())
                .assert(changes);
        }),
    )
    .await?;
    let batch = batch_of!(subscription, &operator);
    let mut under = BTreeMap::new();
    for change in &batch.changes {
        let LevelChange::Changed {
            parents,
            key,
            holes,
        } = change
        else {
            anyhow::bail!("only changes of holes, got {change:?}");
        };
        assert_eq!(as_entity(value_of(key, "t")?)?, shared);
        assert_eq!(
            holes,
            &BTreeMap::from([("title".to_string(), Some(text("Plan it")))])
        );
        under.insert(as_entity(value_of(&parents[0], "notebook")?)?, key.clone());
    }
    assert_eq!(under.keys().cloned().collect::<Vec<_>>(), vec![home, work]);
    mirror.apply(LevelBroadcast::Changes(batch))?;
    let selected_rows = branch
        .query()
        .select(notebooks()?)
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(mirrored(&mirror)?, selected(&selected_rows)?);
    Ok(())
}

/// The seed of [`authored`]: card one in home with Ann and Bob, card
/// shared in home and work with Ann, card three in work with no author.
fn authored_seed(changes: &mut Changes, home: &Entity, work: &Entity) -> anyhow::Result<()> {
    let (one, shared, three) = (entity("one")?, entity("shared")?, entity("three")?);
    let (ann, bob) = (entity("ann")?, entity("bob")?);
    notebook_with(
        changes,
        home,
        &[(&one, "One", &[]), (&shared, "Shared", &[])],
    );
    notebook_with(
        changes,
        work,
        &[(&shared, "Shared", &[]), (&three, "Three", &[])],
    );
    for (card, author) in [(&one, &ann), (&one, &bob), (&shared, &ann)] {
        the!("todo/author")
            .of(card.clone())
            .is(author.clone())
            .assert(changes);
    }
    for (author, name) in [(&ann, "Ann"), (&bob, "Bob")] {
        the!("author/name")
            .of(author.clone())
            .is(name.to_string())
            .assert(changes);
    }
    Ok(())
}

/// An author on two cards renamed is one `Changed` of the byline's `name`
/// under each card under each notebook it is in: under (home, one),
/// (home, shared) and (work, shared).
#[dialog_common::test]
async fn it_reports_a_rename_of_a_shared_author_under_each_card() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, work, ann) = (entity("home")?, entity("work")?, entity("ann")?);
    let mut seed = Changes::new();
    authored_seed(&mut seed, &home, &work)?;
    commit(&branch, &operator, seed).await?;
    let mut subscription = branch.subscribe_levels(authored()?);
    let mut mirror = mirror_of!(subscription, &operator);

    commit(
        &branch,
        &operator,
        asserting(|changes| {
            the!("author/name")
                .of(ann.clone())
                .is("Ann".to_string())
                .retract(changes);
            the!("author/name")
                .of(ann.clone())
                .is("Anne".to_string())
                .assert(changes);
        }),
    )
    .await?;
    let batch = batch_of!(subscription, &operator);
    let mut paths = Vec::new();
    for change in &batch.changes {
        let LevelChange::Changed {
            parents,
            key,
            holes,
        } = change
        else {
            anyhow::bail!("only changes of holes, got {change:?}");
        };
        assert_eq!(as_entity(value_of(key, "author")?)?, ann);
        assert_eq!(
            holes,
            &BTreeMap::from([("name".to_string(), Some(text("Anne")))])
        );
        let [notebook, card] = parents.as_slice() else {
            anyhow::bail!("a byline under a notebook and a card, got {parents:?}");
        };
        paths.push((
            as_entity(value_of(notebook, "notebook")?)?,
            as_entity(value_of(card, "t")?)?,
        ));
    }
    paths.sort();
    assert_eq!(
        paths,
        vec![
            (home.clone(), entity("one")?),
            (home, entity("shared")?),
            (work, entity("shared")?),
        ]
    );
    mirror.apply(LevelBroadcast::Changes(batch))?;
    let selected_rows = branch
        .query()
        .select(authored()?)
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(mirrored(&mirror)?, selected(&selected_rows)?);
    Ok(())
}

/// A repeat nested under a repeat, authors per card per notebook, kept
/// by per-level changes: a receiver that holds the first snapshot and
/// applies each batch holds what a select gives after each of an author
/// added, a shared author renamed, a card moved between notebooks in one
/// commit, an author taken away and a card taken out of one of its two
/// notebooks, and no commit evaluates a level again whole.
#[dialog_common::test]
async fn it_reports_a_repeat_nested_under_a_repeat() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, work) = (entity("home")?, entity("work")?);
    let (one, shared, three) = (entity("one")?, entity("shared")?, entity("three")?);
    let (ann, bob) = (entity("ann")?, entity("bob")?);
    let mut seed = Changes::new();
    authored_seed(&mut seed, &home, &work)?;
    commit(&branch, &operator, seed).await?;
    let mut subscription = branch.subscribe_levels(authored()?);
    let mut mirror = mirror_of!(subscription, &operator);
    let levels = |subscription: &super::LevelSubscription<
        AttributeQuery,
        Fold<ConceptQuery, Fold<PremiseQuery, PremiseQuery>>,
    >| {
        subscription
            .counts()
            .iter()
            .map(|level| level.recomputes)
            .collect::<Vec<_>>()
    };
    let first = levels(&subscription);

    let steps: Vec<(&str, Changes)> = vec![
        (
            "an author added",
            asserting(|changes| {
                the!("todo/author")
                    .of(three.clone())
                    .is(bob.clone())
                    .assert(changes)
            }),
        ),
        (
            "a shared author renamed",
            asserting(|changes| {
                the!("author/name")
                    .of(ann.clone())
                    .is("Ann".to_string())
                    .retract(changes);
                the!("author/name")
                    .of(ann.clone())
                    .is("Anne".to_string())
                    .assert(changes);
            }),
        ),
        (
            "a card moved",
            asserting(|changes| {
                the!("todo/notebook")
                    .of(one.clone())
                    .is(home.clone())
                    .retract(changes);
                the!("todo/notebook")
                    .of(one.clone())
                    .is(work.clone())
                    .assert(changes);
            }),
        ),
        (
            "an author taken away",
            asserting(|changes| {
                the!("todo/author")
                    .of(one.clone())
                    .is(bob.clone())
                    .retract(changes)
            }),
        ),
        (
            "a shared card taken out of one notebook",
            asserting(|changes| {
                the!("todo/notebook")
                    .of(shared.clone())
                    .is(home.clone())
                    .retract(changes)
            }),
        ),
    ];
    for (step, changes) in steps {
        commit(&branch, &operator, changes).await?;
        let broadcast = subscription
            .poll(&operator)
            .await?
            .ok_or_else(|| anyhow::anyhow!("{step}: nothing broadcast"))?;
        mirror.apply(broadcast)?;
        let selected_rows = branch
            .query()
            .select(authored()?)
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(mirrored(&mirror)?, selected(&selected_rows)?, "{step}");
        assert_eq!(
            levels(&subscription),
            first,
            "{step}: no level evaluated again"
        );
    }
    Ok(())
}

/// The first broadcast is a snapshot at generation 0, and each later one
/// is a batch from the generation before it to the one after.
#[dialog_common::test]
async fn it_advances_the_generation_by_one_per_batch() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, milk) = (entity("home")?, entity("milk")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| notebook_with(changes, &home, &[(&milk, "Buy milk", &[])])),
    )
    .await?;
    let mut subscription = branch.subscribe_levels(notebooks()?);
    let mirror = mirror_of!(subscription, &operator);
    assert_eq!(mirror.generation(), 0);
    for (n, tag) in ["one", "two", "three"].into_iter().enumerate() {
        commit(
            &branch,
            &operator,
            asserting(|changes| {
                the!("todo/tag")
                    .of(milk.clone())
                    .is(tag.to_string())
                    .assert(changes)
            }),
        )
        .await?;
        let batch = batch_of!(subscription, &operator);
        assert_eq!((batch.from, batch.to), (n as u64, n as u64 + 1));
    }
    assert!(
        subscription.poll(&operator).await?.is_none(),
        "nothing moved"
    );
    assert_eq!(subscription.state()?.generation, 3);
    Ok(())
}

/// A subscription is named by the hash of the nested fold it stands for:
/// two subscriptions of one fold share the name, one of another fold has
/// another, and every snapshot and batch carries it.
#[dialog_common::test]
async fn it_names_a_subscription_by_its_query() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, milk) = (entity("home")?, entity("milk")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| notebook_with(changes, &home, &[(&milk, "Buy milk", &[])])),
    )
    .await?;
    let mut first = branch.subscribe_levels(notebooks()?);
    let second = branch.subscribe_levels(notebooks()?);
    let other = branch.subscribe_levels(authored()?);
    assert!(
        first.query().is_some(),
        "a nested fold of attribute and concept queries is named"
    );
    assert_eq!(first.query(), second.query());
    assert_ne!(first.query(), other.query());
    let Some(LevelBroadcast::Full(snapshot)) = first.poll(&operator).await? else {
        anyhow::bail!("a first snapshot");
    };
    assert_eq!(snapshot.query.as_ref(), first.query());
    commit(
        &branch,
        &operator,
        asserting(|changes| {
            the!("todo/tag")
                .of(milk.clone())
                .is("errand".to_string())
                .assert(changes)
        }),
    )
    .await?;
    let batch = batch_of!(first, &operator);
    assert_eq!(batch.query.as_ref(), first.query());
    Ok(())
}

/// A consumer that joins, or joins again, takes the snapshot the
/// subscription holds with its generation and its lineage, not a lineage
/// of its own, and the next batch continues from it: the consumer that
/// joined late and the one that held every batch end in one state.
#[dialog_common::test]
async fn it_continues_from_the_snapshot_a_consumer_joins_with() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, milk) = (entity("home")?, entity("milk")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| notebook_with(changes, &home, &[(&milk, "Buy milk", &[])])),
    )
    .await?;
    let mut subscription = branch.subscribe_levels(notebooks()?);
    let mut early = mirror_of!(subscription, &operator);
    for tag in ["one", "two"] {
        commit(
            &branch,
            &operator,
            asserting(|changes| {
                the!("todo/tag")
                    .of(milk.clone())
                    .is(tag.to_string())
                    .assert(changes)
            }),
        )
        .await?;
        early.apply(LevelBroadcast::Changes(batch_of!(subscription, &operator)))?;
    }
    let joined = subscription.state()?;
    assert_eq!(Some(joined.lineage), subscription.lineage());
    assert_ne!(
        joined.lineage,
        Lineage::begin(joined.query.as_ref(), &joined.rows),
        "a joiner continues the producer's lineage, it does not begin one"
    );
    let mut late = LevelReplica::new(&joined);
    assert_eq!(late.generation(), 2);
    assert_eq!(late, early);
    commit(
        &branch,
        &operator,
        asserting(|changes| {
            the!("todo/tag")
                .of(milk.clone())
                .is("three".to_string())
                .assert(changes)
        }),
    )
    .await?;
    let batch = batch_of!(subscription, &operator);
    assert_eq!(batch.from, 2);
    assert_eq!(batch.from_lineage, late.lineage());
    early.apply(LevelBroadcast::Changes(batch.clone()))?;
    late.apply(LevelBroadcast::Changes(batch))?;
    assert_eq!(late, early);
    Ok(())
}

/// Each to-do's size summed per notebook card: an integer `sum`, which
/// fails a fold whose sizes overflow.
fn sized() -> anyhow::Result<Fold<AttributeQuery, Fold<ConceptQuery, ConceptQuery>>> {
    let card = concept(
        serde_json::json!({
            "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" }
        }),
        &[("notebook", "notebook")],
    )?;
    let sizes = concept(
        serde_json::json!({
            "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
            "size": { "the": "todo/size", "as": "natural:", "cardinality": "many" }
        }),
        &[("notebook", "notebook"), ("size", "size")],
    )?;
    let cards = Fold::new(
        card,
        sizes,
        Reduce::new(
            vec!["t".into(), "notebook".into()],
            vec![ReduceEntry::new("size", Aggregator::Sum, Term::var("size"))],
        ),
    )
    .with_projection(
        "card",
        MapPattern::new([
            (text("id"), Term::var("t").into()),
            (text("size"), Term::var("size").into()),
        ])?,
    )?;
    Ok(Fold::new(
        titled_notebooks(),
        cards,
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

/// A poll that fails is not a broadcast. The next poll that succeeds
/// reseeds: it broadcasts the full snapshot the subscription holds, at
/// the next generation, and a later poll is a batch from it again.
#[dialog_common::test]
async fn it_reseeds_after_a_failed_batch() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, milk) = (entity("home")?, entity("milk")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| {
            notebook_with(changes, &home, &[(&milk, "Buy milk", &[])]);
            the!("todo/size").of(milk.clone()).is(1u128).assert(changes);
        }),
    )
    .await?;
    let mut subscription = branch.subscribe_levels(sized()?);
    let mut mirror = mirror_of!(subscription, &operator);
    let first = mirror.lineage();
    let huge = u128::MAX;
    commit(
        &branch,
        &operator,
        asserting(|changes| the!("todo/size").of(milk.clone()).is(huge).assert(changes)),
    )
    .await?;
    let failed = subscription.poll(&operator).await;
    assert!(
        matches!(&failed, Err(EvaluationError::Reduce { field, .. }) if field == "size"),
        "{failed:?}"
    );
    commit(
        &branch,
        &operator,
        asserting(|changes| the!("todo/size").of(milk.clone()).is(huge).retract(changes)),
    )
    .await?;
    let reseed = subscription
        .poll(&operator)
        .await?
        .ok_or_else(|| anyhow::anyhow!("a reseed"))?;
    let LevelBroadcast::Full(snapshot) = &reseed else {
        anyhow::bail!("a snapshot after a failed poll, got {reseed:?}");
    };
    assert_eq!(snapshot.generation, 1);
    assert_eq!(
        snapshot.lineage, first,
        "a reseed begins a lineage of its rows, which are the first rows again"
    );
    mirror.apply(reseed)?;
    commit(
        &branch,
        &operator,
        asserting(|changes| the!("todo/size").of(milk.clone()).is(2u128).assert(changes)),
    )
    .await?;
    let batch = batch_of!(subscription, &operator);
    assert_eq!((batch.from, batch.to), (1, 2));
    mirror.apply(LevelBroadcast::Changes(batch))?;
    let held = mirror
        .rows()
        .values()
        .next()
        .and_then(|notebook| notebook.children.values().next())
        .and_then(|card| card.holes.get("size").cloned().flatten());
    assert_eq!(held, Some(Value::UnsignedInt(3)));
    Ok(())
}

/// Tag `card` with `tag` on `branch`.
async fn tagged(
    branch: &Branch,
    operator: &Operator,
    card: &Entity,
    tag: &str,
) -> anyhow::Result<()> {
    commit(
        branch,
        operator,
        asserting(|changes| {
            the!("todo/tag")
                .of(card.clone())
                .is(tag.to_string())
                .assert(changes)
        }),
    )
    .await
}

/// A lineage begins with the rows of a snapshot and the subscription's
/// name: two subscriptions of one fold over equal rows begin at one
/// lineage, over other rows or of another fold at another.
#[dialog_common::test]
async fn it_begins_a_lineage_from_the_rows_and_the_query() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, milk) = (entity("home")?, entity("milk")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| notebook_with(changes, &home, &[(&milk, "Buy milk", &[])])),
    )
    .await?;
    let mut first = branch.subscribe_levels(notebooks()?);
    let mut second = branch.subscribe_levels(notebooks()?);
    let mut other = branch.subscribe_levels(authored()?);
    let (first, second, other) = (
        mirror_of!(first, &operator),
        mirror_of!(second, &operator),
        mirror_of!(other, &operator),
    );
    assert_eq!(first.lineage(), second.lineage());
    assert_ne!(first.lineage(), other.lineage(), "another fold");
    tagged(&branch, &operator, &milk, "errand").await?;
    let mut later = branch.subscribe_levels(notebooks()?);
    let later = mirror_of!(later, &operator);
    assert_ne!(first.lineage(), later.lineage(), "other rows");
    Ok(())
}

/// A replica refuses a batch that does not continue the generation and
/// the lineage it holds, one skipped or one applied twice, with
/// `OtherHistory`, and holds what it held.
#[dialog_common::test]
async fn it_refuses_a_batch_from_a_lineage_it_does_not_hold() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, milk) = (entity("home")?, entity("milk")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| notebook_with(changes, &home, &[(&milk, "Buy milk", &[])])),
    )
    .await?;
    let mut subscription = branch.subscribe_levels(notebooks()?);
    let mut replica = mirror_of!(subscription, &operator);
    tagged(&branch, &operator, &milk, "one").await?;
    let one = batch_of!(subscription, &operator);
    tagged(&branch, &operator, &milk, "two").await?;
    let two = batch_of!(subscription, &operator);

    let held = replica.clone();
    let skipped = replica.apply(LevelBroadcast::Changes(two.clone()));
    assert!(
        matches!(
            skipped,
            Err(LevelRefused::OtherHistory {
                generation: 0,
                from: 1,
                ..
            })
        ),
        "{skipped:?}"
    );
    assert_eq!(replica, held, "a refused batch changes nothing");

    replica.apply(LevelBroadcast::Changes(one.clone()))?;
    let held = replica.clone();
    let again = replica.apply(LevelBroadcast::Changes(one));
    assert!(
        matches!(
            again,
            Err(LevelRefused::OtherHistory {
                generation: 1,
                from: 0,
                ..
            })
        ),
        "{again:?}"
    );
    assert_eq!(replica, held, "a refused batch changes nothing");
    replica.apply(LevelBroadcast::Changes(two))?;
    assert_eq!(replica.generation(), 2);
    Ok(())
}

/// A replica refuses a batch whose changes do not make the lineage it
/// names, with `Unverified`, and holds what it held.
#[dialog_common::test]
async fn it_refuses_a_batch_whose_changes_do_not_make_its_lineage() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, milk) = (entity("home")?, entity("milk")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| notebook_with(changes, &home, &[(&milk, "Buy milk", &[])])),
    )
    .await?;
    let mut subscription = branch.subscribe_levels(notebooks()?);
    let mut replica = mirror_of!(subscription, &operator);
    commit(
        &branch,
        &operator,
        asserting(|changes| {
            the!("todo/title")
                .of(milk.clone())
                .is("Buy milk".to_string())
                .retract(changes);
            the!("todo/title")
                .of(milk.clone())
                .is("Buy oat milk".to_string())
                .assert(changes);
        }),
    )
    .await?;
    let batch = batch_of!(subscription, &operator);
    let mut altered = batch.clone();
    let Some(LevelChange::Changed { holes, .. }) = altered.changes.first_mut() else {
        anyhow::bail!("a retitle is a changed hole: {:?}", batch.changes);
    };
    holes.insert("title".into(), Some(text("Buy rice")));
    let held = replica.clone();
    let refused = replica.apply(LevelBroadcast::Changes(altered));
    assert!(
        matches!(refused, Err(LevelRefused::Unverified { named, .. }) if named == batch.to_lineage),
        "{refused:?}"
    );
    assert_eq!(replica, held, "a refused batch changes nothing");
    replica.apply(LevelBroadcast::Changes(batch))?;
    Ok(())
}

/// Two producers that begin with equal rows and then make different
/// batches are at one generation and two lineages: a replica that holds
/// the one's history, by every batch or by joining with its state,
/// refuses the other's next batch with `OtherHistory`, though its
/// generation is the one held, and takes its own producer's.
#[dialog_common::test]
async fn it_refuses_a_batch_of_another_history_at_the_same_generation() -> anyhow::Result<()> {
    let (home, milk) = (entity("home")?, entity("milk")?);
    let mut producers = Vec::new();
    for _ in 0..2 {
        let (operator, branch) = opened().await?;
        commit(
            &branch,
            &operator,
            asserting(|changes| notebook_with(changes, &home, &[(&milk, "Buy milk", &[])])),
        )
        .await?;
        let subscription = branch.subscribe_levels(notebooks()?);
        producers.push((operator, branch, subscription));
    }
    let [
        (ann_operator, ann_branch, ann),
        (bob_operator, bob_branch, bob),
    ] = &mut producers[..]
    else {
        anyhow::bail!("two producers");
    };
    let mut replica = mirror_of!(ann, &*ann_operator);
    let theirs = mirror_of!(bob, &*bob_operator);
    assert_eq!(
        replica.lineage(),
        theirs.lineage(),
        "equal rows begin at one lineage"
    );

    tagged(ann_branch, ann_operator, &milk, "errand").await?;
    replica.apply(LevelBroadcast::Changes(batch_of!(ann, &*ann_operator)))?;
    tagged(bob_branch, bob_operator, &milk, "chore").await?;
    let _ = batch_of!(bob, &*bob_operator);
    let mut joined = LevelReplica::new(&ann.state()?);
    assert_eq!(joined, replica);

    for (branch, operator) in [
        (&*ann_branch, &*ann_operator),
        (&*bob_branch, &*bob_operator),
    ] {
        tagged(branch, operator, &milk, "weekly").await?;
    }
    let ours = batch_of!(ann, &*ann_operator);
    let other = batch_of!(bob, &*bob_operator);
    assert_eq!((other.from, other.to), (1, 2));
    for held in [&mut replica, &mut joined] {
        let before = held.clone();
        let refused = held.apply(LevelBroadcast::Changes(other.clone()));
        assert!(
            matches!(
                refused,
                Err(LevelRefused::OtherHistory {
                    generation: 1,
                    from: 1,
                    ..
                })
            ),
            "{refused:?}"
        );
        assert_eq!(*held, before, "a refused batch changes nothing");
        held.apply(LevelBroadcast::Changes(ours.clone()))?;
    }
    assert_eq!(replica, joined);
    Ok(())
}

/// Two producers that begin with equal rows and make equal batches are
/// at one lineage: a replica takes the batches of either.
#[dialog_common::test]
async fn it_takes_equal_batches_of_equal_histories_from_either_producer() -> anyhow::Result<()> {
    let (home, milk) = (entity("home")?, entity("milk")?);
    let mut producers = Vec::new();
    for _ in 0..2 {
        let (operator, branch) = opened().await?;
        commit(
            &branch,
            &operator,
            asserting(|changes| notebook_with(changes, &home, &[(&milk, "Buy milk", &[])])),
        )
        .await?;
        let subscription = branch.subscribe_levels(notebooks()?);
        producers.push((operator, branch, subscription));
    }
    let [
        (ann_operator, ann_branch, ann),
        (bob_operator, bob_branch, bob),
    ] = &mut producers[..]
    else {
        anyhow::bail!("two producers");
    };
    let mut replica = mirror_of!(ann, &*ann_operator);
    let _ = mirror_of!(bob, &*bob_operator);
    for (n, tag) in ["one", "two"].into_iter().enumerate() {
        for (branch, operator) in [
            (&*ann_branch, &*ann_operator),
            (&*bob_branch, &*bob_operator),
        ] {
            tagged(branch, operator, &milk, tag).await?;
        }
        let ours = batch_of!(ann, &*ann_operator);
        let theirs = batch_of!(bob, &*bob_operator);
        assert_eq!(ours.to_lineage, theirs.to_lineage);
        let taken = if n == 0 { theirs } else { ours };
        replica.apply(LevelBroadcast::Changes(taken))?;
    }
    assert_eq!(replica.lineage(), bob.state()?.lineage);
    assert_eq!(replica, LevelReplica::new(&bob.state()?));
    Ok(())
}

/// Each level has one child level: two repeats side by side under one
/// card, its tags and its bylines, are two nested folds and two level
/// subscriptions over the same notebooks, each named apart. A tag added
/// is a change of the one and nothing of the other; an author renamed is
/// a change of the other and nothing of the one, and each change's
/// parents are one key per level above it in its own chain.
#[dialog_common::test]
async fn it_keeps_sibling_repeats_as_separate_subscriptions() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, work) = (entity("home")?, entity("work")?);
    let (one, ann) = (entity("one")?, entity("ann")?);
    let mut seed = Changes::new();
    authored_seed(&mut seed, &home, &work)?;
    commit(&branch, &operator, seed).await?;
    let mut tags = branch.subscribe_levels(notebooks()?);
    let mut bylines = branch.subscribe_levels(authored()?);
    assert_ne!(tags.query(), bylines.query());
    let _ = mirror_of!(tags, &operator);
    let _ = mirror_of!(bylines, &operator);

    tagged(&branch, &operator, &one, "errand").await?;
    let batch = batch_of!(tags, &operator);
    let [LevelChange::Changed { parents, key, .. }] = &batch.changes[..] else {
        anyhow::bail!("a tag is one changed card: {:?}", batch.changes);
    };
    assert_eq!(parents.len(), 1, "a card's parents are its notebook");
    assert_eq!(value_of(key, "t")?, Value::Entity(one.clone()));
    assert!(
        bylines.poll(&operator).await?.is_none(),
        "a tag is nothing of the bylines' chain"
    );

    commit(
        &branch,
        &operator,
        asserting(|changes| {
            the!("author/name")
                .of(ann.clone())
                .is("Ann".to_string())
                .retract(changes);
            the!("author/name")
                .of(ann.clone())
                .is("Anne".to_string())
                .assert(changes);
        }),
    )
    .await?;
    let batch = batch_of!(bylines, &operator);
    assert!(!batch.changes.is_empty());
    for change in &batch.changes {
        let LevelChange::Changed { parents, .. } = change else {
            anyhow::bail!("a rename changes bylines: {change:?}");
        };
        assert_eq!(
            parents.len(),
            2,
            "a byline's parents are its notebook and card"
        );
    }
    assert!(
        tags.poll(&operator).await?.is_none(),
        "a rename is nothing of the tags' chain"
    );
    Ok(())
}

/// A rule that derives `twin/deduced` from `twin/source`: nothing a
/// notebook of cards reads.
fn unrelated_rule() -> anyhow::Result<DeductiveRule> {
    let field = |the: &str| serde_json::json!({ "the": the, "cardinality": "many" });
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "value": field("twin/deduced") } },
        "when": [{
            "assert": { "with": { "value": field("twin/source") } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "value" } }
            }
        }]
    }))?;
    Ok(rule.compile()?)
}

/// What is laid over a level subscription is part of its name: two level
/// subscriptions of one fold, one with a rule laid that changes none of
/// its rows, are named apart and begin different lineages over equal
/// rows, so a batch of the one does not apply to a replica of the other.
/// A rule laid after the first poll makes the next broadcast a snapshot
/// that begins a lineage under the new name.
#[dialog_common::test]
async fn it_names_a_level_subscription_by_its_fold_and_what_is_laid() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, milk) = (entity("home")?, entity("milk")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| notebook_with(changes, &home, &[(&milk, "Buy milk", &[])])),
    )
    .await?;
    let mut bare = branch.subscribe_levels(notebooks()?);
    let mut laid = branch
        .subscribe_levels(notebooks()?)
        .with(unrelated_rule()?);
    assert_ne!(bare.query(), laid.query());
    let mut changes = Changes::new();
    unrelated_rule()?.assert(&mut changes);
    let writes = super::super::super::laid_writes(&changes)
        .ok_or_else(|| anyhow::anyhow!("a rule's writes encode"))?;
    assert_eq!(
        laid.query().cloned(),
        bare.query()
            .map(|query| query.laid(writes.iter().map(Vec::as_slice))),
        "a level subscription is named by its fold's hash and what is laid"
    );
    let bare_replica = mirror_of!(bare, &operator);
    let mut laid_replica = mirror_of!(laid, &operator);
    assert_eq!(
        bare_replica.rows(),
        laid_replica.rows(),
        "the rule changes no row"
    );
    assert_ne!(bare_replica.lineage(), laid_replica.lineage());

    tagged(&branch, &operator, &milk, "errand").await?;
    let theirs = batch_of!(bare, &operator);
    let refused = laid_replica.apply(LevelBroadcast::Changes(theirs));
    assert!(
        matches!(refused, Err(LevelRefused::OtherHistory { .. })),
        "{refused:?}"
    );

    let named = bare.query().cloned();
    let before = bare.lineage();
    let mut relaid = bare.with(unrelated_rule()?);
    assert_ne!(relaid.query().cloned(), named);
    let Some(LevelBroadcast::Full(snapshot)) = relaid.poll(&operator).await? else {
        anyhow::bail!("a rule laid after a poll reseeds");
    };
    assert_eq!(snapshot.query.as_ref(), relaid.query());
    assert_ne!(Some(snapshot.lineage), before);
    assert_eq!(
        snapshot.lineage,
        Lineage::begin(relaid.query(), &snapshot.rows),
        "the snapshot begins a lineage under the new name"
    );
    Ok(())
}

/// The title hole of the card `card` under the notebook `notebook` in
/// what `replica` holds.
fn held_title(replica: &LevelReplica, notebook: &Entity, card: &Entity) -> anyhow::Result<Value> {
    for (key, row) in replica.rows() {
        if value_of(key, "notebook")? != Value::Entity(notebook.clone()) {
            continue;
        }
        for (key, held) in &row.children {
            if value_of(key, "t")? == Value::Entity(card.clone()) {
                return held
                    .holes
                    .get("title")
                    .cloned()
                    .flatten()
                    .ok_or_else(|| anyhow::anyhow!("a card with no title"));
            }
        }
    }
    anyhow::bail!("{card} is not held under {notebook}")
}

/// Two chains of one view polled one after the other, with a commit
/// landing between the two polls: the round's stamp moves, so the round
/// is not a frame; polling both again, the next round begins and ends at
/// one stamp, and what both rounds broadcast, applied per chain in
/// order, is the commit everywhere.
#[dialog_common::test]
async fn it_completes_a_frame_when_a_commit_lands_between_two_chains() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, work) = (entity("home")?, entity("work")?);
    let one = entity("one")?;
    let mut seed = Changes::new();
    authored_seed(&mut seed, &home, &work)?;
    commit(&branch, &operator, seed).await?;
    let mut tags = branch.subscribe_levels(notebooks()?);
    let mut bylines = branch.subscribe_levels(authored()?);
    let mut tags_replica = mirror_of!(tags, &operator);
    let mut bylines_replica = mirror_of!(bylines, &operator);

    let before = tags.stamp();
    let mut frame = Vec::new();
    frame.push((0, tags.poll(&operator).await?));
    commit(
        &branch,
        &operator,
        asserting(|changes| {
            the!("todo/title")
                .of(one.clone())
                .is("One".to_string())
                .retract(changes);
            the!("todo/title")
                .of(one.clone())
                .is("Uno".to_string())
                .assert(changes);
        }),
    )
    .await?;
    frame.push((1, bylines.poll(&operator).await?));
    let after = tags.stamp();
    assert_ne!(before, after, "a commit landed during the round");
    assert!(
        frame[0].1.is_none(),
        "the first chain read before the commit"
    );
    assert!(frame[1].1.is_some(), "the second chain read after it");

    let before = tags.stamp();
    frame.push((0, tags.poll(&operator).await?));
    frame.push((1, bylines.poll(&operator).await?));
    assert_eq!(before, tags.stamp(), "the second round reads one state");
    assert_eq!(bylines.stamp(), tags.stamp());

    for (chain, broadcast) in frame {
        if let Some(broadcast) = broadcast {
            match chain {
                0 => tags_replica.apply(broadcast)?,
                _ => bylines_replica.apply(broadcast)?,
            }
        }
    }
    for replica in [&tags_replica, &bylines_replica] {
        assert_eq!(held_title(replica, &home, &one)?, text("Uno"));
    }
    Ok(())
}

/// A batch from what `replica` holds to the lineage `changes` make: it
/// passes the lineage check, so a refusal is for placing alone.
fn continuing(replica: &LevelReplica, changes: Vec<LevelChange>) -> LevelBatch {
    let from_lineage = replica.lineage();
    LevelBatch {
        query: None,
        from: replica.generation(),
        to: replica.generation() + 1,
        to_lineage: from_lineage.after(&changes),
        from_lineage,
        changes,
    }
}

/// A key no row has.
fn unheld() -> RowKey {
    RowKey {
        bytes: vec![0xff],
        values: Vec::new(),
    }
}

/// A batch that continues what a replica holds but does not place is
/// refused with `Misplaced`, and the replica holds what it held, for each
/// reason: a change under a parent not held, a change or a retract of a
/// row not held, an assert of a row held, and a second change of one row.
/// A batch built the same way that places is taken.
#[dialog_common::test]
async fn it_refuses_a_batch_that_does_not_place() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, milk) = (entity("home")?, entity("milk")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| notebook_with(changes, &home, &[(&milk, "Buy milk", &[])])),
    )
    .await?;
    let mut subscription = branch.subscribe_levels(notebooks()?);
    let replica = mirror_of!(subscription, &operator);
    let (notebook, row) = replica
        .rows()
        .iter()
        .next()
        .ok_or_else(|| anyhow::anyhow!("a notebook"))?;
    let card = row
        .children
        .keys()
        .next()
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("a card"))?;
    let notebook = notebook.clone();
    let retitled = |title: &str| BTreeMap::from([("title".to_string(), Some(text(title)))]);
    let cases: Vec<(&str, Vec<LevelChange>)> = vec![
        (
            "under a parent not held",
            vec![LevelChange::Changed {
                parents: vec![unheld()],
                key: card.clone(),
                holes: retitled("Buy oat milk"),
            }],
        ),
        (
            "a change of a row not held",
            vec![LevelChange::Changed {
                parents: vec![notebook.clone()],
                key: unheld(),
                holes: retitled("Buy oat milk"),
            }],
        ),
        (
            "a retract of a row not held",
            vec![LevelChange::Retracted {
                parents: vec![notebook.clone()],
                key: unheld(),
            }],
        ),
        (
            "an assert of a row held",
            vec![LevelChange::Asserted {
                parents: vec![notebook.clone()],
                row: LevelRow {
                    key: card.clone(),
                    holes: BTreeMap::new(),
                    children: Vec::new(),
                },
            }],
        ),
        (
            "a second change of one row",
            vec![
                LevelChange::Changed {
                    parents: vec![notebook.clone()],
                    key: card.clone(),
                    holes: retitled("Buy oat milk"),
                },
                LevelChange::Changed {
                    parents: vec![notebook.clone()],
                    key: card.clone(),
                    holes: retitled("Buy rice milk"),
                },
            ],
        ),
    ];
    for (reason, changes) in cases {
        let mut held = replica.clone();
        let refused = held.apply(LevelBroadcast::Changes(continuing(&replica, changes)));
        assert!(
            matches!(refused, Err(LevelRefused::Misplaced { .. })),
            "{reason}: {refused:?}"
        );
        assert_eq!(held, replica, "{reason}: a refused batch changes nothing");
    }

    let mut taken = replica.clone();
    taken.apply(LevelBroadcast::Changes(continuing(
        &replica,
        vec![LevelChange::Changed {
            parents: vec![notebook],
            key: card,
            holes: retitled("Buy oat milk"),
        }],
    )))?;
    assert_eq!(taken.generation(), replica.generation() + 1);
    Ok(())
}

/// A level subscription through a stack reads the stack's layers: a tag
/// written into its `session:` layer arrives as a batch, and the mirror
/// equals the stack's own select.
#[dialog_common::test]
async fn it_reports_a_change_in_a_stack_session_layer() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, milk) = (entity("home")?, entity("milk")?);
    commit(
        &branch,
        &operator,
        asserting(|changes| notebook_with(changes, &home, &[(&milk, "Buy milk", &[])])),
    )
    .await?;
    let stack: Stack = branch.stack().perform(&operator).await?;
    let mut subscription = stack.levels_subscription(notebooks()?);
    let mut mirror = mirror_of!(subscription, &operator);

    let tag = AttributeStatement {
        the: AttributeRelation::from(
            "todo/tag"
                .parse::<dialog_corpus::Relation>()
                .map_err(|error| anyhow::anyhow!("{error}"))?,
        ),
        of: milk.clone(),
        is: text("errand"),
        cause: None,
        cardinality: None,
    };
    stack
        .transaction()
        .assert(tag.at(session_layer()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let batch = batch_of!(subscription, &operator);
    assert!(
        matches!(&batch.changes[..], [LevelChange::Changed { .. }]),
        "one changed card: {:?}",
        batch.changes
    );
    mirror.apply(LevelBroadcast::Changes(batch))?;
    let rows = stack
        .query()
        .select(notebooks()?)
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(mirrored(&mirror)?, selected(&rows)?);
    Ok(())
}

/// The bylines of the card `card` under the notebook `notebook` that
/// `replica` holds, by author.
fn held_bylines(
    replica: &LevelReplica,
    notebook: &Entity,
    card: &Entity,
) -> anyhow::Result<Vec<Entity>> {
    for (key, row) in replica.rows() {
        if value_of(key, "notebook")? != Value::Entity(notebook.clone()) {
            continue;
        }
        for (key, held) in &row.children {
            if value_of(key, "t")? == Value::Entity(card.clone()) {
                return held
                    .children
                    .keys()
                    .map(|byline| as_entity(value_of(byline, "author")?))
                    .collect();
            }
        }
    }
    anyhow::bail!("{card} is not held under {notebook}")
}

/// A card level that skips a group whose bylines moved, and folds it
/// later when its own rows move, reports the right change each time: an
/// author added to a card is a byline asserted and nothing of the card;
/// that card retitled after is the one `Changed` of its title, with its
/// bylines intact. Then the other order on a card in two notebooks,
/// whose retitle is one `Changed` under each. After each, the mirror
/// equals a select.
#[dialog_common::test]
async fn it_folds_a_skipped_group_again_when_its_own_rows_move() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, work) = (entity("home")?, entity("work")?);
    let (shared, three, ann, bob) = (
        entity("shared")?,
        entity("three")?,
        entity("ann")?,
        entity("bob")?,
    );
    let mut seed = Changes::new();
    authored_seed(&mut seed, &home, &work)?;
    commit(&branch, &operator, seed).await?;
    let mut subscription = branch.subscribe_levels(authored()?);
    let mut mirror = mirror_of!(subscription, &operator);
    let retitle = |card: &Entity, from: &str, to: &str| {
        asserting(|changes| {
            the!("todo/title")
                .of(card.clone())
                .is(from.to_string())
                .retract(changes);
            the!("todo/title")
                .of(card.clone())
                .is(to.to_string())
                .assert(changes);
        })
    };
    let authoring = |card: &Entity, author: &Entity| {
        asserting(|changes| {
            the!("todo/author")
                .of(card.clone())
                .is(author.clone())
                .assert(changes)
        })
    };
    let is_title = |change: &LevelChange, card: &Entity, title: &str| {
        matches!(change, LevelChange::Changed { key, holes, .. }
            if value_of(key, "t").ok() == Some(Value::Entity(card.clone()))
                && holes == &BTreeMap::from([("title".to_string(), Some(text(title)))]))
    };

    let steps: Vec<(&str, Changes)> = vec![
        ("an author added to three", authoring(&three, &bob)),
        ("three retitled", retitle(&three, "Three", "Trois")),
        ("shared retitled", retitle(&shared, "Shared", "Common")),
        ("an author added to shared", authoring(&shared, &bob)),
    ];
    for (n, (step, changes)) in steps.into_iter().enumerate() {
        commit(&branch, &operator, changes).await?;
        let batch = batch_of!(subscription, &operator);
        match n {
            0 => assert!(
                batch
                    .changes
                    .iter()
                    .all(|change| matches!(change, LevelChange::Asserted { parents, .. } if parents.len() == 2)),
                "{step}: a byline asserted, nothing of the card: {:?}",
                batch.changes
            ),
            1 => assert!(
                matches!(&batch.changes[..], [change] if is_title(change, &three, "Trois")),
                "{step}: the one changed title: {:?}",
                batch.changes
            ),
            2 => assert!(
                batch.changes.len() == 2
                    && batch
                        .changes
                        .iter()
                        .all(|change| is_title(change, &shared, "Common")),
                "{step}: one changed title under each notebook: {:?}",
                batch.changes
            ),
            _ => assert!(
                batch
                    .changes
                    .iter()
                    .all(|change| matches!(change, LevelChange::Asserted { parents, .. } if parents.len() == 2)),
                "{step}: a byline asserted, nothing of the card: {:?}",
                batch.changes
            ),
        }
        mirror.apply(LevelBroadcast::Changes(batch))?;
        let rows = branch
            .query()
            .select(authored()?)
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(mirrored(&mirror)?, selected(&rows)?, "{step}");
    }
    assert_eq!(held_bylines(&mirror, &work, &three)?, vec![bob.clone()]);
    let mut expected = vec![ann, bob];
    expected.sort();
    for notebook in [&home, &work] {
        let mut on_shared = held_bylines(&mirror, notebook, &shared)?;
        on_shared.sort();
        assert_eq!(on_shared, expected, "shared's bylines under {notebook}");
    }
    Ok(())
}
