//! A query that folds, read through a branch: selected once, and under a
//! standing fold, which must give what a select gives after every poll.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use super::NestedFoldSubscription;
use crate::Branch;
use crate::helpers::test_repo;
use dialog_corpus::{Changes, Composite, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::attribute::Relation;
use dialog_query::query::PremiseQuery;
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, ConceptQuery, Conclusion, Fold, FoldConclusion, MapPattern, Output as _,
    Parameters, Term, the,
};
use dialog_query::{Premise, Proposition};
use dialog_storage::provider::storage::VolatileSpace;

type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

fn read(the: Term<Relation>, is: &str, cause: &str) -> AttributeQuery {
    AttributeQuery::new(
        the,
        Term::<Entity>::var("t"),
        Term::<Any>::var(is),
        Term::var(cause),
        None,
    )
}

/// Each to-do with a title, its inputs of `the` folded by `aggregator`.
fn folded(the: Term<Relation>, aggregator: Aggregator) -> Fold<AttributeQuery, AttributeQuery> {
    folded_by(the, ReduceEntry::new("tags", aggregator, Term::var("g")))
}

/// Each to-do with a title, its inputs of `the` folded by `entry`, whose
/// field is `tags` and whose input is `?g`.
fn folded_by(the: Term<Relation>, entry: ReduceEntry) -> Fold<AttributeQuery, AttributeQuery> {
    Fold::new(
        read(Term::from(the!("todo/title")), "title", "c1"),
        read(the, "g", "c2"),
        Reduce::new(vec!["t".into()], vec![entry]),
    )
}

/// Each to-do with a title, and how many tags it has.
fn counted() -> Fold<AttributeQuery, AttributeQuery> {
    folded(Term::from(the!("todo/tag")), Aggregator::Count)
}

fn counts<'a>(rows: impl IntoIterator<Item = &'a FoldConclusion>) -> BTreeMap<Entity, Value> {
    rows.into_iter()
        .filter_map(|row| Some((row.this().clone(), row.get("tags")?.clone())))
        .collect()
}

async fn opened() -> anyhow::Result<(Operator, Branch)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    Ok((operator, branch))
}

#[dialog_common::test]
async fn it_keeps_cards_with_their_own_tags_in_each_notebook() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let work: Entity = "id:work".parse()?;
    let home: Entity = "id:home".parse()?;
    let empty: Entity = "id:empty".parse()?;
    let milk: Entity = "id:milk".parse()?;
    let call: Entity = "id:call".parse()?;
    let email: Entity = "id:email".parse()?;
    let text = |s: &str| Value::String(s.into());

    let mut tx = branch.transaction();
    for notebook in [&work, &home, &empty] {
        tx = tx.assert(
            the!("notebook/title")
                .of(notebook.clone())
                .is("Notebook".to_string()),
        );
    }
    for (todo, notebook, title) in [
        (&milk, &home, "Buy milk"),
        (&call, &home, "Call mum"),
        (&email, &work, "Email Sam"),
    ] {
        tx = tx
            .assert(the!("todo/notebook").of(todo.clone()).is(notebook.clone()))
            .assert(the!("todo/title").of(todo.clone()).is(title.to_string()));
    }
    tx.assert(the!("todo/tag").of(milk.clone()).is("errand".to_string()))
        .assert(the!("todo/tag").of(email.clone()).is("today".to_string()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;

    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("t"));
    terms.insert("notebook".into(), Term::var("member-of"));
    terms.insert("title".into(), Term::var("todo-title"));
    let todos = ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({
            "with": {
                "notebook": { "the": "todo/notebook", "as": "entity:" },
                "title": { "the": "todo/title", "as": "text:" }
            }
        }))?,
        terms,
    };
    let cards = Fold::new(
        todos,
        read(Term::from(the!("todo/tag")), "tag", "cause"),
        Reduce::new(
            vec!["t".into()],
            vec![
                ReduceEntry::new("notebook", Aggregator::Min, Term::var("member-of")),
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
    )?;
    let pages = Fold::new(
        AttributeQuery::new(
            Term::from(the!("notebook/title")),
            Term::<Entity>::var("notebook"),
            Term::<Any>::blank(),
            Term::blank(),
            None,
        ),
        cards,
        Reduce::new(
            vec!["notebook".into()],
            vec![ReduceEntry::new(
                "cards",
                Aggregator::Distinct,
                Term::var("card"),
            )],
        ),
    );

    let cards_of = |row: &FoldConclusion| -> anyhow::Result<BTreeMap<Entity, (Value, Vec<Value>)>> {
        let Some(Value::Composite(cards)) = row.get("cards") else {
            anyhow::bail!("no cards collection");
        };
        cards
            .items()
            .map(|item| {
                let Value::Composite(card) = item else {
                    anyhow::bail!("card is not a record");
                };
                let (Some(Value::Entity(id)), Some(title), Some(Value::Composite(tags))) = (
                    card.first(&text("id")),
                    card.first(&text("title")),
                    card.first(&text("tags")),
                ) else {
                    anyhow::bail!("card has missing fields");
                };
                Ok((id, (title, tags.items().collect())))
            })
            .collect()
    };

    let mut subscription = branch.subscribe_nested_fold(pages.clone());
    fn assert_send<T: dialog_common::ConditionalSend>(_: T) {}
    assert_send(subscription.poll(&operator));
    let initial = subscription
        .poll(&operator)
        .await?
        .expect("initial notebooks");
    assert!(initial.retracted.is_empty());
    let rows: BTreeMap<_, _> = initial
        .asserted
        .iter()
        .map(|row| (row.this(), row))
        .collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(
        cards_of(rows[&home])?,
        BTreeMap::from([
            (milk.clone(), (text("Buy milk"), vec![text("errand")])),
            (call.clone(), (text("Call mum"), vec![])),
        ])
    );
    assert_eq!(
        cards_of(rows[&work])?,
        BTreeMap::from([(email, (text("Email Sam"), vec![text("today")])),])
    );
    assert!(cards_of(rows[&empty])?.is_empty());

    let recomputes = subscription.recomputes();
    let outer_refolds = subscription.refolds();
    let inner_refolds = subscription.inputs().refolds();
    branch
        .transaction()
        .retract(the!("todo/tag").of(milk.clone()).is("errand".to_string()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let changed = subscription.poll(&operator).await?.expect("tag removed");
    assert_eq!(changed.retracted, vec![rows[&home].clone()]);
    let [after] = changed.asserted.as_slice() else {
        anyhow::bail!("expected one changed notebook");
    };
    assert_eq!(after.this(), &home);
    assert_eq!(
        cards_of(after)?,
        BTreeMap::from([
            (milk, (text("Buy milk"), vec![])),
            (call, (text("Call mum"), vec![])),
        ])
    );
    assert_eq!(subscription.recomputes(), recomputes);
    assert_eq!(subscription.refolds(), outer_refolds + 1);
    assert_eq!(subscription.inputs().refolds(), inner_refolds + 1);

    let selected = branch
        .query()
        .select(pages)
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(
        subscription
            .results()
            .map(|row| (row.this(), row))
            .collect::<BTreeMap<_, _>>(),
        selected
            .iter()
            .map(|row| (row.this(), row))
            .collect::<BTreeMap<_, _>>(),
    );
    assert!(subscription.poll(&operator).await?.is_none());
    Ok(())
}

/// Each notebook with a title, and the distinct cards of the to-dos in
/// it, folded by `entry` over `?card`: a card is a to-do in one notebook,
/// with the distinct tags of the to-do. A to-do is grouped with each
/// notebook it is in, so it is a card in each.
fn notebooks(entry: impl FnOnce(Term<Any>) -> ReduceEntry) -> anyhow::Result<Pages> {
    let text = |s: &str| Value::String(s.into());
    let cards = Fold::new(
        AttributeQuery::new(
            Term::from(the!("todo/notebook")),
            Term::<Entity>::var("t"),
            Term::<Any>::var("notebook"),
            Term::var("c0"),
            None,
        ),
        tagged_in_notebook()?,
        Reduce::new(
            vec!["t".into(), "notebook".into()],
            vec![ReduceEntry::new(
                "tags",
                Aggregator::Distinct,
                Term::var("tag"),
            )],
        ),
    )
    .with_projection(
        "card",
        MapPattern::new([
            (text("id"), Term::var("t").into()),
            (text("tags"), Term::var("tags").into()),
        ])?,
    )?;
    Ok(Fold::new(
        AttributeQuery::new(
            Term::from(the!("notebook/title")),
            Term::<Entity>::var("notebook"),
            Term::<Any>::blank(),
            Term::blank(),
            None,
        ),
        cards,
        Reduce::new(vec!["notebook".into()], vec![entry(Term::var("card"))]),
    ))
}

type Pages = Fold<AttributeQuery, Fold<AttributeQuery, ConceptQuery>>;

/// Each to-do's tags, with each notebook it is in: what a card of a
/// to-do in a notebook folds, joined to it on both.
fn tagged_in_notebook() -> anyhow::Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("t"));
    terms.insert("notebook".into(), Term::var("notebook"));
    terms.insert("tag".into(), Term::var("tag"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({
            "with": {
                "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
                "tag": { "the": "todo/tag", "as": "text:", "cardinality": "many" }
            }
        }))?,
        terms,
    })
}

/// Each row of `rows` by the group it is of.
fn by_group<'a>(
    rows: impl IntoIterator<Item = &'a FoldConclusion>,
) -> BTreeMap<Entity, &'a FoldConclusion> {
    rows.into_iter()
        .map(|row| (row.this().clone(), row))
        .collect()
}

/// The cards a notebook holds, in the order the set its `distinct`
/// gives holds them.
fn cards(row: &FoldConclusion) -> anyhow::Result<Vec<Value>> {
    match row.get("cards") {
        Some(Value::Composite(cards)) => Ok(cards.items().collect()),
        other => anyhow::bail!("no cards collection: {other:?}"),
    }
}

/// The card of `todo` with `tags`, as a notebook's projection builds
/// it: its tags the set a `distinct` gives.
fn card(todo: &Entity, tags: Vec<Value>) -> anyhow::Result<Value> {
    Ok(Value::Composite(Composite::map([
        (Value::String("id".into()), Value::Entity(todo.clone())),
        (
            Value::String("tags".into()),
            Value::Composite(Composite::set(tags)?),
        ),
    ])?))
}

/// A notebook, and a to-do in it tagged `tag`.
fn notebook_with(notebook: &Entity, todo: &Entity, tag: &str) -> Changes {
    let mut changes = Changes::new();
    the!("notebook/title")
        .of(notebook.clone())
        .is("Notebook".to_string())
        .assert(&mut changes);
    the!("todo/notebook")
        .of(todo.clone())
        .is(notebook.clone())
        .assert(&mut changes);
    the!("todo/tag")
        .of(todo.clone())
        .is(tag.to_string())
        .assert(&mut changes);
    changes
}

/// A standing fold over a stack reads every layer of the stack: a tag
/// written into the implied `session:` layer and one written into a
/// session layer named by the write are counted with the primary's. The
/// same fold standing over the branch reads the primary alone, and a
/// write into the stack's layers moves nothing it reads. So do both
/// forms of a nested fold, whose inner fold reads as its outer one does.
#[dialog_common::test]
async fn it_folds_through_the_layers_of_a_stack_and_not_of_a_branch() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let declared: Entity = "session:state".parse()?;
    let session: Entity = crate::SESSION.parse()?;
    let todo: Entity = "id:todo".parse()?;
    let primary: Entity = "id:primary".parse()?;
    let layered: Entity = "id:layered".parse()?;
    branch
        .transaction()
        .assert(the!("todo/title").of(todo.clone()).is("Todo".to_string()))
        .assert(the!("todo/tag").of(todo.clone()).is("primary".to_string()))
        .assert(notebook_with(&primary, &todo, "primary"))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;
    stack
        .assert(
            the!("todo/tag")
                .of(todo.clone())
                .is("session".to_string())
                .at(session.clone()),
        )
        .perform(&operator)
        .await?;
    stack
        .assert(
            the!("todo/tag")
                .of(todo.clone())
                .is("declared".to_string())
                .at(declared.clone()),
        )
        .perform(&operator)
        .await?;
    stack
        .assert(notebook_with(&layered, &todo, "declared").at(declared.clone()))
        .perform(&operator)
        .await?;

    let mut over_stack = stack.fold_subscription(counted());
    let mut over_branch = branch.subscribe_fold(counted());
    let pages = notebooks(|card| ReduceEntry::new("cards", Aggregator::Distinct, card))?;
    let mut nested_over_stack = stack.nested_fold_subscription(pages.clone());
    let mut nested_over_branch = branch.subscribe_nested_fold(pages.clone());
    over_stack.poll(&operator).await?;
    over_branch.poll(&operator).await?;
    nested_over_stack.poll(&operator).await?;
    nested_over_branch.poll(&operator).await?;
    assert_eq!(
        counts(over_stack.results()),
        BTreeMap::from([(todo.clone(), Value::UnsignedInt(3))])
    );
    assert_eq!(
        counts(over_branch.results()),
        BTreeMap::from([(todo.clone(), Value::UnsignedInt(1))])
    );
    assert_eq!(
        by_group(nested_over_stack.results())
            .into_keys()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([primary.clone(), layered.clone()])
    );
    assert_eq!(
        by_group(nested_over_branch.results())
            .into_keys()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([primary.clone()])
    );
    let selected = stack
        .query()
        .select(pages.clone())
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(by_group(nested_over_stack.results()), by_group(&selected));
    let selected = branch
        .query()
        .select(pages)
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(by_group(nested_over_branch.results()), by_group(&selected));

    stack
        .assert(
            the!("todo/tag")
                .of(todo.clone())
                .is("later".to_string())
                .at(declared.clone()),
        )
        .perform(&operator)
        .await?;
    assert!(over_stack.poll(&operator).await?.is_some());
    assert_eq!(
        counts(over_stack.results()),
        BTreeMap::from([(todo.clone(), Value::UnsignedInt(4))])
    );
    assert!(nested_over_stack.poll(&operator).await?.is_some());
    assert!(over_branch.poll(&operator).await?.is_none());
    assert!(nested_over_branch.poll(&operator).await?.is_none());
    assert_eq!(
        counts(over_branch.results()),
        BTreeMap::from([(todo, Value::UnsignedInt(1))])
    );
    Ok(())
}

/// An outer fold that orders by standing (`last`) has no running value:
/// a poll that moves a row evaluates the whole nested fold afresh, and
/// after each the standing fold gives what a select gives.
#[dialog_common::test]
async fn it_evaluates_an_outer_fold_ordered_by_standing_afresh() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let notebook: Entity = "id:notebook".parse()?;
    let milk: Entity = "id:milk".parse()?;
    let call: Entity = "id:call".parse()?;
    branch
        .transaction()
        .assert(notebook_with(&notebook, &milk, "errand"))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let pages = notebooks(|card| ReduceEntry::new("cards", Aggregator::Last, card))?;
    let mut subscription = branch.subscribe_nested_fold(pages.clone());
    let selects = |pages: Pages| {
        let branch = branch.clone();
        let operator = operator.clone();
        async move {
            branch
                .query()
                .select(pages)
                .perform(&operator)
                .try_vec()
                .await
        }
    };
    subscription.poll(&operator).await?.expect("initial");
    assert_eq!(
        by_group(subscription.results()),
        by_group(&selects(pages.clone()).await?)
    );

    let mut recomputes = subscription.recomputes();
    let mut joined = Changes::new();
    the!("todo/notebook")
        .of(call.clone())
        .is(notebook.clone())
        .assert(&mut joined);
    the!("todo/tag")
        .of(call.clone())
        .is("phone".to_string())
        .assert(&mut joined);
    let mut untagged = Changes::new();
    the!("todo/tag")
        .of(call.clone())
        .is("phone".to_string())
        .retract(&mut untagged);
    let mut left = Changes::new();
    the!("todo/notebook")
        .of(milk.clone())
        .is(notebook.clone())
        .retract(&mut left);
    for changes in [joined, untagged, left] {
        branch
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        subscription.poll(&operator).await?.expect("a moved card");
        assert_eq!(
            by_group(subscription.results()),
            by_group(&selects(pages.clone()).await?)
        );
        assert!(
            subscription.recomputes() > recomputes,
            "evaluated afresh, not stepped"
        );
        recomputes = subscription.recomputes();
    }
    Ok(())
}

/// A to-do in two notebooks is a card in each: a tag taken away from it
/// moves both notebooks, each retracted and asserted again with the
/// card it now holds, and the standing fold gives what a select gives.
#[dialog_common::test]
async fn it_moves_each_outer_group_a_shared_card_is_in() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let work: Entity = "id:work".parse()?;
    let home: Entity = "id:home".parse()?;
    let shared: Entity = "id:shared".parse()?;
    let other: Entity = "id:other".parse()?;
    branch
        .transaction()
        .assert(notebook_with(&work, &shared, "urgent"))
        .assert(notebook_with(&home, &shared, "urgent"))
        .assert(the!("todo/notebook").of(other.clone()).is(home.clone()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let pages = notebooks(|card| ReduceEntry::new("cards", Aggregator::Distinct, card))?;
    let mut subscription = branch.subscribe_nested_fold(pages.clone());
    let initial = subscription.poll(&operator).await?.expect("initial");
    let before = by_group(&initial.asserted);
    assert_eq!(
        before.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([work.clone(), home.clone()])
    );
    let urgent = || vec![Value::String("urgent".into())];
    assert_eq!(cards(before[&work])?, vec![card(&shared, urgent())?]);
    assert_eq!(
        cards(before[&home])?,
        vec![card(&other, vec![])?, card(&shared, urgent())?]
    );

    branch
        .transaction()
        .retract(the!("todo/tag").of(shared.clone()).is("urgent".to_string()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let changed = subscription.poll(&operator).await?.expect("tag removed");
    assert_eq!(
        changed
            .retracted
            .iter()
            .map(|row| row.this().clone())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([work.clone(), home.clone()])
    );
    assert_eq!(
        by_group(&changed.retracted),
        BTreeMap::from([(work.clone(), before[&work]), (home.clone(), before[&home])])
    );
    let after = by_group(&changed.asserted);
    assert_eq!(cards(after[&work])?, vec![card(&shared, vec![])?]);
    assert_eq!(
        cards(after[&home])?,
        vec![card(&other, vec![])?, card(&shared, vec![])?]
    );
    assert_eq!(after.len(), 2);
    let selected = branch
        .query()
        .select(pages)
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(by_group(subscription.results()), by_group(&selected));
    assert!(subscription.poll(&operator).await?.is_none());
    Ok(())
}

/// The fold of [`shelves`]: shelves of notebooks of cards.
type Shelves = Fold<AttributeQuery, Fold<AttributeQuery, Fold<AttributeQuery, ConceptQuery>>>;

/// Each shelf, with the notebooks on it, each notebook with the cards in
/// it, each card with the distinct tags of its to-do: a fold of three
/// levels. A notebook's shelf is `min` of the shelf its groups query
/// binds, carried as its row's scalar.
fn shelves() -> anyhow::Result<Shelves> {
    let text = |s: &str| Value::String(s.into());
    let attribute = |the: Term<Relation>, of: &str, is: &str, cause: &str| {
        AttributeQuery::new(
            the,
            Term::<Entity>::var(of),
            Term::<Any>::var(is),
            Term::var(cause),
            None,
        )
    };
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("t"));
    terms.insert("notebook".into(), Term::var("notebook"));
    terms.insert("tag".into(), Term::var("tag"));
    let tagged = ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({
            "with": {
                "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
                "tag": { "the": "todo/tag", "as": "text:", "cardinality": "many" }
            }
        }))?,
        terms,
    };
    let cards = Fold::new(
        attribute(Term::from(the!("todo/notebook")), "t", "notebook", "c0"),
        tagged,
        Reduce::new(
            vec!["t".into(), "notebook".into()],
            vec![ReduceEntry::new(
                "tags",
                Aggregator::Distinct,
                Term::var("tag"),
            )],
        ),
    )
    .with_projection(
        "card",
        MapPattern::new([
            (text("id"), Term::var("t").into()),
            (text("tags"), Term::var("tags").into()),
        ])?,
    )?;
    let notebooks = Fold::new(
        attribute(Term::from(the!("notebook/shelf")), "notebook", "on", "c1"),
        cards,
        Reduce::new(
            vec!["notebook".into()],
            vec![
                ReduceEntry::new("shelf", Aggregator::Min, Term::var("on")),
                ReduceEntry::new("cards", Aggregator::Distinct, Term::var("card")),
            ],
        ),
    )
    .with_projection(
        "page",
        MapPattern::new([
            (text("id"), Term::var("notebook").into()),
            (text("cards"), Term::var("cards").into()),
        ])?,
    )?;
    Ok(Fold::new(
        AttributeQuery::new(
            Term::from(the!("shelf/title")),
            Term::<Entity>::var("shelf"),
            Term::<Any>::blank(),
            Term::blank(),
            None,
        ),
        notebooks,
        Reduce::new(
            vec!["shelf".into()],
            vec![ReduceEntry::new(
                "pages",
                Aggregator::Distinct,
                Term::var("page"),
            )],
        ),
    ))
}

/// A fold of three levels stands from one nested fold: each level is
/// kept by a standing fold over the level below, so no commit evaluates
/// any level again whole (recomputes stay at their first poll's at
/// every level), and after each of a tag added, a tag taken away and a
/// notebook moved to another shelf the standing fold gives what a select
/// gives.
#[dialog_common::test]
async fn it_keeps_a_fold_of_three_levels_without_evaluating_a_level_again() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let [top, bottom, home, work, milk, call] = ["top", "bottom", "home", "work", "milk", "call"]
        .map(|name| format!("id:{name}").parse::<Entity>());
    let (top, bottom, home, work, milk, call) = (top?, bottom?, home?, work?, milk?, call?);
    let mut seed = Changes::new();
    for shelf in [&top, &bottom] {
        the!("shelf/title")
            .of(shelf.clone())
            .is("Shelf".to_string())
            .assert(&mut seed);
    }
    for (notebook, shelf) in [(&home, &top), (&work, &top)] {
        the!("notebook/shelf")
            .of(notebook.clone())
            .is(shelf.clone())
            .assert(&mut seed);
    }
    for (todo, notebook, tag) in [(&milk, &home, "errand"), (&call, &work, "phone")] {
        the!("todo/notebook")
            .of(todo.clone())
            .is(notebook.clone())
            .assert(&mut seed);
        the!("todo/tag")
            .of(todo.clone())
            .is(tag.to_string())
            .assert(&mut seed);
    }
    branch
        .transaction()
        .assert(seed)
        .commit()
        .publish()
        .perform(&operator)
        .await?;

    let fold = shelves()?;
    let mut subscription = branch.subscribe_nested_fold(fold.clone());
    subscription.poll(&operator).await?.expect("initial");
    let levels = |subscription: &NestedFoldSubscription<
        AttributeQuery,
        Fold<AttributeQuery, Fold<AttributeQuery, ConceptQuery>>,
    >| {
        (
            subscription.recomputes(),
            subscription.inputs().recomputes(),
            subscription.inputs().inputs().recomputes(),
        )
    };
    let first = levels(&subscription);

    let mut added = Changes::new();
    the!("todo/tag")
        .of(milk.clone())
        .is("dairy".to_string())
        .assert(&mut added);
    let mut removed = Changes::new();
    the!("todo/tag")
        .of(call.clone())
        .is("phone".to_string())
        .retract(&mut removed);
    let mut moved = Changes::new();
    the!("notebook/shelf")
        .of(work.clone())
        .is(top.clone())
        .retract(&mut moved);
    the!("notebook/shelf")
        .of(work.clone())
        .is(bottom.clone())
        .assert(&mut moved);
    for (step, changes) in [
        ("a tag added", added),
        ("a tag taken away", removed),
        ("a notebook moved to another shelf", moved),
    ] {
        branch
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        subscription.poll(&operator).await?.expect(step);
        let selected = branch
            .query()
            .select(fold.clone())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(
            by_group(subscription.results()),
            by_group(&selected),
            "{step}"
        );
        assert_eq!(
            levels(&subscription),
            first,
            "{step}: no level evaluated again"
        );
    }
    let pages = |shelf: &Entity| -> anyhow::Result<usize> {
        match by_group(subscription.results())
            .get(shelf)
            .and_then(|row| row.get("pages"))
        {
            Some(Value::Composite(pages)) => Ok(pages.items().count()),
            other => anyhow::bail!("no pages for {shelf}: {other:?}"),
        }
    };
    assert_eq!((pages(&top)?, pages(&bottom)?), (1, 1));
    Ok(())
}

/// Each author of each card in each notebook the card is in, with the
/// author's name: a row for each pairing, joining the card to another
/// entity, its author.
fn authorship() -> anyhow::Result<PremiseQuery> {
    let card = concept(serde_json::json!({
        "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
        "author": { "the": "todo/author", "as": "entity:", "cardinality": "many" }
    }))?;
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

/// A concept query of `with`, each field bound to the variable of its
/// own name and `this` to `?t`.
fn concept(with: serde_json::Value) -> anyhow::Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("t"));
    for field in with
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("a concept's fields"))?
        .keys()
    {
        terms.insert(field.clone(), Term::var(field.as_str()));
    }
    Ok(ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({ "with": with }))?,
        terms,
    })
}

/// Notebooks of cards of bylines: three levels.
type AuthoredNotebooks = Fold<AttributeQuery, Fold<ConceptQuery, Fold<PremiseQuery, PremiseQuery>>>;

/// Each notebook with the cards in it, each card with its title and the
/// authors of the card, each author with its name: a repeat (authors)
/// nested under a repeat (cards) under the subject (a notebook). Three
/// folds: the authors of a card, the cards of a notebook, the notebooks.
/// Each level's grouping fields are its row's key, and a scalar of the
/// row is `min` of a variable its groups query binds: a card's title, a
/// byline's name.
fn authored_notebooks() -> anyhow::Result<AuthoredNotebooks> {
    let text = |s: &str| Value::String(s.into());
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("t"));
    terms.insert("notebook".into(), Term::var("notebook"));
    terms.insert("title".into(), Term::var("todo-title"));
    let card = ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({
            "with": {
                "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
                "title": { "the": "todo/title", "as": "text:" }
            }
        }))?,
        terms,
    };
    let keys = |names: &[&str]| names.iter().map(|name| name.to_string()).collect();
    let authors = Fold::new(
        authorship()?,
        authorship()?,
        Reduce::new(
            keys(&["t", "notebook", "author"]),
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
    let cards = Fold::new(
        card,
        authors,
        Reduce::new(
            keys(&["t", "notebook"]),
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
        AttributeQuery::new(
            Term::from(the!("notebook/title")),
            Term::<Entity>::var("notebook"),
            Term::<Any>::blank(),
            Term::blank(),
            None,
        ),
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

/// The notebooks, each with its cards by id, each card with its title
/// and its authors' names.
type Rendered = BTreeMap<Entity, BTreeMap<Entity, (Value, Vec<Value>)>>;

/// What `rows` hold, as [`Rendered`].
fn rendered<'a>(rows: impl IntoIterator<Item = &'a FoldConclusion>) -> anyhow::Result<Rendered> {
    let text = |s: &str| Value::String(s.into());
    let mut notebooks = BTreeMap::new();
    for row in rows {
        let mut cards = BTreeMap::new();
        for item in cards_of_row(row)? {
            let Value::Composite(card) = item else {
                anyhow::bail!("a card is a record");
            };
            let (Some(Value::Entity(id)), Some(title), Some(Value::Composite(authors))) = (
                card.first(&text("id")),
                card.first(&text("title")),
                card.first(&text("authors")),
            ) else {
                anyhow::bail!("a card has an id, a title and authors");
            };
            let mut names = Vec::new();
            for byline in authors.items() {
                let Value::Composite(byline) = byline else {
                    anyhow::bail!("a byline is a record");
                };
                names.push(
                    byline
                        .first(&text("name"))
                        .ok_or_else(|| anyhow::anyhow!("a byline has a name"))?,
                );
            }
            cards.insert(id, (title, names));
        }
        notebooks.insert(row.this().clone(), cards);
    }
    Ok(notebooks)
}

fn cards_of_row(row: &FoldConclusion) -> anyhow::Result<Vec<Value>> {
    match row.get("cards") {
        Some(Value::Composite(cards)) => Ok(cards.items().collect()),
        other => anyhow::bail!("no cards collection: {other:?}"),
    }
}

/// A repeat nested under a repeat, authors per card per notebook, is one
/// nested fold of three levels whose middle level repeats: the authors
/// are records of another entity, joined to the card by a rule. A
/// standing fold of it gives what a select gives after each of an
/// author added, a shared author renamed, a card moved between notebooks
/// in one commit, and an author taken away, and no commit evaluates any
/// of the three levels again whole.
#[dialog_common::test]
async fn it_reports_a_repeat_nested_under_a_repeat() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let [home, work, one, shared, three, ann, bob] =
        ["home", "work", "one", "shared", "three", "ann", "bob"]
            .map(|name| format!("id:{name}").parse::<Entity>());
    let (home, work, one, shared, three, ann, bob) =
        (home?, work?, one?, shared?, three?, ann?, bob?);
    let text = |s: &str| Value::String(s.into());
    let mut seed = Changes::new();
    for notebook in [&home, &work] {
        the!("notebook/title")
            .of(notebook.clone())
            .is("Notebook".to_string())
            .assert(&mut seed);
    }
    for (card, title, notebooks, authors) in [
        (&one, "One", vec![&home], vec![&ann, &bob]),
        (&shared, "Shared", vec![&home, &work], vec![&ann]),
        (&three, "Three", vec![&work], vec![]),
    ] {
        the!("todo/title")
            .of(card.clone())
            .is(title.to_string())
            .assert(&mut seed);
        for notebook in notebooks {
            the!("todo/notebook")
                .of(card.clone())
                .is(notebook.clone())
                .assert(&mut seed);
        }
        for author in authors {
            the!("todo/author")
                .of(card.clone())
                .is(author.clone())
                .assert(&mut seed);
        }
    }
    for (author, name) in [(&ann, "Ann"), (&bob, "Bob")] {
        the!("author/name")
            .of(author.clone())
            .is(name.to_string())
            .assert(&mut seed);
    }
    branch
        .transaction()
        .assert(seed)
        .commit()
        .publish()
        .perform(&operator)
        .await?;

    let notebooks = authored_notebooks()?;
    let mut subscription = branch.subscribe_nested_fold(notebooks.clone());
    subscription.poll(&operator).await?.expect("initial");
    let levels = |subscription: &NestedFoldSubscription<
        AttributeQuery,
        Fold<ConceptQuery, Fold<PremiseQuery, PremiseQuery>>,
    >| {
        (
            subscription.recomputes(),
            subscription.inputs().recomputes(),
            subscription.inputs().inputs().recomputes(),
        )
    };
    let first = levels(&subscription);
    let card = |title: &str, names: &[&str]| {
        (
            text(title),
            names.iter().map(|name| text(name)).collect::<Vec<_>>(),
        )
    };
    assert_eq!(
        rendered(subscription.results())?,
        BTreeMap::from([
            (
                home.clone(),
                BTreeMap::from([
                    (one.clone(), card("One", &["Ann", "Bob"])),
                    (shared.clone(), card("Shared", &["Ann"])),
                ])
            ),
            (
                work.clone(),
                BTreeMap::from([
                    (shared.clone(), card("Shared", &["Ann"])),
                    (three.clone(), card("Three", &[])),
                ])
            ),
        ])
    );

    let mut added = Changes::new();
    the!("todo/author")
        .of(three.clone())
        .is(bob.clone())
        .assert(&mut added);
    let mut renamed = Changes::new();
    the!("author/name")
        .of(ann.clone())
        .is("Ann".to_string())
        .retract(&mut renamed);
    the!("author/name")
        .of(ann.clone())
        .is("Anne".to_string())
        .assert(&mut renamed);
    let mut moved = Changes::new();
    the!("todo/notebook")
        .of(one.clone())
        .is(home.clone())
        .retract(&mut moved);
    the!("todo/notebook")
        .of(one.clone())
        .is(work.clone())
        .assert(&mut moved);
    let mut removed = Changes::new();
    the!("todo/author")
        .of(one.clone())
        .is(bob.clone())
        .retract(&mut removed);
    for (step, changes) in [
        ("an author added", added),
        ("a shared author renamed", renamed),
        ("a card moved", moved),
        ("an author taken away", removed),
    ] {
        branch
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?;
        let selected = branch
            .query()
            .select(notebooks.clone())
            .perform(&operator)
            .try_vec()
            .await?;
        assert!(delta.is_some(), "{step}: a change");
        assert_eq!(
            levels(&subscription),
            first,
            "{step}: no level evaluated again"
        );
        assert_eq!(
            rendered(subscription.results())?,
            rendered(&selected)?,
            "{step}"
        );
    }
    assert_eq!(
        rendered(subscription.results())?,
        BTreeMap::from([
            (
                home.clone(),
                BTreeMap::from([(shared.clone(), card("Shared", &["Anne"]))])
            ),
            (
                work.clone(),
                BTreeMap::from([
                    (one.clone(), card("One", &["Anne"])),
                    (shared.clone(), card("Shared", &["Anne"])),
                    (three.clone(), card("Three", &["Bob"])),
                ])
            ),
        ])
    );
    Ok(())
}

/// Selected through a branch, a fold gives each group, and 0 for the
/// to-do with no tag; under a standing fold a tag added and a tag taken
/// away each report the count that started to hold and the one that
/// stopped, and neither asks either of the fold's queries again whole:
/// each inner subscription maintains its rows and the one group moved is
/// folded again in memory.
#[dialog_common::test]
async fn it_counts_through_a_branch_and_under_a_subscription() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let one: Entity = "id:todo-1".parse()?;
    let two: Entity = "id:todo-2".parse()?;
    branch
        .transaction()
        .assert(
            the!("todo/title")
                .of(one.clone())
                .is("Buy milk".to_string()),
        )
        .assert(the!("todo/tag").of(one.clone()).is("home".to_string()))
        .assert(
            the!("todo/title")
                .of(two.clone())
                .is("Call mum".to_string()),
        )
        .commit()
        .publish()
        .perform(&operator)
        .await?;

    let selected = branch
        .query()
        .select(counted())
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(
        counts(&selected),
        BTreeMap::from([
            (one.clone(), Value::UnsignedInt(1)),
            (two.clone(), Value::UnsignedInt(0)),
        ])
    );

    let mut subscription = branch.subscribe_fold(counted());
    // The poll future is `Send` on native, as a subscription's is: the
    // compile is the assertion.
    fn assert_send<T: dialog_common::ConditionalSend>(_: T) {}
    assert_send(subscription.poll(&operator));
    let first = subscription.poll(&operator).await?.expect("initial");
    assert_eq!(counts(&first.asserted), counts(&selected));
    assert!(first.retracted.is_empty());
    let before = subscription.recomputes();
    assert_eq!(before, 2, "the first poll evaluates each inner query once");

    branch
        .transaction()
        .assert(the!("todo/tag").of(two.clone()).is("call".to_string()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let delta = subscription.poll(&operator).await?.expect("a tag added");
    assert_eq!(
        counts(&delta.asserted),
        BTreeMap::from([(two.clone(), Value::UnsignedInt(1))])
    );
    assert_eq!(
        counts(&delta.retracted),
        BTreeMap::from([(two.clone(), Value::UnsignedInt(0))])
    );

    branch
        .transaction()
        .retract(the!("todo/tag").of(one.clone()).is("home".to_string()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let delta = subscription
        .poll(&operator)
        .await?
        .expect("a tag taken away");
    assert_eq!(
        counts(&delta.asserted),
        BTreeMap::from([(one.clone(), Value::UnsignedInt(0))])
    );
    assert_eq!(
        counts(&delta.retracted),
        BTreeMap::from([(one.clone(), Value::UnsignedInt(1))])
    );
    assert_eq!(
        subscription.recomputes(),
        before,
        "neither later poll evaluated an inner query whole"
    );
    assert_eq!(subscription.maintenances(), 2);
    assert!(subscription.poll(&operator).await?.is_none());
    Ok(())
}

/// A value a randomized step asserts or retracts.
#[derive(Clone, Debug, PartialEq, PartialOrd)]
enum Datum {
    Text(String),
    Integer(i64),
    Float(f64),
}

/// A small deterministic generator (xorshift64*).
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn pick<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())].clone()
    }
}

/// One change of a step: a title (which makes a group hold) or an input,
/// asserted or retracted.
#[derive(Clone, Debug)]
struct Move {
    assert: bool,
    title: bool,
    of: usize,
    is: Datum,
}

/// The facts asserted now, as `(title, of, is)`.
type Present = Vec<(bool, usize, Datum)>;

fn entity(of: usize) -> Entity {
    format!("id:todo-{of}").parse().expect("an entity")
}

async fn commit(
    branch: &Branch,
    operator: &Operator,
    the: &Relation,
    moves: &[Move],
) -> anyhow::Result<()> {
    let mut transaction = branch.transaction();
    for change in moves {
        let attribute = if change.title {
            the!("todo/title")
        } else {
            the.clone()
        };
        let of = entity(change.of);
        transaction = match (&change.is, change.assert) {
            (Datum::Text(is), true) => transaction.assert(attribute.of(of).is(is.clone())),
            (Datum::Text(is), false) => transaction.retract(attribute.of(of).is(is.clone())),
            (Datum::Integer(is), true) => transaction.assert(attribute.of(of).is(*is)),
            (Datum::Integer(is), false) => transaction.retract(attribute.of(of).is(*is)),
            (Datum::Float(is), true) => transaction.assert(attribute.of(of).is(*is)),
            (Datum::Float(is), false) => transaction.retract(attribute.of(of).is(*is)),
        };
    }
    if moves.is_empty() {
        // A transaction that moves nothing the fold reads.
        transaction = transaction.assert(the!("todo/note").of(entity(0)).is("unread".to_string()));
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(())
}

/// A folded row as exact text: its entity and the `Debug` of every
/// value, which writes a float as the shortest text that reads back as
/// the same bits, so two rows are the same text only when they are the
/// same row to the bit.
fn exact(row: &FoldConclusion) -> String {
    format!("{} {:?}", row.this(), row.values())
}

/// Apply the moves to the model of what is asserted.
fn record(present: &mut Present, moves: &[Move]) {
    for change in moves {
        let fact = (change.title, change.of, change.is.clone());
        if change.assert {
            if !present.contains(&fact) {
                present.push(fact);
            }
        } else {
            present.retain(|held| *held != fact);
        }
    }
}

/// A retraction of something asserted now, `title` or input, if any is.
fn retraction(random: &mut Random, present: &Present, title: bool) -> Option<Move> {
    let candidates: Vec<_> = present.iter().filter(|fact| fact.0 == title).collect();
    if candidates.is_empty() {
        return None;
    }
    let (title, of, is) = candidates[random.below(candidates.len())].clone();
    Some(Move {
        assert: false,
        title,
        of,
        is,
    })
}

/// Random asserts and retracts of titles and of the inputs of `the`,
/// over 20 to-dos, with `values` the inputs drawn from; after every
/// poll the answer the standing fold has reported, delta by delta,
/// equals a select of the same fold, row for row and bit for bit. It
/// opens with what the random part might not reach soon: inputs before
/// their group, a group with no inputs, a group that stops holding and
/// comes back, a group with two titles, two changes in one transaction
/// and a transaction that moves nothing the fold reads.
async fn equivalence(
    the: Relation,
    aggregator: Aggregator,
    values: &[Datum],
    seed: u64,
) -> anyhow::Result<()> {
    let entry = ReduceEntry::new("tags", aggregator, Term::var("g"));
    equivalence_of(the, entry, values, seed).await
}

/// [`equivalence`], folding with `entry` (its field `tags`, its input
/// `?g`).
async fn equivalence_of(
    the: Relation,
    entry: ReduceEntry,
    values: &[Datum],
    seed: u64,
) -> anyhow::Result<()> {
    const STEPS: usize = 200;
    const TODOS: usize = 20;
    let aggregator = entry.aggregator;
    let afresh = entry.orders_by_standing();
    let (operator, branch) = opened().await?;
    let fold = folded_by(Term::from(the.clone()), entry);
    let mut subscription = branch.subscribe_fold(fold.clone());
    let mut random = Random(seed);
    let titles = [
        Datum::Text("Buy milk".into()),
        Datum::Text("Call mum".into()),
    ];
    let input = |of: usize, is: Datum, assert: bool| Move {
        assert,
        title: false,
        of,
        is,
    };
    let title = |of: usize, is: Datum, assert: bool| Move {
        assert,
        title: true,
        of,
        is,
    };
    let mut script: Vec<Vec<Move>> = vec![
        // Inputs before their group: to-do 0 has two, and no title.
        vec![
            input(0, values[0].clone(), true),
            input(0, values[1].clone(), true),
        ],
        // To-do 0 starts to hold, and to-do 1 holds with no input.
        vec![
            title(0, titles[0].clone(), true),
            title(1, titles[0].clone(), true),
        ],
        // Nothing the fold reads.
        vec![],
        // To-do 0 stops holding, its inputs stay, and it comes back.
        vec![title(0, titles[0].clone(), false)],
        vec![title(0, titles[1].clone(), true)],
        // A second title: the group holds twice, each row joined.
        vec![title(0, titles[0].clone(), true)],
    ];
    script.reverse();
    let mut present: Present = Vec::new();
    let mut answer: Vec<FoldConclusion> = Vec::new();
    let mut refused = 0;
    for step in 0..STEPS {
        let moves = match script.pop() {
            Some(moves) => moves,
            None => {
                let of = random.below(TODOS);
                match random.below(10) {
                    0 | 1 => vec![title(of, random.pick(&titles), true)],
                    2 => retraction(&mut random, &present, true)
                        .into_iter()
                        .collect(),
                    3..=5 => vec![input(of, random.pick(values), true)],
                    6 | 7 => retraction(&mut random, &present, false)
                        .into_iter()
                        .collect(),
                    // Two changes in one transaction: a to-do with its
                    // first input, or one input for another.
                    8 => vec![
                        title(of, random.pick(&titles), true),
                        input(of, random.pick(values), true),
                    ],
                    _ => match retraction(&mut random, &present, false) {
                        Some(gone) => {
                            let mut added = random.pick(values);
                            while added == gone.is {
                                added = random.pick(values);
                            }
                            vec![input(gone.of, added, true), gone]
                        }
                        None => Vec::new(),
                    },
                }
            }
        };
        commit(&branch, &operator, &the, &moves).await?;
        record(&mut present, &moves);
        let polled = subscription.poll(&operator).await;
        let selected = branch
            .query()
            .select(fold.clone())
            .perform(&operator)
            .try_vec()
            .await;
        // A group a fold refuses (a `max` of incomparable values, say)
        // fails both the same way, and a later poll folds it again.
        let (delta, selected) = match (polled, selected) {
            (Ok(delta), Ok(selected)) => (delta, selected),
            (Err(polled), Err(selected)) => {
                assert_eq!(polled, selected, "step {step}: they fail alike");
                refused += 1;
                continue;
            }
            (polled, selected) => {
                panic!("step {step}: the poll gave {polled:?} and the select {selected:?}")
            }
        };
        if let Some(delta) = delta {
            for row in &delta.retracted {
                let at = answer
                    .iter()
                    .position(|held| held == row)
                    .unwrap_or_else(|| panic!("step {step}: retracted {row:?}, never asserted"));
                answer.swap_remove(at);
            }
            for row in delta.asserted {
                assert!(
                    !answer.contains(&row),
                    "step {step}: asserted {row:?} twice"
                );
                answer.push(row);
            }
        }
        let kept: BTreeSet<String> = answer.iter().map(exact).collect();
        let expected: BTreeSet<String> = selected.iter().map(exact).collect();
        assert_eq!(kept.len(), answer.len());
        assert_eq!(expected.len(), selected.len());
        assert_eq!(
            kept, expected,
            "step {step} ({aggregator}, moves {moves:?}): the standing fold differs from a select"
        );
        let held: BTreeSet<String> = subscription.results().map(exact).collect();
        assert_eq!(held, expected, "step {step}: the rows it holds");
    }
    assert!(
        refused < STEPS / 2,
        "{refused} of {STEPS} steps refused: the comparison compared little"
    );
    if afresh {
        // A fold that orders by standing is evaluated afresh on every
        // poll a row moved in: the inner queries' first polls, and more.
        assert!(
            subscription.recomputes() > 2,
            "a fold under `{aggregator}` was evaluated afresh"
        );
        assert_eq!(subscription.refolds(), 0, "no group folded from kept rows");
    } else {
        assert_eq!(
            subscription.recomputes(),
            2,
            "every later poll maintained both inner queries"
        );
    }
    Ok(())
}

fn texts() -> Vec<Datum> {
    ["home", "errand", "work", "call"]
        .into_iter()
        .map(|text| Datum::Text(text.to_string()))
        .collect()
}

fn integers() -> Vec<Datum> {
    [3, -7, 0, 12, -1, 40]
        .into_iter()
        .map(Datum::Integer)
        .collect()
}

/// Integers no fold refuses to order: a stored natural reads back
/// unsigned and a negative signed, and `max` does not order the two.
fn naturals() -> Vec<Datum> {
    [3, 0, 12, 40, 7, 25]
        .into_iter()
        .map(Datum::Integer)
        .collect()
}

/// Floats whose sum depends on the order they are added in: the ulp of
/// 1e15 is 0.125, so 1e15 + 0.5 + 0.1 rounds the 0.1, and only a fold
/// that adds a group's values in one order whatever order its rows come
/// in gives one sum. None is integral: a stored float with an integral
/// value, 1e16 say, reads back as an integer, and a sum refuses to mix
/// the two.
fn floats() -> Vec<Datum> {
    [0.1, 0.2, 1e15 + 0.5, -(1e15 + 0.5), 0.3, 2.5]
        .into_iter()
        .map(Datum::Float)
        .collect()
}

/// `last` over tags: the tag bound from the newest fact. A retraction
/// of the tag it chose folds the group again over the tags left, and
/// the newest of them stands.
#[dialog_common::test]
async fn it_keeps_the_newest_equal_to_a_select() -> anyhow::Result<()> {
    equivalence(the!("todo/tag"), Aggregator::Last, &texts(), 0x5eed_0009).await
}

/// `top` over tags, reading the first listed. A retraction of the tag
/// it chose folds the group again over the tags left, and the first
/// listed of them stands.
#[dialog_common::test]
async fn it_keeps_the_top_listed_equal_to_a_select() -> anyhow::Result<()> {
    let mut entry = ReduceEntry::new("tags", Aggregator::Top, Term::var("g"));
    entry.listed = ["work", "call", "errand", "home"]
        .into_iter()
        .map(|text| Value::String(text.to_string()))
        .collect();
    equivalence_of(the!("todo/tag"), entry, &texts(), 0x5eed_000a).await
}

/// `top` over tags whose listing leaves two of them out: among the
/// unlisted ones the newest stands, which only rows carrying their
/// standing can tell, so the standing fold still equals a select.
#[dialog_common::test]
async fn it_keeps_the_top_of_a_partial_listing_equal_to_a_select() -> anyhow::Result<()> {
    let mut entry = ReduceEntry::new("tags", Aggregator::Top, Term::var("g"));
    entry.listed = ["work", "call"]
        .into_iter()
        .map(|text| Value::String(text.to_string()))
        .collect();
    equivalence_of(the!("todo/tag"), entry, &texts(), 0x5eed_000b).await
}

/// `max` and `min` over tags whose listing, least first, leaves two of
/// them out: each ranks by the listing, among the unlisted ones the
/// newest stands, and a retraction of the tag it chose folds the group
/// again over the tags left, so the standing fold equals a select.
#[dialog_common::test]
async fn it_keeps_the_max_and_min_of_a_listing_equal_to_a_select() -> anyhow::Result<()> {
    for (aggregator, seed) in [
        (Aggregator::Max, 0x5eed_000c),
        (Aggregator::Min, 0x5eed_000d),
    ] {
        let mut entry = ReduceEntry::new("tags", aggregator, Term::var("g"));
        entry.listed = ["work", "call"]
            .into_iter()
            .map(|text| Value::String(text.to_string()))
            .collect();
        equivalence_of(the!("todo/tag"), entry, &texts(), seed).await?;
    }
    Ok(())
}

/// A `sum` is maintained per group: after its first poll no poll
/// evaluates anything whole, and only the moved group is folded again,
/// or stepped once it has a running value.
/// A `last` over the same changes is evaluated afresh on each poll that
/// moved a row, and folds no group from kept rows.
#[dialog_common::test]
async fn it_maintains_a_sum_per_group_and_evaluates_a_last_afresh() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let mut sum = branch.subscribe_fold(folded(Term::from(the!("todo/size")), Aggregator::Sum));
    let mut last = branch.subscribe_fold(folded(Term::from(the!("todo/size")), Aggregator::Last));
    let one = || Move {
        assert: true,
        title: true,
        of: 1,
        is: Datum::Text("Buy milk".into()),
    };
    let size = |is: i64, assert: bool| Move {
        assert,
        title: false,
        of: 1,
        is: Datum::Integer(is),
    };
    let steps = [
        vec![one()],
        vec![size(3, true)],
        vec![size(5, true)],
        vec![size(5, false)],
    ];
    for (step, moves) in steps.iter().enumerate() {
        commit(&branch, &operator, &the!("todo/size"), moves).await?;
        sum.poll(&operator).await?;
        last.poll(&operator).await?;
        if step == 0 {
            assert_eq!(sum.recomputes(), 2, "the first poll evaluates each query");
        }
    }
    assert_eq!(sum.recomputes(), 2, "every later poll was maintained");
    // The first poll folds the group, and so does the second, its first
    // change, which gives it a running value: the next two step it.
    assert_eq!(sum.refolds(), 2, "the one group, folded until it runs");
    assert_eq!(sum.steps(), 2, "and stepped after");
    assert_eq!(
        last.recomputes(),
        2 + steps.len(),
        "each poll evaluated the fold afresh"
    );
    assert_eq!(last.refolds(), 0);
    let newest: Vec<_> = last.results().filter_map(|row| row.get("tags")).collect();
    assert_eq!(
        newest,
        vec![&Value::UnsignedInt(3)],
        "5 taken back, 3 stands"
    );
    Ok(())
}

/// `count` over tags.
#[dialog_common::test]
async fn it_keeps_a_count_equal_to_a_select() -> anyhow::Result<()> {
    equivalence(the!("todo/tag"), Aggregator::Count, &texts(), 0x5eed_0001).await
}

/// `count-distinct` over tags.
#[dialog_common::test]
async fn it_keeps_a_distinct_count_equal_to_a_select() -> anyhow::Result<()> {
    equivalence(
        the!("todo/tag"),
        Aggregator::CountDistinct,
        &texts(),
        0x5eed_0002,
    )
    .await
}

/// `sum` over integers, negative ones among them.
#[dialog_common::test]
async fn it_keeps_an_integer_sum_equal_to_a_select() -> anyhow::Result<()> {
    equivalence(the!("todo/size"), Aggregator::Sum, &integers(), 0x5eed_0004).await
}

/// `sum` over floats, to the bit.
#[dialog_common::test]
async fn it_keeps_a_float_sum_equal_to_a_select() -> anyhow::Result<()> {
    equivalence(the!("todo/weight"), Aggregator::Sum, &floats(), 0x5eed_0005).await
}

/// `avg` over floats, to the bit.
#[dialog_common::test]
async fn it_keeps_a_float_average_equal_to_a_select() -> anyhow::Result<()> {
    equivalence(the!("todo/weight"), Aggregator::Avg, &floats(), 0x5eed_0006).await
}

/// `min` over tags.
#[dialog_common::test]
async fn it_keeps_a_minimum_equal_to_a_select() -> anyhow::Result<()> {
    equivalence(the!("todo/tag"), Aggregator::Min, &texts(), 0x5eed_0007).await
}

/// `max` over integers.
#[dialog_common::test]
async fn it_keeps_a_maximum_equal_to_a_select() -> anyhow::Result<()> {
    equivalence(the!("todo/size"), Aggregator::Max, &naturals(), 0x5eed_0008).await
}

/// A tag added to one of 200 to-dos folds that one group again, and no
/// other: the first poll folds all 200, the next one.
#[dialog_common::test]
async fn it_folds_only_the_group_a_change_moves() -> anyhow::Result<()> {
    const TODOS: usize = 200;
    let (operator, branch) = opened().await?;
    let mut transaction = branch.transaction();
    for of in 0..TODOS {
        transaction = transaction
            .assert(the!("todo/title").of(entity(of)).is(format!("Task {of}")))
            .assert(the!("todo/tag").of(entity(of)).is("home".to_string()));
    }
    transaction.commit().publish().perform(&operator).await?;

    let mut subscription = branch.subscribe_fold(counted());
    let first = subscription.poll(&operator).await?.expect("initial");
    assert_eq!(first.asserted.len(), TODOS);
    assert_eq!(subscription.refolds(), TODOS);

    branch
        .transaction()
        .assert(the!("todo/tag").of(entity(77)).is("errand".to_string()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let delta = subscription.poll(&operator).await?.expect("a tag added");
    assert_eq!(
        subscription.refolds(),
        TODOS + 1,
        "one group folded again, no other"
    );
    assert_eq!(
        counts(&delta.asserted),
        BTreeMap::from([(entity(77), Value::UnsignedInt(2))])
    );
    assert_eq!(
        counts(&delta.retracted),
        BTreeMap::from([(entity(77), Value::UnsignedInt(1))])
    );
    assert_eq!(subscription.recomputes(), 2);
    Ok(())
}

/// A count and a sum standing over a stack before a session layer
/// exists take the first write, the one that creates the layer, once,
/// and each later write once: after each, the count is one more, and
/// the sum is what a select of the same fold reads. A second layer
/// created later is taken the same way.
#[dialog_common::test]
async fn a_standing_fold_takes_the_write_creating_a_layer_once() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let todo: Entity = "id:todo".parse()?;
    branch
        .transaction()
        .assert(the!("todo/title").of(todo.clone()).is("Todo".to_string()))
        .assert(the!("todo/tag").of(todo.clone()).is("primary".to_string()))
        .assert(the!("todo/size").of(todo.clone()).is(1i64))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;
    let summed = || folded(Term::from(the!("todo/size")), Aggregator::Sum);
    let mut count = stack.fold_subscription(counted());
    let mut sum = stack.fold_subscription(summed());
    count.poll(&operator).await?;
    sum.poll(&operator).await?;
    let fresh: Entity = "session:fresh".parse()?;
    let other: Entity = "session:other".parse()?;
    let steps: [(&str, i64, &Entity); 3] =
        [("a", 10, &fresh), ("b", 100, &fresh), ("c", 1000, &other)];
    let mut before = counts(sum.results());
    for (n, (tag, size, layer)) in steps.into_iter().enumerate() {
        stack
            .assert(
                the!("todo/tag")
                    .of(todo.clone())
                    .is(tag.to_string())
                    .at(layer.clone()),
            )
            .assert(
                the!("todo/size")
                    .of(todo.clone())
                    .is(size)
                    .at(layer.clone()),
            )
            .perform(&operator)
            .await?;
        count.poll(&operator).await?;
        sum.poll(&operator).await?;
        assert_eq!(
            counts(count.results()),
            BTreeMap::from([(todo.clone(), Value::UnsignedInt((n as u32 + 2).into()))]),
            "count after {tag}"
        );
        let selected = stack
            .query()
            .select(summed())
            .perform(&operator)
            .try_vec()
            .await?;
        let now = counts(sum.results());
        assert_eq!(now, counts(&selected), "sum after {tag}");
        assert_ne!(now, before, "the sum moved after {tag}");
        before = now;
    }
    Ok(())
}

/// `the` of `of`, `is` a variable or a blank, whatever number it holds.
fn paid(the: &str, kind: &str, of: &str, is: Option<&str>) -> anyhow::Result<Premise> {
    let is = match is {
        Some(name) => serde_json::json!({ "?": { "name": name } }),
        None => serde_json::json!({ "?": {} }),
    };
    let proposition: Proposition = serde_json::from_value(serde_json::json!({
        "assert": { "with": { "value": { "the": the, "as": kind, "cardinality": "many" } } },
        "where": { "this": { "?": { "name": of } }, "value": is }
    }))?;
    Ok(Premise::Assert(proposition.conformed()))
}

/// The third table of #1716: three items paid 100, 100 and 200, beside up to
/// two relations of two values read by a blank, folded from Rust. A fold is
/// over what its query selects: one that selects the item sums both that are
/// paid the same, and one that selects the pay alone sums them once.
#[dialog_common::test]
async fn it_sums_the_same_whatever_a_blank_reads() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let page: Entity = "id:page".parse()?;
    let mut writes = branch.transaction();
    for (item, pay) in [("id:m1", 100u128), ("id:m2", 100), ("id:m3", 200)] {
        let item: Entity = item.parse()?;
        writes = writes
            .assert(the!("z/item").of(page.clone()).is(item.clone()))
            .assert(the!("z/pay").of(item).is(pay));
    }
    for value in ["x1", "x2"] {
        writes = writes
            .assert(the!("z/a").of(page.clone()).is(value.to_string()))
            .assert(the!("z/b").of(page.clone()).is(value.to_string()));
    }
    writes.commit().publish().perform(&operator).await?;

    let mut table = Vec::new();
    for select in [&["page", "item", "pay"][..], &["page", "pay"][..]] {
        for blanks in [&[][..], &["z/a"][..], &["z/a", "z/b"][..]] {
            let mut premises = vec![
                paid("z/item", "entity:", "page", Some("item"))?,
                paid("z/pay", "natural:", "item", Some("pay"))?,
            ];
            for the in blanks {
                premises.push(paid(the, "text:", "page", None)?);
            }
            let query = PremiseQuery::new(premises, select.iter().copied())?;
            let fold = Fold::new(
                query.clone(),
                query,
                Reduce::new(
                    vec!["page".into()],
                    [
                        ("count", Aggregator::Count),
                        ("sum", Aggregator::Sum),
                        ("avg", Aggregator::Avg),
                        ("kinds", Aggregator::CountDistinct),
                    ]
                    .map(|(field, with)| ReduceEntry::new(field, with, Term::var("pay")))
                    .to_vec(),
                ),
            );
            let anew = branch
                .query()
                .select(fold.clone())
                .perform(&operator)
                .try_vec()
                .await?;
            let mut live = branch.subscribe_fold(fold);
            let live = live
                .poll(&operator)
                .await?
                .expect("the first poll")
                .asserted;
            let said = |rows: &[FoldConclusion]| -> Vec<String> {
                rows.iter()
                    .map(|row| {
                        ["count", "sum", "avg", "kinds"]
                            .map(|field| format!("{:?}", row.get(field)))
                            .join(" ")
                    })
                    .collect()
            };
            table.push((select.len(), blanks.len(), said(&anew), said(&live)));
        }
    }
    for (select, blanks, anew, live) in &table {
        assert_eq!(anew, live, "{select} selected, {blanks} blanks");
    }
    let mean = |sum: f64, of: f64| format!("{:?}", Some(Value::Float(sum / of)));
    for (select, _, anew, _) in &table {
        let (count, sum) = if *select == 3 { (3, 400) } else { (2, 300) };
        let whole = |of: u128| format!("{:?}", Some(Value::UnsignedInt(of)));
        let said = [
            whole(count),
            whole(sum),
            mean(sum as f64, count as f64),
            whole(2),
        ];
        assert_eq!(anew, &[said.join(" ")], "{select} selected");
    }
    Ok(())
}

/// A claim two replicas each wrote, merged, is one: `count`, `sum` and `avg`
/// of a [`Fold`] take it once, anew and live, whichever replica pulls first.
/// Two items paid the same are two, as the query selects the item.
#[dialog_common::test]
async fn it_folds_a_claim_two_replicas_wrote_once() -> anyhow::Result<()> {
    const FIELDS: [&str; 3] = ["count", "sum", "avg"];
    let page: Entity = "id:page".parse()?;
    let query = PremiseQuery::new(
        vec![
            paid("z/item", "entity:", "page", Some("item"))?,
            paid("z/pay", "natural:", "item", Some("pay"))?,
        ],
        ["page", "item", "pay"],
    )?;
    let folds = [Aggregator::Count, Aggregator::Sum, Aggregator::Avg];
    let folds = FIELDS.into_iter().zip(folds);
    let folds = folds.map(|(field, with)| ReduceEntry::new(field, with, Term::var("pay")));
    let reduce = Reduce::new(vec!["page".into()], folds.collect());
    let fold = Fold::new(query.clone(), query, reduce);
    let said = |rows: &[FoldConclusion]| -> Vec<[Option<Value>; 3]> {
        let rows = rows.iter();
        rows.map(|row| FIELDS.map(|field| row.get(field).cloned()))
            .collect()
    };
    let expected = [[
        Some(Value::UnsignedInt(3)),
        Some(Value::UnsignedInt(60)),
        Some(Value::Float(20.0)),
    ]];

    for swapped in [false, true] {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let mut replicas = Vec::new();
        // Both write two items, and one of them a third.
        for (name, items) in [("main", 3), ("other", 2)] {
            let branch = repo.branch(name).open().perform(&operator).await?;
            let mut live = branch.subscribe_fold(fold.clone());
            live.poll(&operator).await?;
            let mut writes = branch.transaction();
            for (item, pay) in [("id:m1", 10u128), ("id:m2", 40), ("id:m3", 10)]
                .into_iter()
                .take(items)
            {
                let item: Entity = item.parse()?;
                writes = writes
                    .assert(the!("z/item").of(page.clone()).is(item.clone()))
                    .assert(the!("z/pay").of(item).is(pay));
            }
            writes.commit().publish().perform(&operator).await?;
            let held = live.poll(&operator).await?.expect("its items").asserted;
            replicas.push((branch, live, held));
        }
        let order = if swapped { [1, 0] } else { [0, 1] };
        for into in order {
            let from = replicas[1 - into].0.clone();
            let branch = &replicas[into].0;
            branch.set_upstream(&from).perform(&operator).await?;
            let pull = branch.pull(crate::Download::MinimalRanges);
            pull.perform(&operator).await?;
        }
        for (branch, mut live, mut held) in replicas {
            if let Some(delta) = live.poll(&operator).await? {
                held.retain(|row| !delta.retracted.contains(row));
                held.extend(delta.asserted);
            }
            let anew = branch
                .query()
                .select(fold.clone())
                .perform(&operator)
                .try_vec()
                .await?;
            assert_eq!(said(&anew), expected, "swapped {swapped}");
            assert_eq!(said(&held), expected, "live, swapped {swapped}");
        }
    }
    Ok(())
}
