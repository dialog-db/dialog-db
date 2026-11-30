#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use dialog_corpus::{Entity, Value};
use dialog_notation::edits::{EditError, EditedTree};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::Fold;
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::{
    AttributeQuery, ConceptConclusion, ConceptQuery, MapPattern, Output as _, Parameters, Term, the,
};

use dialog_repository::{
    Delta, ProjectedNode, Segment, TreeEdit, TreeEditReason, TreeId, TreePosition, TreeProjection,
    TreeSource,
};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Content {
    Notebook,
    Card(String),
    Tag(String),
}

fn segment(label: &str, key: Option<&str>) -> Segment {
    Segment {
        label: label.into(),
        key: key.map(|key| key.as_bytes().to_vec()),
    }
}

/// The path the labelled segments make, each keyless.
fn path(labels: &[&str]) -> TreeId {
    let mut path: Option<TreeId> = None;
    for label in labels {
        path = Some(segment(label, None).under(path.as_deref()));
    }
    path.unwrap_or_else(|| "".into())
}

/// The node `name` under the node keyed `parent`, keyed by its name.
fn node(name: &str, parent: Option<&str>, order: &str, value: Content) -> ProjectedNode<Content> {
    ProjectedNode {
        parent: parent.map(TreeId::from),
        segment: segment(name, None),
        key: Some(name.into()),
        order: order.as_bytes().to_vec(),
        value,
    }
}

fn apply<V>(tree: &mut EditedTree<V>, edits: Vec<TreeEdit<V>>) -> Result<(), EditError> {
    for edit in edits {
        tree.apply(edit)?;
    }
    Ok(())
}

#[dialog_common::test]
fn it_moves_before_an_existing_sibling_using_only_node_ids() -> anyhow::Result<()> {
    let a = node("a", None, "b", Content::Card("A".into()));
    let b = node("b", None, "a", Content::Card("B".into()));
    let child = node("tag", Some("a"), "", Content::Tag("home".into()));
    let mut projection = TreeProjection::default();
    let mut receiver = EditedTree::default();
    apply(
        &mut receiver,
        projection.apply(Delta {
            asserted: vec![a.clone(), b, child],
            retracted: vec![],
        })?,
    )?;
    assert_eq!(
        receiver.children(None).collect::<Vec<_>>(),
        [&*path(&["b"]), &*path(&["a"])]
    );
    let edits = projection.apply(Delta {
        asserted: vec![ProjectedNode {
            order: vec![],
            ..a.clone()
        }],
        retracted: vec![a],
    })?;
    assert_eq!(
        edits,
        [TreeEdit::Move {
            id: path(&["a"]),
            to: TreePosition {
                parent: None,
                before: Some(path(&["b"]))
            },
        }]
    );
    apply(&mut receiver, edits)?;
    assert_eq!(
        receiver.children(None).collect::<Vec<_>>(),
        [&*path(&["a"]), &*path(&["b"])]
    );
    assert_eq!(
        receiver.children(Some(&path(&["a"]))).collect::<Vec<_>>(),
        [&*path(&["a", "tag"])]
    );
    Ok(())
}

#[dialog_common::test]
fn it_reparents_an_existing_subtree_and_keeps_its_children() -> anyhow::Result<()> {
    let a = node("a", None, "", Content::Notebook);
    let x = node("x", Some("a"), "", Content::Card("X".into()));
    let b = node("b", Some("x"), "", Content::Notebook);
    let c = node("c", Some("b"), "a", Content::Card("C".into()));
    let tag = node("tag", Some("c"), "", Content::Tag("urgent".into()));
    let mut projection = TreeProjection::default();
    let mut receiver = EditedTree::default();
    apply(
        &mut receiver,
        projection.apply(Delta {
            asserted: vec![tag.clone(), c.clone(), b.clone(), x.clone(), a.clone()],
            retracted: vec![],
        })?,
    )?;
    // b leaves a's subtree for the root, and a moves under c, which b
    // still holds: a was at one path and is at one other, so it keeps
    // its node and x with it.
    let edits = projection.apply(Delta {
        asserted: vec![
            ProjectedNode {
                parent: Some("c".into()),
                ..a.clone()
            },
            ProjectedNode {
                parent: None,
                ..b.clone()
            },
        ],
        retracted: vec![a, b],
    })?;
    assert!(
        edits.iter().any(|edit| matches!(edit,
            TreeEdit::Insert { id, from: Some(from), .. }
                if *id == path(&["b", "c", "a"]) && *from == path(&["a"]))),
        "{edits:?}"
    );
    apply(&mut receiver, edits)?;
    assert_eq!(
        receiver.children(None).collect::<Vec<_>>(),
        [&*path(&["b"])]
    );
    assert_eq!(
        receiver
            .children(Some(&path(&["b", "c"])))
            .collect::<Vec<_>>(),
        [&*path(&["b", "c", "a"]), &*path(&["b", "c", "tag"])]
    );
    assert_eq!(
        receiver
            .children(Some(&path(&["b", "c", "a"])))
            .collect::<Vec<_>>(),
        [&*path(&["b", "c", "a", "x"])]
    );
    assert!(
        receiver
            .children(Some(&path(&["b", "c", "a", "x"])))
            .next()
            .is_none()
    );
    assert_eq!(receiver.value(&path(&["b", "c", "tag"])), Some(&tag.value));
    // c is also under x, which stands under c: a node under itself.
    let invalid = projection
        .apply(Delta {
            retracted: vec![],
            asserted: vec![ProjectedNode {
                parent: Some("x".into()),
                ..c
            }],
        })
        .expect_err("cycle");
    assert!(matches!(invalid.reason, TreeEditReason::Cycle), "{invalid}");
    Ok(())
}

#[dialog_common::test]
fn it_consolidates_contributions_and_removes_a_subtree_once() -> anyhow::Result<()> {
    let root = node("root", None, "", Content::Notebook);
    let card = node("card", Some("root"), "", Content::Card("A".into()));
    let tag = node("tag", Some("card"), "", Content::Tag("urgent".into()));
    let mut projection = TreeProjection::default();
    let mut receiver = EditedTree::default();
    apply(
        &mut receiver,
        projection.apply(Delta {
            asserted: vec![tag.clone(), card.clone(), root.clone(), tag.clone()],
            retracted: vec![],
        })?,
    )?;
    assert!(
        projection
            .apply(Delta {
                asserted: vec![],
                retracted: vec![tag.clone()],
            })?
            .is_empty()
    );
    // A child whose parent leaves stays, unpublished, until it returns.
    let edits = projection.apply(Delta {
        asserted: vec![],
        retracted: vec![root.clone()],
    })?;
    assert_eq!(
        edits,
        [TreeEdit::Remove {
            id: path(&["root"])
        }]
    );
    apply(&mut receiver, edits)?;
    apply(
        &mut receiver,
        projection.apply(Delta {
            asserted: vec![root.clone()],
            retracted: vec![],
        })?,
    )?;
    assert_eq!(
        receiver.value(&path(&["root", "card", "tag"])),
        Some(&tag.value)
    );
    let edits = projection.apply(Delta {
        asserted: vec![],
        retracted: vec![tag.clone(), card, root],
    })?;
    assert_eq!(
        edits,
        [TreeEdit::Remove {
            id: path(&["root"])
        }]
    );
    apply(&mut receiver, edits)?;
    assert!(receiver.children(None).next().is_none());
    assert!(receiver.value(&path(&["root", "card", "tag"])).is_none());
    let missing = projection
        .apply(Delta {
            asserted: vec![],
            retracted: vec![tag],
        })
        .expect_err("a retraction of what was never asserted");
    assert!(
        matches!(missing.reason, TreeEditReason::MissingContribution),
        "{missing}"
    );
    Ok(())
}

fn query(fields: &[(&str, &str, &str, &str)], subject: &str) -> anyhow::Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var(subject));
    let mut attributes = serde_json::Map::new();
    for (field, relation, kind, cardinality) in fields {
        attributes.insert(
            (*field).into(),
            serde_json::json!({
                "the": relation, "as": kind, "cardinality": cardinality
            }),
        );
        terms.insert((*field).into(), Term::var(*field));
    }
    Ok(ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({"with": attributes}))?,
        terms,
    })
}

fn card_query() -> anyhow::Result<ConceptQuery> {
    query(
        &[
            ("notebook", "todo/notebook", "entity:", "one"),
            ("title", "todo/title", "text:", "one"),
        ],
        "todo",
    )
}

fn sources(
    visits: Arc<[AtomicUsize; 3]>,
) -> anyhow::Result<[TreeSource<ConceptQuery, Content>; 3]> {
    let notebooks = query(&[("name", "notebook/title", "text:", "one")], "notebook")?;
    let cards = card_query()?;
    let tags = query(
        &[
            ("notebook", "todo/notebook", "entity:", "one"),
            ("title", "todo/title", "text:", "one"),
            ("tag", "todo/tag", "text:", "many"),
        ],
        "todo",
    )?;
    let count = |at: usize| {
        let visits = visits.clone();
        move || {
            visits[at].fetch_add(1, Ordering::Relaxed);
        }
    };
    let (count_notebook, count_card, count_tag) = (count(0_usize), count(1), count(2));
    Ok([
        TreeSource::new(notebooks, move |row: &ConceptConclusion, out| {
            count_notebook();
            out.push(notebook(row.entity()));
            Ok(())
        }),
        TreeSource::new(cards, move |row: &ConceptConclusion, out| {
            count_card();
            out.push(card(row, None)?);
            Ok(())
        }),
        TreeSource::new(tags, move |row: &ConceptConclusion, out| {
            count_tag();
            let todo = row.entity().as_str();
            let tag: String = row.get("tag")?;
            out.push(ProjectedNode {
                parent: Some(todo.into()),
                segment: segment("tag", Some(&tag)),
                key: None,
                order: tag.as_bytes().to_vec(),
                value: Content::Tag(tag),
            });
            Ok(())
        }),
    ])
}

fn notebook(entity: &Entity) -> ProjectedNode<Content> {
    ProjectedNode {
        parent: None,
        segment: segment("", Some(entity.as_str())),
        key: Some(entity.as_str().into()),
        order: vec![],
        value: Content::Notebook,
    }
}

/// A card under its notebook, ordered by its title and, given one, a
/// prefix before it.
fn card(
    row: &ConceptConclusion,
    prefix: Option<u8>,
) -> Result<ProjectedNode<Content>, dialog_query::EvaluationError> {
    let parent: Entity = row.get("notebook")?;
    let title: String = row.get("title")?;
    let mut order = title.as_bytes().to_vec();
    if let Some(prefix) = prefix {
        order.insert(0, prefix);
    }
    Ok(ProjectedNode {
        parent: Some(parent.as_str().into()),
        segment: segment("", Some(row.entity().as_str())),
        key: Some(row.entity().as_str().into()),
        order,
        value: Content::Card(title),
    })
}

/// The path of `entity` under each of `above`, all keyed by entity.
fn entity_path(above: &[&Entity]) -> TreeId {
    let mut path: Option<TreeId> = None;
    for entity in above {
        path = Some(segment("", Some(entity.as_str())).under(path.as_deref()));
    }
    path.unwrap_or_else(|| "".into())
}

fn nested_fold() -> anyhow::Result<Fold<AttributeQuery, Fold<ConceptQuery, AttributeQuery>>> {
    let text = |value: &str| Value::String(value.into());
    let cards = Fold::new(
        card_query()?,
        AttributeQuery::new(
            the!("todo/tag").into(),
            Term::<Entity>::var("todo"),
            Term::var("tag"),
            Term::blank(),
            None,
        ),
        Reduce::new(
            vec!["todo".into()],
            vec![
                ReduceEntry::new("page", Aggregator::Min, Term::var("notebook")),
                ReduceEntry::new("title", Aggregator::Min, Term::var("title")),
                ReduceEntry::new("tags", Aggregator::Distinct, Term::var("tag")),
            ],
        ),
    )
    .with_projection(
        "card",
        MapPattern::new([
            (text("id"), Term::var("todo").into()),
            (text("title"), Term::var("title").into()),
            (text("tags"), Term::var("tags").into()),
        ])?,
    );
    Ok(Fold::new(
        AttributeQuery::new(
            the!("notebook/title").into(),
            Term::<Entity>::var("page"),
            Term::blank(),
            Term::blank(),
            None,
        ),
        cards,
        Reduce::new(
            vec!["page".into()],
            vec![ReduceEntry::new(
                "cards",
                Aggregator::Distinct,
                Term::var("card"),
            )],
        ),
    ))
}

#[dialog_common::test]
async fn it_delivers_one_tag_edit_in_a_large_notebook() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let home: Entity = "id:home".parse()?;
    let work: Entity = "id:work".parse()?;
    let first: Entity = "id:todo-0000".parse()?;
    const CARDS: usize = 512;
    branch
        .transact(|tx| {
            let (home, work, first) = (&home, &work, &first);
            async move {
                let mut tx = tx
                    .assert(
                        the!("notebook/title")
                            .of(home.clone())
                            .is("Home".to_string()),
                    )
                    .assert(
                        the!("notebook/title")
                            .of(work.clone())
                            .is("Work".to_string()),
                    );
                for n in 0..CARDS {
                    let todo: Entity = format!("id:todo-{n:04}").parse()?;
                    tx = tx
                        .assert(the!("todo/notebook").of(todo.clone()).is(home.clone()))
                        .assert(the!("todo/title").of(todo).is(format!("Card {n:04}")));
                }
                anyhow::Ok(tx.assert(the!("todo/tag").of(first.clone()).is("home".to_string())))
            }
        })
        .perform(&operator)
        .await?;

    let visits = Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));
    let mut stream = branch.subscribe_tree(sources(visits.clone())?);
    let mut receiver = EditedTree::default();
    let mut folded = branch.subscribe_nested_fold(nested_fold()?);
    fn assert_send<T: dialog_common::ConditionalSend>(_: T) {}
    assert_send(stream.poll(&operator));
    apply(&mut receiver, stream.poll(&operator).await?)?;
    folded.poll(&operator).await?;
    let home_path = entity_path(&[&home]);
    let first_path = entity_path(&[&home, &first]);
    assert_eq!(receiver.children(Some(&home_path)).count(), CARDS);

    let before = visits.each_ref().map(|count| count.load(Ordering::Relaxed));
    let recomputes = stream.recomputes();
    branch
        .transact(|tx| {
            let tag = the!("todo/tag").of(first.clone()).is("urgent".to_string());
            async move { anyhow::Ok(tx.assert(tag)) }
        })
        .perform(&operator)
        .await?;
    let edits = stream.poll(&operator).await?;
    assert_eq!(
        edits,
        [TreeEdit::Insert {
            id: segment("tag", Some("urgent")).under(Some(&first_path)),
            at: TreePosition {
                parent: Some(first_path.clone()),
                before: None
            },
            value: Content::Tag("urgent".into()),
            from: None,
        }]
    );
    let after = visits.each_ref().map(|count| count.load(Ordering::Relaxed));
    assert_eq!(after, [before[0], before[1], before[2] + 1]);
    assert_eq!(stream.recomputes(), recomputes);
    apply(&mut receiver, edits)?;

    let replaced = folded
        .poll(&operator)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the whole notebook is replaced"))?;
    assert_eq!(replaced.retracted.len(), 1);
    let Some(Value::Composite(cards)) = replaced.asserted.first().and_then(|row| row.get("cards"))
    else {
        anyhow::bail!("expected collected cards");
    };
    assert_eq!(cards.len(), CARDS);
    let from_fold: BTreeMap<_, _> = cards
        .items()
        .map(|card| {
            let Value::Composite(card) = card else {
                anyhow::bail!("expected card")
            };
            let Some(Value::Entity(todo)) = card.first(&Value::String("id".into())) else {
                anyhow::bail!("expected card ID")
            };
            let Some(Value::String(title)) = card.first(&Value::String("title".into())) else {
                anyhow::bail!("expected title")
            };
            let Some(Value::Composite(tags)) = card.first(&Value::String("tags".into())) else {
                anyhow::bail!("expected tags")
            };
            Ok((
                segment("", Some(todo.as_str()))
                    .under(Some(&home_path))
                    .to_string(),
                (
                    Content::Card(title),
                    tags.items()
                        .map(|tag| match tag {
                            Value::String(tag) => Ok(Content::Tag(tag)),
                            _ => Err(anyhow::anyhow!("expected a tag")),
                        })
                        .collect::<anyhow::Result<Vec<_>>>()?,
                ),
            ))
        })
        .collect::<anyhow::Result<_>>()?;
    let value = |id: &str| {
        receiver
            .value(id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("a listed node without a value"))
    };
    let from_edits: BTreeMap<_, _> = receiver
        .children(Some(&home_path))
        .map(|todo| {
            Ok((
                todo.to_string(),
                (
                    value(todo)?,
                    receiver
                        .children(Some(todo))
                        .map(value)
                        .collect::<anyhow::Result<Vec<_>>>()?,
                ),
            ))
        })
        .collect::<anyhow::Result<_>>()?;
    assert_eq!(from_edits, from_fold);

    let fresh = branch
        .query()
        .select(nested_fold()?)
        .perform(&operator)
        .try_vec()
        .await?;
    assert!(replaced.asserted.iter().all(|row| fresh.contains(row)));

    #[cfg(not(target_arch = "wasm32"))]
    {
        use std::time::Instant;

        let mut trees = Vec::new();
        let mut folds = Vec::new();
        for step in 0..16 {
            branch
                .transact(|tx| {
                    let tag = the!("todo/tag").of(first.clone()).is("bench".to_string());
                    async move {
                        anyhow::Ok(if step % 2 == 0 {
                            tx.assert(tag)
                        } else {
                            tx.retract(tag)
                        })
                    }
                })
                .perform(&operator)
                .await?;
            let (edits, baseline) = if step % 2 == 0 {
                let start = Instant::now();
                let edits = stream.poll(&operator).await?;
                trees.push(start.elapsed());
                let start = Instant::now();
                let baseline = folded.poll(&operator).await?;
                folds.push(start.elapsed());
                (edits, baseline)
            } else {
                let start = Instant::now();
                let baseline = folded.poll(&operator).await?;
                folds.push(start.elapsed());
                let start = Instant::now();
                let edits = stream.poll(&operator).await?;
                trees.push(start.elapsed());
                (edits, baseline)
            };
            assert_eq!(edits.len(), 1);
            let baseline = baseline.ok_or_else(|| anyhow::anyhow!("the folded answer changed"))?;
            assert_eq!((baseline.asserted.len(), baseline.retracted.len()), (1, 1));
            apply(&mut receiver, edits)?;
        }
        trees.sort_unstable();
        folds.sort_unstable();
        eprintln!(
            "{CARDS} cards, 16 single-tag changes, median poll: edits {:?}, nested fold {:?}",
            trees[8], folds[8],
        );
    }

    branch
        .transact(|tx| {
            let remove = the!("todo/notebook").of(first.clone()).is(home.clone());
            let add = the!("todo/notebook").of(first.clone()).is(work.clone());
            async move { anyhow::Ok(tx.retract(remove).assert(add)) }
        })
        .perform(&operator)
        .await?;
    let edits = stream.poll(&operator).await?;
    // The card was at one path and is at one other: the insert names
    // the old path, and the receiver keeps the card and both its tags.
    let moved = entity_path(&[&work, &first]);
    assert_eq!(
        edits,
        [TreeEdit::Insert {
            id: moved.clone(),
            at: TreePosition {
                parent: Some(entity_path(&[&work])),
                before: None
            },
            value: Content::Card("Card 0000".into()),
            from: Some(first_path.clone()),
        }]
    );
    apply(&mut receiver, edits)?;
    assert_eq!(
        receiver
            .children(Some(&entity_path(&[&work])))
            .collect::<Vec<_>>(),
        [&*moved]
    );
    assert_eq!(receiver.children(Some(&moved)).count(), 2);
    assert!(receiver.value(&first_path).is_none());
    Ok(())
}

/// Cards under their notebook, ordered by title. While `skew` is set
/// the projector describes a card differently than it did when the
/// card arrived, as a projector that is not a function of its row does.
fn skewed_cards(skew: Arc<AtomicBool>) -> anyhow::Result<[TreeSource<ConceptQuery, Content>; 2]> {
    let notebooks = query(&[("name", "notebook/title", "text:", "one")], "notebook")?;
    Ok([
        TreeSource::new(notebooks, |row: &ConceptConclusion, out| {
            out.push(notebook(row.entity()));
            Ok(())
        }),
        TreeSource::new(card_query()?, move |row: &ConceptConclusion, out| {
            out.push(card(row, skew.load(Ordering::Relaxed).then_some(b'~'))?);
            Ok(())
        }),
    ])
}

fn titles<V: Clone>(tree: &EditedTree<V>, parent: &str) -> anyhow::Result<Vec<V>> {
    tree.children(Some(parent))
        .map(|card| {
            tree.value(card)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("a listed card without a value"))
        })
        .collect()
}

#[dialog_common::test]
async fn it_reseeds_after_a_failed_batch() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let home: Entity = "id:home".parse()?;
    let first: Entity = "id:todo-a".parse()?;
    let second: Entity = "id:todo-b".parse()?;
    branch
        .transact(|tx| {
            let (home, first, second) = (&home, &first, &second);
            async move {
                anyhow::Ok(
                    tx.assert(
                        the!("notebook/title")
                            .of(home.clone())
                            .is("Home".to_string()),
                    )
                    .assert(the!("todo/notebook").of(first.clone()).is(home.clone()))
                    .assert(the!("todo/title").of(first.clone()).is("A".to_string()))
                    .assert(the!("todo/notebook").of(second.clone()).is(home.clone()))
                    .assert(the!("todo/title").of(second.clone()).is("B".to_string())),
                )
            }
        })
        .perform(&operator)
        .await?;
    let skew = Arc::new(AtomicBool::new(false));
    let mut stream = branch.subscribe_tree(skewed_cards(skew.clone())?);
    let mut receiver = EditedTree::default();
    apply(&mut receiver, stream.poll(&operator).await?)?;
    assert_eq!(
        titles(&receiver, &entity_path(&[&home]))?,
        [Content::Card("A".into()), Content::Card("B".into())]
    );

    // The retraction of the old title no longer matches what arrived.
    skew.store(true, Ordering::Relaxed);
    branch
        .transact(|tx| {
            let old = the!("todo/title").of(first.clone()).is("A".to_string());
            let new = the!("todo/title").of(first.clone()).is("C".to_string());
            async move { anyhow::Ok(tx.retract(old).assert(new)) }
        })
        .perform(&operator)
        .await?;
    let edits = stream.poll(&operator).await?;
    assert!(matches!(edits.first(), Some(TreeEdit::Reset)), "{edits:?}");
    apply(&mut receiver, edits)?;
    assert_eq!(
        titles(&receiver, &entity_path(&[&home]))?,
        [Content::Card("B".into()), Content::Card("C".into())]
    );

    // A later poll is not held back by the failed batch.
    branch
        .transact(|tx| {
            let old = the!("todo/title").of(second.clone()).is("B".to_string());
            let new = the!("todo/title").of(second.clone()).is("D".to_string());
            async move { anyhow::Ok(tx.retract(old).assert(new)) }
        })
        .perform(&operator)
        .await?;
    let edits = stream.poll(&operator).await?;
    assert!(!edits.contains(&TreeEdit::Reset), "{edits:?}");
    apply(&mut receiver, edits)?;
    assert_eq!(
        titles(&receiver, &entity_path(&[&home]))?,
        [Content::Card("C".into()), Content::Card("D".into())]
    );
    Ok(())
}
