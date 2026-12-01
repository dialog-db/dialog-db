//! Spike (research/view-as-facts): a rendered view as flat node facts
//! that deductive rules derive, read by ordinary subscriptions. Each
//! test prints what each subscription's delta held per commit and how
//! often it evaluated its query whole, and asserts that what it holds
//! equals a fresh select after every commit.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use dialog_corpus::{Changes, Entity, Statement as _};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::{ConceptQuery, DeductiveRule, Output as _, Parameters, Term, the};
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Value as Json, json};

use crate::helpers::test_repo;
use crate::{Branch, Subscription};

type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

async fn opened() -> anyhow::Result<(Operator, Branch)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    Ok((operator, branch))
}

fn entity(name: &str) -> anyhow::Result<Entity> {
    Ok(format!("id:{name}").parse()?)
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A card node's fields: the node it is under, the card it renders and
/// the card's title.
fn card_node() -> Json {
    json!({
        "parent": { "the": "view.card/parent", "as": "entity:" },
        "card": { "the": "view.card/card", "as": "entity:" },
        "title": { "the": "view.card/title", "as": "text:" }
    })
}

/// A card node's tags, one row each.
fn card_tags() -> Json {
    json!({ "tag": { "the": "view.card/tag", "as": "text:", "cardinality": "many" } })
}

/// A byline node's fields: the card node it is under, the author it
/// renders and the author's name.
fn byline_node() -> Json {
    json!({
        "parent": { "the": "view.byline/parent", "as": "entity:" },
        "author": { "the": "view.byline/author", "as": "entity:" },
        "name": { "the": "view.byline/name", "as": "text:" }
    })
}

/// The premises a node rule starts from: the card `?card` in the
/// notebook `?notebook`, which has a title, reading `with` of the card
/// as `bound` says.
fn in_notebook(mut with: Json, mut bound: Json) -> Vec<Json> {
    with["notebook"] = json!({ "the": "todo/notebook", "as": "entity:", "cardinality": "many" });
    bound["this"] = var("card");
    bound["notebook"] = var("notebook");
    vec![
        json!({ "assert": { "with": with }, "where": bound }),
        json!({
            "assert": { "with": { "title": { "the": "notebook/title", "as": "text:" } } },
            "where": { "this": var("notebook"), "title": var("named") }
        }),
    ]
}

/// `entity/derive` of `of` with `with`, as `is`.
fn derive(of: &str, with: &str, is: &str) -> Json {
    json!({ "assert": "entity/derive", "where": { "of": var(of), "with": var(with), "is": var(is) } })
}

/// The rules that derive the view's node facts from the to-dos:
///
/// - a card node, the entity derived from the card and its notebook,
///   under the notebook, with the card's title;
/// - a card node's tags;
/// - a byline node, the entity derived from the card node and the
///   author, under the card node, with the author's name, which is a
///   fact of another entity.
fn rules() -> anyhow::Result<Vec<DeductiveRule>> {
    let mut cards = in_notebook(
        json!({ "title": { "the": "todo/title", "as": "text:" } }),
        json!({ "title": var("title") }),
    );
    cards.push(derive("card", "notebook", "this"));
    cards
        .push(json!({ "assert": "==", "where": { "this": var("notebook"), "is": var("parent") } }));
    let mut tagged = in_notebook(
        json!({ "tag": { "the": "todo/tag", "as": "text:", "cardinality": "many" } }),
        json!({ "tag": var("tag") }),
    );
    tagged.push(derive("card", "notebook", "this"));
    let mut authored = in_notebook(
        json!({ "author": { "the": "todo/author", "as": "entity:", "cardinality": "many" } }),
        json!({ "author": var("author") }),
    );
    authored.push(json!({
        "assert": { "with": { "name": { "the": "author/name", "as": "text:" } } },
        "where": { "this": var("author"), "name": var("name") }
    }));
    authored.push(derive("card", "notebook", "parent"));
    authored.push(derive("parent", "author", "this"));
    Ok(vec![
        serde_json::from_value(json!({ "deduce": { "with": card_node() }, "when": cards }))?,
        serde_json::from_value(json!({ "deduce": { "with": card_tags() }, "when": tagged }))?,
        serde_json::from_value(json!({ "deduce": { "with": byline_node() }, "when": authored }))?,
    ])
}

/// A query of the concept `with`, each field and `this` bound to a
/// variable of its name.
fn query(with: Json) -> anyhow::Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    for field in with
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("a concept's fields"))?
        .keys()
    {
        terms.insert(field.clone(), Term::var(field.as_str()));
    }
    Ok(ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": with }))?,
        terms,
    })
}

/// Each row of a concept conclusion, as its entity and each field's
/// value, spelled to compare as a set.
fn spelled<'a>(
    rows: impl IntoIterator<Item = &'a dialog_query::ConceptConclusion>,
) -> BTreeSet<String> {
    rows.into_iter()
        .map(|row| {
            let fields: Vec<String> = row
                .terms()
                .keys()
                .filter(|field| field.as_str() != "this")
                .map(|field| {
                    let value = row
                        .view(field)
                        .flatten()
                        .map(|value| format!("{:?}", value.to_value()));
                    format!("{field}={value:?}")
                })
                .collect();
            format!("{} {}", row.entity(), fields.join(" "))
        })
        .collect()
}

/// What a commit did to one subscription: the rows its delta held, and
/// whether it evaluated its query whole.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
struct Moved {
    asserted: usize,
    retracted: usize,
    recomputed: usize,
}

/// The view's three subscriptions, and what each holds checked against a
/// fresh select after each poll.
struct View {
    queries: [ConceptQuery; 3],
    subscriptions: [Subscription<ConceptQuery>; 3],
}

impl View {
    fn over(branch: &Branch) -> anyhow::Result<Self> {
        let queries = [
            query(card_node())?,
            query(card_tags())?,
            query(byline_node())?,
        ];
        let subscriptions = queries.clone().map(|query| branch.subscribe(query));
        Ok(Self {
            queries,
            subscriptions,
        })
    }

    /// Poll each subscription, check it against a select, and say what
    /// each delta held.
    async fn poll(&mut self, branch: &Branch, operator: &Operator) -> anyhow::Result<[Moved; 3]> {
        let mut moved = [Moved::default(); 3];
        for (n, subscription) in self.subscriptions.iter_mut().enumerate() {
            let before = subscription.recomputes();
            if let Some(delta) = subscription.poll(operator).await? {
                moved[n].asserted = delta.asserted.len();
                moved[n].retracted = delta.retracted.len();
            }
            moved[n].recomputed = subscription.recomputes() - before;
            let selected = branch
                .query()
                .select(self.queries[n].clone())
                .perform(operator)
                .try_vec()
                .await?;
            assert_eq!(
                spelled(subscription.results().iter()),
                spelled(&selected),
                "subscription {n} holds what a select gives"
            );
        }
        Ok(moved)
    }

    fn rows(&self) -> [usize; 3] {
        self.subscriptions
            .each_ref()
            .map(|subscription| subscription.results().len())
    }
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

fn changes(statements: impl FnOnce(&mut Changes)) -> Changes {
    let mut changes = Changes::new();
    statements(&mut changes);
    changes
}

fn notebook(changes: &mut Changes, notebook: &Entity) {
    the!("notebook/title")
        .of(notebook.clone())
        .is("Notebook".to_string())
        .assert(changes);
}

fn card(changes: &mut Changes, card: &Entity, title: &str, notebooks: &[&Entity]) {
    the!("todo/title")
        .of(card.clone())
        .is(title.to_string())
        .assert(changes);
    for notebook in notebooks {
        the!("todo/notebook")
            .of(card.clone())
            .is((*notebook).clone())
            .assert(changes);
    }
}

/// Authors per card per notebook, as node facts: what each commit moved
/// in each subscription (card nodes, card tags, bylines), and how often
/// each evaluated its query whole.
#[dialog_common::test]
async fn spike_a_repeat_nested_under_a_repeat_as_facts() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let (home, work) = (entity("home")?, entity("work")?);
    let (one, shared, three) = (entity("one")?, entity("shared")?, entity("three")?);
    let (ann, bob) = (entity("ann")?, entity("bob")?);
    let mut seed = changes(|changes| {
        notebook(changes, &home);
        notebook(changes, &work);
        card(changes, &one, "One", &[&home]);
        card(changes, &shared, "Shared", &[&home, &work]);
        card(changes, &three, "Three", &[&work]);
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
    });
    for rule in rules()? {
        rule.assert(&mut seed);
    }
    commit(&branch, &operator, seed).await?;
    let mut view = View::over(&branch)?;
    let first = view.poll(&branch, &operator).await?;
    eprintln!("first poll: {first:?}, rows held {:?}", view.rows());

    let steps: Vec<(&str, Changes)> = vec![
        (
            "Bob added to three",
            changes(|changes| {
                the!("todo/author")
                    .of(three.clone())
                    .is(bob.clone())
                    .assert(changes)
            }),
        ),
        (
            "Ann renamed Anne",
            changes(|changes| {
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
            "one moved from home to work",
            changes(|changes| {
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
            "Bob taken from one",
            changes(|changes| {
                the!("todo/author")
                    .of(one.clone())
                    .is(bob.clone())
                    .retract(changes)
            }),
        ),
        (
            "shared taken out of home",
            changes(|changes| {
                the!("todo/notebook")
                    .of(shared.clone())
                    .is(home.clone())
                    .retract(changes)
            }),
        ),
    ];
    for (step, change) in steps {
        commit(&branch, &operator, change).await?;
        let moved = view.poll(&branch, &operator).await?;
        eprintln!("{step}: {moved:?}, rows held {:?}", view.rows());
    }
    Ok(())
}

/// One tag added to one of 512 cards in a notebook, as node facts: what
/// the commit moved in each subscription, and how often each evaluated
/// its query whole.
#[dialog_common::test]
async fn spike_one_tag_in_a_large_notebook_as_facts() -> anyhow::Result<()> {
    let (operator, branch) = opened().await?;
    let work = entity("work")?;
    let cards: Vec<Entity> = (0..512)
        .map(|n| entity(&format!("card-{n:03}")))
        .collect::<anyhow::Result<_>>()?;
    let mut seed = changes(|changes| {
        notebook(changes, &work);
        for (n, id) in cards.iter().enumerate() {
            card(changes, id, &format!("Card {n}"), &[&work]);
            the!("todo/tag")
                .of(id.clone())
                .is("todo".to_string())
                .assert(changes);
        }
    });
    for rule in rules()? {
        rule.assert(&mut seed);
    }
    commit(&branch, &operator, seed).await?;
    let mut view = View::over(&branch)?;
    let first = view.poll(&branch, &operator).await?;
    eprintln!("first poll: {first:?}, rows held {:?}", view.rows());
    commit(
        &branch,
        &operator,
        changes(|changes| {
            the!("todo/tag")
                .of(cards[17].clone())
                .is("urgent".to_string())
                .assert(changes)
        }),
    )
    .await?;
    let moved = view.poll(&branch, &operator).await?;
    eprintln!("one tag: {moved:?}, rows held {:?}", view.rows());
    Ok(())
}
