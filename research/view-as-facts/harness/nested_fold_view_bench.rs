//! Spike harness (research/view-as-facts): the nested fold, end to end.
//!
//! A view as node facts that deductive rules derive, read by ordinary
//! subscriptions, and turned into the tree edits a renderer applies.
//! Every model's harness prints the same edit lines for the same
//! scenario, so their outputs can be diffed, and measures the same
//! three phases: the commit, the poll, and turning the delta into
//! edits.
//!
//! ```text
//! view_bench edits <scenario>            print the edits of each step
//! view_bench wall <scenario> <runs>      median microseconds per phase
//! view_bench measure <scenario> <phase>  one step, <phase> measured
//! ```
//!
//! `<phase>` is `commit`, `poll` or `edits`. Under callgrind
//! (`--collect-atstart=no --toggle-collect=dialog_perf_measured`) only
//! that phase is counted, and the counting allocator's counts for it
//! are printed.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_perf::env::Env;
use dialog_query::query::PremiseQuery;
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, ConceptQuery, Conclusion as _, Fold, FoldConclusion, MapPattern, Parameters,
    Premise, Proposition, Term, the,
};
use dialog_repository::{Delta, NestedFoldSubscription};
use serde_json::{Value as Json, json};

#[global_allocator]
static ALLOCATOR: dialog_perf::allocator::Counting = dialog_perf::allocator::Counting;

/// One edit a renderer applies, addressed by the path of render keys
/// from the root: a notebook, then a card, then a tag or a byline.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Edit {
    Insert {
        path: Vec<String>,
        holes: BTreeMap<String, String>,
    },
    Set {
        path: Vec<String>,
        hole: String,
        value: String,
    },
    Move {
        from: Vec<String>,
        to: Vec<String>,
    },
    Remove {
        path: Vec<String>,
    },
}

/// Edits in the form every model's harness prints: a removed node's
/// descendants are not listed (they go with it), and a moved node's
/// children travel with it, so a child removed under the move's source
/// and inserted under its destination with the same key is dropped. An
/// inserted node's descendants are listed.
fn normalize(mut edits: Vec<Edit>) -> Vec<Edit> {
    let moves: Vec<(Vec<String>, Vec<String>)> = edits
        .iter()
        .filter_map(|edit| match edit {
            Edit::Move { from, to } => Some((from.clone(), to.clone())),
            _ => None,
        })
        .collect();
    let removed: Vec<Vec<String>> = edits
        .iter()
        .filter_map(|edit| match edit {
            Edit::Remove { path } => Some(path.clone()),
            _ => None,
        })
        .collect();
    let under =
        |path: &[String], prefix: &[String]| path.len() > prefix.len() && path.starts_with(prefix);
    edits.retain(|edit| match edit {
        Edit::Remove { path } => {
            !removed.iter().any(|other| under(path, other))
                && !moves.iter().any(|(from, _)| under(path, from))
        }
        Edit::Insert { path, .. } => !moves.iter().any(|(from, to)| {
            under(path, to) && {
                let mut source = from.clone();
                source.extend_from_slice(&path[to.len()..]);
                removed.contains(&source)
            }
        }),
        _ => true,
    });
    edits.sort();
    edits
}

fn text(s: &str) -> Value {
    Value::String(s.into())
}

/// A concept query of `with` on `?t`, each field bound as `names` says.
fn concept(with: Json, names: &[(&str, &str)]) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("t"));
    for (field, variable) in names {
        terms.insert((*field).into(), Term::var(*variable));
    }
    Ok(ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": with }))?,
        terms,
    })
}

fn titled_notebooks() -> AttributeQuery {
    AttributeQuery::new(
        Term::from(the!("notebook/title")),
        Term::<Entity>::var("notebook"),
        Term::<Any>::blank(),
        Term::blank(),
        None,
    )
}

fn card_concept() -> Result<ConceptQuery> {
    concept(
        json!({
            "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
            "title": { "the": "todo/title", "as": "text:" }
        }),
        &[("notebook", "notebook"), ("title", "todo-title")],
    )
}

fn outer<Q>(cards: Q) -> Fold<AttributeQuery, Q> {
    Fold::new(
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
    )
}

/// Notebooks of cards with their tags: two levels.
fn tagged() -> Result<Fold<AttributeQuery, Fold<ConceptQuery, ConceptQuery>>> {
    let tags = concept(
        json!({
            "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
            "tag": { "the": "todo/tag", "as": "text:", "cardinality": "many" }
        }),
        &[("notebook", "notebook"), ("tag", "tag")],
    )?;
    let cards = Fold::new(
        card_concept()?,
        tags,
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
    )?;
    Ok(outer(cards))
}

fn authorship() -> Result<PremiseQuery> {
    let card = concept(
        json!({
            "notebook": { "the": "todo/notebook", "as": "entity:", "cardinality": "many" },
            "author": { "the": "todo/author", "as": "entity:", "cardinality": "many" }
        }),
        &[("notebook", "notebook"), ("author", "author")],
    )?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("author"));
    terms.insert("name".into(), Term::var("author-name"));
    let author = ConceptQuery {
        predicate: serde_json::from_value(json!({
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

/// Notebooks of cards of bylines: three levels, the innermost a premise
/// query joining the card to its author's name.
fn authored_fold() -> Result<Authored> {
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
    let cards = Fold::new(
        card_concept()?,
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
    Ok(outer(cards))
}

fn key(value: &Value) -> String {
    match value {
        Value::Entity(entity) => entity.to_string(),
        Value::String(text) => text.clone(),
        other => format!("{other:?}"),
    }
}

/// A card as a renderer sees it: its title and its children by key (a
/// tag, or an author with its name).
#[derive(Clone, PartialEq)]
struct Card {
    holes: BTreeMap<String, String>,
    children: BTreeMap<String, Option<String>>,
}

/// The cards of a notebook's record, by card key.
fn cards_of(record: &FoldConclusion) -> Result<BTreeMap<String, Card>> {
    let Some(Value::Composite(cards)) = record.get("cards") else {
        bail!("a notebook record with no cards");
    };
    let mut held = BTreeMap::new();
    for card in cards.items() {
        let Value::Composite(card) = card else {
            bail!("a card is a record");
        };
        let id = card
            .first(&text("id"))
            .ok_or_else(|| anyhow::anyhow!("a card with no id"))?;
        let mut holes = BTreeMap::new();
        for (name, value) in card.entries() {
            let name = key(&name);
            if !matches!(name.as_str(), "id" | "tags" | "authors") {
                holes.insert(name, key(&value));
            }
        }
        let mut children = BTreeMap::new();
        if let Some(Value::Composite(tags)) = card.first(&text("tags")) {
            for tag in tags.items() {
                children.insert(format!("tag:{}", key(&tag)), None);
            }
        }
        if let Some(Value::Composite(authors)) = card.first(&text("authors")) {
            for byline in authors.items() {
                let Value::Composite(byline) = byline else {
                    bail!("a byline is a record");
                };
                let author = byline
                    .first(&text("id"))
                    .ok_or_else(|| anyhow::anyhow!("a byline with no id"))?;
                let name = byline.first(&text("name")).map(|name| key(&name));
                children.insert(format!("author:{}", key(&author)), name);
            }
        }
        held.insert(key(&id), Card { holes, children });
    }
    Ok(held)
}

fn named(name: &Option<String>) -> BTreeMap<String, String> {
    name.iter()
        .map(|name| ("name".to_string(), name.clone()))
        .collect()
}

fn inserted(edits: &mut Vec<Edit>, path: Vec<String>, card: &Card) {
    edits.push(Edit::Insert {
        path: path.clone(),
        holes: card.holes.clone(),
    });
    for (child, name) in &card.children {
        let mut at = path.clone();
        at.push(child.clone());
        edits.push(Edit::Insert {
            path: at,
            holes: named(name),
        });
    }
}

/// The edits between a card's old and new state under `path`.
fn changed(edits: &mut Vec<Edit>, path: &[String], was: &Card, now: &Card) {
    for (hole, value) in &now.holes {
        if was.holes.get(hole) != Some(value) {
            edits.push(Edit::Set {
                path: path.to_vec(),
                hole: hole.clone(),
                value: value.clone(),
            });
        }
    }
    for (child, name) in &now.children {
        let mut at = path.to_vec();
        at.push(child.clone());
        match was.children.get(child) {
            None => edits.push(Edit::Insert {
                path: at,
                holes: named(name),
            }),
            Some(old) if old != name => edits.push(Edit::Set {
                path: at,
                hole: "name".into(),
                value: name.clone().unwrap_or_default(),
            }),
            Some(_) => {}
        }
    }
    for child in was.children.keys() {
        if !now.children.contains_key(child) {
            let mut at = path.to_vec();
            at.push(child.clone());
            edits.push(Edit::Remove { path: at });
        }
    }
}

/// What the renderer of the nested fold does with a poll's record delta:
/// for each notebook retracted and asserted again, diff its old and new
/// cards into edits. A card that leaves one notebook and enters another
/// in one poll is a move, with the changes of its children under its new
/// path.
fn edits(delta: Option<Delta<FoldConclusion>>) -> Result<Vec<Edit>> {
    let Some(delta) = delta else {
        return Ok(Vec::new());
    };
    let mut old: BTreeMap<String, BTreeMap<String, Card>> = BTreeMap::new();
    for record in &delta.retracted {
        old.insert(record.this().to_string(), cards_of(record)?);
    }
    let mut new: BTreeMap<String, BTreeMap<String, Card>> = BTreeMap::new();
    for record in &delta.asserted {
        new.insert(record.this().to_string(), cards_of(record)?);
    }
    let mut edits = Vec::new();
    // A card id can be in several notebooks, so arrivals and departures
    // are kept per id, and a move pairs one of each.
    let mut gone: BTreeMap<String, Vec<(String, Card)>> = BTreeMap::new();
    let mut came: Vec<(String, String, Card)> = Vec::new();
    let notebooks: BTreeSet<&String> = old.keys().chain(new.keys()).collect();
    let empty = BTreeMap::new();
    for notebook in notebooks {
        let before = old.get(notebook).unwrap_or(&empty);
        let after = new.get(notebook).unwrap_or(&empty);
        for (id, card) in before {
            match after.get(id) {
                Some(now) if now == card => {}
                Some(now) => changed(&mut edits, &[notebook.clone(), id.clone()], card, now),
                None => gone
                    .entry(id.clone())
                    .or_default()
                    .push((notebook.clone(), card.clone())),
            }
        }
        for (id, card) in after {
            if !before.contains_key(id) {
                came.push((id.clone(), notebook.clone(), card.clone()));
            }
        }
    }
    for (id, to, card) in came {
        match gone.get_mut(&id).and_then(Vec::pop) {
            Some((from, was)) => {
                let to = vec![to, id.clone()];
                edits.push(Edit::Move {
                    from: vec![from, id],
                    to: to.clone(),
                });
                changed(&mut edits, &to, &was, &card);
            }
            None => inserted(&mut edits, vec![to, id], &card),
        }
    }
    for (id, left) in gone {
        for (from, _) in left {
            edits.push(Edit::Remove {
                path: vec![from, id.clone()],
            });
        }
    }
    Ok(normalize(edits))
}

/// The nested fold of a scenario, standing.
enum View {
    Tagged(NestedFoldSubscription<AttributeQuery, Fold<ConceptQuery, ConceptQuery>>),
    Authored(
        NestedFoldSubscription<
            AttributeQuery,
            Fold<ConceptQuery, Fold<PremiseQuery, PremiseQuery>>,
        >,
    ),
}

impl View {
    fn over(env: &Env, kind: Kind) -> Result<Self> {
        Ok(match kind {
            Kind::Authored => View::Authored(env.branch.subscribe_nested_fold(authored_fold()?)),
            Kind::Tagged => View::Tagged(env.branch.subscribe_nested_fold(tagged()?)),
            Kind::Listed => View::Tagged(env.branch.subscribe_nested_fold(listed()?)),
        })
    }

    async fn poll(&mut self, env: &Env) -> Result<Option<Delta<FoldConclusion>>> {
        Ok(match self {
            View::Tagged(subscription) => subscription.poll(&env.operator).await?,
            View::Authored(subscription) => subscription.poll(&env.operator).await?,
        })
    }

    fn edits(&mut self, delta: Option<Delta<FoldConclusion>>) -> Result<Vec<Edit>> {
        edits(delta)
    }

    /// The records the standing fold keeps at its outermost level, and
    /// its recomputes.
    fn rows(&self) -> String {
        let (records, recomputes) = match self {
            View::Tagged(subscription) => {
                (subscription.results().count(), subscription.recomputes())
            }
            View::Authored(subscription) => {
                (subscription.results().count(), subscription.recomputes())
            }
        };
        format!("{records} notebook records, recomputes {recomputes}")
    }
}

fn entity(name: &str) -> Result<Entity> {
    Ok(format!("id:{name}").parse()?)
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

fn with_rules(seed: Changes) -> Result<Changes> {
    Ok(seed)
}

/// A scenario: what is written before the view stands, and each step's
/// commit after it.
/// Which view a scenario stands.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Tagged,
    Authored,
    Listed,
}

struct Scenario {
    kind: Kind,
    seed: Changes,
    steps: Vec<(String, Changes)>,
    /// Whether the measured step is the first render, not a commit.
    first_render: bool,
}

fn authored() -> Result<Scenario> {
    let (home, work) = (entity("home")?, entity("work")?);
    let (one, shared, three) = (entity("one")?, entity("shared")?, entity("three")?);
    let (ann, bob) = (entity("ann")?, entity("bob")?);
    let seed = with_rules(changes(|changes| {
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
    }))?;
    let steps = vec![
        (
            "Bob added to three".into(),
            changes(|changes| {
                the!("todo/author")
                    .of(three.clone())
                    .is(bob.clone())
                    .assert(changes)
            }),
        ),
        (
            "Ann renamed Anne".into(),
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
            "one moved from home to work".into(),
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
            "Bob taken from one".into(),
            changes(|changes| {
                the!("todo/author")
                    .of(one.clone())
                    .is(bob.clone())
                    .retract(changes)
            }),
        ),
        (
            "shared taken out of home".into(),
            changes(|changes| {
                the!("todo/notebook")
                    .of(shared.clone())
                    .is(home.clone())
                    .retract(changes)
            }),
        ),
    ];
    Ok(Scenario {
        kind: Kind::Authored,
        seed,
        steps,
        first_render: false,
    })
}

fn large(first_render: bool) -> Result<Scenario> {
    let work = entity("work")?;
    let cards: Vec<Entity> = (0..512)
        .map(|n| entity(&format!("card-{n:03}")))
        .collect::<Result<_>>()?;
    let seed = with_rules(changes(|changes| {
        notebook(changes, &work);
        for (n, id) in cards.iter().enumerate() {
            card(changes, id, &format!("Card {n}"), &[&work]);
            the!("todo/tag")
                .of(id.clone())
                .is("todo".to_string())
                .assert(changes);
        }
    }))?;
    let target = cards[17].clone();
    let steps = if first_render {
        Vec::new()
    } else {
        vec![(
            "one tag".into(),
            changes(|changes| {
                the!("todo/tag")
                    .of(target.clone())
                    .is("urgent".to_string())
                    .assert(changes)
            }),
        )]
    };
    Ok(Scenario {
        kind: Kind::Tagged,
        seed,
        steps,
        first_render,
    })
}

/// A flat list of `size` rows, each with a label and a position, under
/// one list; the operations tonk's own timing runs on a notebook of
/// blocks, one step each.
fn list(size: usize, operation: &str) -> Result<Scenario> {
    let all = entity("list")?;
    let rows: Vec<Entity> = (0..=size)
        .map(|n| entity(&format!("row-{n:04}")))
        .collect::<Result<_>>()?;
    let row = |changes: &mut Changes, n: usize| {
        the!("row/list")
            .of(rows[n].clone())
            .is(all.clone())
            .assert(changes);
        the!("row/label")
            .of(rows[n].clone())
            .is(format!("Row {n}"))
            .assert(changes);
        the!("row/position")
            .of(rows[n].clone())
            .is(n as u64)
            .assert(changes);
    };
    let seed = changes(|changes| {
        the!("list/title")
            .of(all.clone())
            .is("List".to_string())
            .assert(changes);
        for n in 0..size {
            row(changes, n);
        }
    });
    let target = rows[size / 3].clone();
    let step = match operation {
        "render" => None,
        "edit" => Some(changes(|changes| {
            the!("row/label")
                .of(target.clone())
                .is(format!("Row {}", size / 3))
                .retract(changes);
            the!("row/label")
                .of(target.clone())
                .is("Edited".to_string())
                .assert(changes);
        })),
        "add" => Some(changes(|changes| row(changes, size))),
        "move" => Some(changes(|changes| {
            the!("row/position")
                .of(target.clone())
                .is((size / 3) as u64)
                .retract(changes);
            the!("row/position")
                .of(target.clone())
                .is((size - 1) as u64 * 2 + 1)
                .assert(changes);
        })),
        "remove" => Some(changes(|changes| {
            the!("row/list")
                .of(target.clone())
                .is(all.clone())
                .retract(changes);
            the!("row/label")
                .of(target.clone())
                .is(format!("Row {}", size / 3))
                .retract(changes);
            the!("row/position")
                .of(target.clone())
                .is((size / 3) as u64)
                .retract(changes);
        })),
        other => bail!("no list operation {other}"),
    };
    Ok(Scenario {
        kind: Kind::Listed,
        seed,
        steps: step
            .map(|step| vec![(operation.to_string(), step)])
            .unwrap_or_default(),
        first_render: operation == "render",
    })
}

/// The rows of the list, each with its label and position, carried by
/// `min` of what the rows' groups query binds: two levels, the outer one
/// collecting.
fn listed() -> Result<Fold<AttributeQuery, Fold<ConceptQuery, ConceptQuery>>> {
    let rows = || {
        concept(
            json!({
                "notebook": { "the": "row/list", "as": "entity:" },
                "label": { "the": "row/label", "as": "text:" },
                "position": { "the": "row/position", "as": "natural:" }
            }),
            &[
                ("notebook", "notebook"),
                ("label", "row-label"),
                ("position", "row-position"),
            ],
        )
    };
    let cards = Fold::new(
        rows()?,
        rows()?,
        Reduce::new(
            vec!["t".into(), "notebook".into()],
            vec![
                ReduceEntry::new("title", Aggregator::Min, Term::var("row-label")),
                ReduceEntry::new("position", Aggregator::Min, Term::var("row-position")),
            ],
        ),
    )
    .with_projection(
        "card",
        MapPattern::new([
            (text("id"), Term::var("t").into()),
            (text("title"), Term::var("title").into()),
            (text("position"), Term::var("position").into()),
        ])?,
    )?;
    Ok(Fold::new(
        AttributeQuery::new(
            Term::from(the!("list/title")),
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

fn scenario(name: &str) -> Result<Scenario> {
    match name {
        "authored" => authored(),
        "tag" => large(false),
        "render" => large(true),
        other => {
            let Some((size, operation)) = other
                .strip_prefix("list")
                .and_then(|rest| rest.split_once('-'))
            else {
                bail!("no scenario {other}");
            };
            list(size.parse()?, operation)
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Commit,
    Poll,
    Edits,
}

/// Run `body`, measured when `phase` is the one asked for.
fn timed<T>(asked: Option<Phase>, phase: Phase, body: impl FnOnce() -> T) -> T {
    if asked == Some(phase) {
        let mut out = None;
        dialog_perf::allocator::start();
        dialog_perf::measured(|| out = Some(body()));
        let counts = dialog_perf::allocator::stop();
        eprintln!("allocations {counts:?}");
        out.expect("the measured phase ran")
    } else {
        body()
    }
}

/// One run of `scenario`: seed, stand the view, and for each step its
/// commit, poll and edits, each timed; the first render's poll and
/// edits when the scenario is one.
fn run(
    runtime: &tokio::runtime::Runtime,
    scenario: Scenario,
    measured: Option<Phase>,
    print: bool,
) -> Result<Vec<[Duration; 3]>> {
    let env = runtime.block_on(Env::open())?;
    runtime.block_on(env.commit(scenario.seed))?;
    let mut view = View::over(&env, scenario.kind)?;
    let mut times = Vec::new();
    if scenario.first_render {
        let started = Instant::now();
        let deltas = timed(measured, Phase::Poll, || runtime.block_on(view.poll(&env)))?;
        let polled = started.elapsed();
        let started = Instant::now();
        let edits = timed(measured, Phase::Edits, || view.edits(deltas))?;
        let edited = started.elapsed();
        if print {
            println!("# first render: {} edits", edits.len());
            println!("# held: {}", view.rows());
        }
        times.push([Duration::ZERO, polled, edited]);
        return Ok(times);
    }
    let deltas = runtime.block_on(view.poll(&env))?;
    let first = view.edits(deltas)?;
    if print {
        println!("# first render: {} edits", first.len());
    }
    for (step, change) in scenario.steps {
        let started = Instant::now();
        timed(measured, Phase::Commit, || {
            runtime.block_on(env.commit(change))
        })?;
        let committed = started.elapsed();
        let started = Instant::now();
        let deltas = timed(measured, Phase::Poll, || runtime.block_on(view.poll(&env)))?;
        let polled = started.elapsed();
        let rows: usize = deltas
            .as_ref()
            .map_or(0, |delta| delta.asserted.len() + delta.retracted.len());
        let started = Instant::now();
        let edits = timed(measured, Phase::Edits, || view.edits(deltas))?;
        let edited = started.elapsed();
        if print {
            println!("## {step}: {rows} delta rows");
            for edit in &edits {
                println!("{edit:?}");
            }
            println!("# held: {}", view.rows());
        }
        times.push([committed, polled, edited]);
    }
    Ok(times)
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    match args.get(1).map(String::as_str) {
        Some("edits") => {
            run(&runtime, scenario(&args[2])?, None, true)?;
        }
        Some("wall") => {
            let runs: usize = args.get(3).map_or(Ok(15), |runs| runs.parse())?;
            let mut samples: Vec<Vec<[Duration; 3]>> = Vec::new();
            for _ in 0..runs {
                samples.push(run(&runtime, scenario(&args[2])?, None, false)?);
            }
            let steps = samples[0].len();
            for step in 0..steps {
                let median = |phase: usize| {
                    let mut times: Vec<Duration> =
                        samples.iter().map(|run| run[step][phase]).collect();
                    times.sort_unstable();
                    times[times.len() / 2].as_secs_f64() * 1e6
                };
                println!(
                    "step {step}: commit {:.0} us, poll {:.0} us, edits {:.0} us (median of {runs})",
                    median(0),
                    median(1),
                    median(2)
                );
            }
        }
        Some("measure") => {
            let phase = match args.get(3).map(String::as_str) {
                Some("commit") => Phase::Commit,
                Some("poll") => Phase::Poll,
                Some("edits") => Phase::Edits,
                _ => bail!("phase: commit, poll or edits"),
            };
            run(&runtime, scenario(&args[2])?, Some(phase), false)?;
        }
        _ => bail!("usage: view_bench edits|wall|measure <scenario> [runs|phase]"),
    }
    Ok(())
}
