//! Spike harness (research/view-as-facts): the per-level nested fold,
//! end to end.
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

use std::collections::{BTreeMap, HashMap};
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
use dialog_repository::{
    LevelBroadcast, LevelChange, LevelRow, LevelSnapshot, LevelSubscription, RowKey,
};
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

/// The key of a row, as a path segment: a notebook or a card by its
/// entity, a byline as `author:<entity>`.
fn segment(row: &RowKey) -> String {
    let value = |field: &str| {
        row.values()
            .iter()
            .find(|(name, _)| name == field)
            .and_then(|(_, value)| value.as_ref())
            .map(key)
    };
    if let Some(author) = value("author") {
        format!("author:{author}")
    } else if let Some(card) = value("t") {
        card
    } else {
        value("notebook").unwrap_or_default()
    }
}

fn path(parents: &[RowKey], row: &RowKey) -> Vec<String> {
    parents
        .iter()
        .chain(std::iter::once(row))
        .map(segment)
        .collect()
}

/// The tags a card row's `tags` hole holds, as child keys.
fn tags_of(holes: &BTreeMap<String, Option<Value>>) -> Vec<String> {
    match holes.get("tags") {
        Some(Some(Value::Composite(tags))) => tags
            .items()
            .map(|tag| format!("tag:{}", key(&tag)))
            .collect(),
        _ => Vec::new(),
    }
}

/// What the renderer of the per-level subscription holds besides the
/// tree: each card's tags, to diff a changed `tags` hole.
#[derive(Default)]
struct Renderer {
    tags: HashMap<Vec<String>, Vec<String>>,
}

impl Renderer {
    /// The edits of a row asserted at `at`, with its holes and the rows
    /// below it.
    fn inserted(&mut self, edits: &mut Vec<Edit>, at: Vec<String>, row: &LevelRow) {
        let mut holes = BTreeMap::new();
        for (hole, value) in &row.holes {
            if hole == "tags" {
                continue;
            }
            if let Some(value) = value {
                holes.insert(hole.clone(), key(value));
            }
        }
        let tags = tags_of(&row.holes);
        if at.len() > 1 {
            edits.push(Edit::Insert {
                path: at.clone(),
                holes,
            });
        }
        for tag in &tags {
            let mut path = at.clone();
            path.push(tag.clone());
            edits.push(Edit::Insert {
                path,
                holes: BTreeMap::new(),
            });
        }
        if row.holes.contains_key("tags") {
            self.tags.insert(at.clone(), tags);
        }
        for child in &row.children {
            let mut path = at.clone();
            path.push(segment(&child.key));
            self.inserted(edits, path, child);
        }
    }

    fn snapshot(&mut self, snapshot: &LevelSnapshot) -> Vec<Edit> {
        let mut edits = Vec::new();
        for row in &snapshot.rows {
            self.inserted(&mut edits, vec![segment(&row.key)], row);
        }
        normalize(edits)
    }

    /// The edits of one batch. A row retracted under one parent and
    /// asserted under another with the same key is a move.
    fn batch(&mut self, changes: &[LevelChange]) -> Vec<Edit> {
        let mut edits = Vec::new();
        let mut gone: Vec<Vec<String>> = Vec::new();
        let mut came: Vec<(Vec<String>, &LevelRow)> = Vec::new();
        for change in changes {
            match change {
                LevelChange::Retracted { parents, key } => gone.push(path(parents, key)),
                LevelChange::Asserted { parents, row } => came.push((path(parents, &row.key), row)),
                LevelChange::Changed {
                    parents,
                    key: row,
                    holes,
                } => {
                    let at = path(parents, row);
                    for (hole, value) in holes {
                        if hole == "tags" {
                            let now = tags_of(holes);
                            let was = self.tags.get(&at).cloned().unwrap_or_default();
                            for tag in now.iter().filter(|tag| !was.contains(tag)) {
                                let mut path = at.clone();
                                path.push(tag.clone());
                                edits.push(Edit::Insert {
                                    path,
                                    holes: BTreeMap::new(),
                                });
                            }
                            for tag in was.iter().filter(|tag| !now.contains(tag)) {
                                let mut path = at.clone();
                                path.push(tag.clone());
                                edits.push(Edit::Remove { path });
                            }
                            self.tags.insert(at.clone(), now);
                        } else {
                            edits.push(Edit::Set {
                                path: at.clone(),
                                hole: hole.clone(),
                                value: value.as_ref().map(key).unwrap_or_default(),
                            });
                        }
                    }
                }
            }
        }
        for (to, row) in came {
            let moved = gone
                .iter()
                .position(|from| from.last() == to.last() && from.len() == to.len());
            match moved {
                Some(at) => {
                    let from = gone.remove(at);
                    if let Some(tags) = self.tags.remove(&from) {
                        self.tags.insert(to.clone(), tags);
                    }
                    edits.push(Edit::Move { from, to });
                }
                None => self.inserted(&mut edits, to, row),
            }
        }
        for path in gone {
            self.tags.remove(&path);
            edits.push(Edit::Remove { path });
        }
        normalize(edits)
    }
}

/// The per-level subscription of a scenario, standing.
enum Levels {
    Tagged(LevelSubscription<AttributeQuery, Fold<ConceptQuery, ConceptQuery>>),
    Authored(
        LevelSubscription<AttributeQuery, Fold<ConceptQuery, Fold<PremiseQuery, PremiseQuery>>>,
    ),
}

struct View {
    levels: Levels,
    renderer: Renderer,
}

impl View {
    fn over(env: &Env, kind: Kind) -> Result<Self> {
        Ok(Self {
            levels: match kind {
                Kind::Authored => Levels::Authored(env.branch.subscribe_levels(authored_fold()?)),
                Kind::Tagged => Levels::Tagged(env.branch.subscribe_levels(tagged()?)),
                Kind::Listed => Levels::Tagged(env.branch.subscribe_levels(listed()?)),
            },
            renderer: Renderer::default(),
        })
    }

    async fn poll(&mut self, env: &Env) -> Result<Option<LevelBroadcast>> {
        Ok(match &mut self.levels {
            Levels::Tagged(subscription) => subscription.poll(&env.operator).await?,
            Levels::Authored(subscription) => subscription.poll(&env.operator).await?,
        })
    }

    fn edits(&mut self, broadcast: Option<LevelBroadcast>) -> Result<Vec<Edit>> {
        Ok(match broadcast {
            None => Vec::new(),
            Some(LevelBroadcast::Full(snapshot)) => self.renderer.snapshot(&snapshot),
            Some(LevelBroadcast::Changes(batch)) => self.renderer.batch(&batch.changes),
        })
    }

    /// The outer level's refolds, and the recomputes of every level.
    fn rows(&self) -> String {
        let (outer, recomputes) = match &self.levels {
            Levels::Tagged(subscription) => (
                subscription.standing().refolds(),
                subscription.standing().recomputes(),
            ),
            Levels::Authored(subscription) => (
                subscription.standing().refolds(),
                subscription.standing().recomputes(),
            ),
        };
        format!("outer refolds {outer}, recomputes {recomputes}")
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
        let rows: usize = match &deltas {
            Some(LevelBroadcast::Changes(batch)) => batch.changes.len(),
            Some(LevelBroadcast::Full(snapshot)) => snapshot.rows.len(),
            None => 0,
        };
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
