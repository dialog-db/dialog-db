//! Spike harness (research/view-as-facts): the facts model, end to end.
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
use dialog_query::{ConceptConclusion, ConceptQuery, DeductiveRule, Parameters, Term, the};
use dialog_repository::{Delta, Subscription};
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

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn card_node() -> Json {
    json!({
        "parent": { "the": "view.card/parent", "as": "entity:" },
        "card": { "the": "view.card/card", "as": "entity:" },
        "title": { "the": "view.card/title", "as": "text:" }
    })
}

fn card_tags() -> Json {
    json!({ "tag": { "the": "view.card/tag", "as": "text:", "cardinality": "many" } })
}

fn byline_node() -> Json {
    json!({
        "parent": { "the": "view.byline/parent", "as": "entity:" },
        "author": { "the": "view.byline/author", "as": "entity:" },
        "name": { "the": "view.byline/name", "as": "text:" }
    })
}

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

fn derive(of: &str, with: &str, is: &str) -> Json {
    json!({ "assert": "entity/derive", "where": { "of": var(of), "with": var(with), "is": var(is) } })
}

/// The rules that derive the node facts: card nodes, their tags, and
/// byline nodes.
fn rules() -> Result<Vec<DeductiveRule>> {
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

fn query(with: Json) -> Result<ConceptQuery> {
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

fn field(row: &ConceptConclusion, name: &str) -> Result<Value> {
    row.view(name)
        .flatten()
        .ok_or_else(|| anyhow::anyhow!("a node row with no {name}"))?
        .to_value()
        .map_err(Into::into)
}

fn key(value: &Value) -> String {
    match value {
        Value::Entity(entity) => entity.to_string(),
        Value::String(text) => text.clone(),
        other => format!("{other:?}"),
    }
}

/// What a renderer of the facts model holds besides the tree: the path
/// of each node it rendered, by the node's entity, to place the rows
/// below it and to remove it.
#[derive(Default)]
struct Renderer {
    cards: HashMap<Entity, Vec<String>>,
    bylines: HashMap<Entity, Vec<String>>,
}

impl Renderer {
    /// The edits one poll's deltas make: card nodes, then their tags,
    /// then bylines. A node retracted and asserted with one entity is a
    /// change of the holes that differ; a card's node retracted under
    /// one parent and asserted under another in one poll is a move.
    fn edits(
        &mut self,
        cards: Option<Delta<ConceptConclusion>>,
        tags: Option<Delta<ConceptConclusion>>,
        bylines: Option<Delta<ConceptConclusion>>,
    ) -> Result<Vec<Edit>> {
        let mut edits = Vec::new();
        if let Some(delta) = cards {
            let mut gone: HashMap<Entity, (Vec<String>, Value)> = HashMap::new();
            for row in &delta.retracted {
                let path = self
                    .cards
                    .remove(row.entity())
                    .ok_or_else(|| anyhow::anyhow!("a card node retracted, not held"))?;
                gone.insert(row.entity().clone(), (path, field(row, "title")?));
            }
            let mut moved_from: HashMap<String, Vec<String>> = HashMap::new();
            for (path, _) in gone.values() {
                moved_from.insert(path[1].clone(), path.clone());
            }
            for row in &delta.asserted {
                let path = vec![key(&field(row, "parent")?), key(&field(row, "card")?)];
                let title = field(row, "title")?;
                if let Some((was, old)) = gone.remove(row.entity()) {
                    moved_from.remove(&was[1]);
                    if old != title {
                        edits.push(Edit::Set {
                            path: path.clone(),
                            hole: "title".into(),
                            value: key(&title),
                        });
                    }
                } else if let Some(from) = moved_from.remove(&path[1]) {
                    gone.retain(|_, (was, _)| *was != from);
                    edits.push(Edit::Move {
                        from,
                        to: path.clone(),
                    });
                } else {
                    edits.push(Edit::Insert {
                        path: path.clone(),
                        holes: BTreeMap::from([("title".into(), key(&title))]),
                    });
                }
                self.cards.insert(row.entity().clone(), path);
            }
            for (path, _) in gone.into_values() {
                edits.push(Edit::Remove { path });
            }
        }
        if let Some(delta) = tags {
            for row in &delta.retracted {
                if let Some(card) = self.cards.get(row.entity()) {
                    let mut path = card.clone();
                    path.push(format!("tag:{}", key(&field(row, "tag")?)));
                    edits.push(Edit::Remove { path });
                }
            }
            for row in &delta.asserted {
                let card = self
                    .cards
                    .get(row.entity())
                    .ok_or_else(|| anyhow::anyhow!("a tag of a card node not held"))?;
                let mut path = card.clone();
                path.push(format!("tag:{}", key(&field(row, "tag")?)));
                edits.push(Edit::Insert {
                    path,
                    holes: BTreeMap::new(),
                });
            }
        }
        if let Some(delta) = bylines {
            let mut gone: HashMap<Entity, Vec<String>> = HashMap::new();
            for row in &delta.retracted {
                if let Some(path) = self.bylines.remove(row.entity()) {
                    gone.insert(row.entity().clone(), path);
                }
            }
            for row in &delta.asserted {
                let parent = field(row, "parent")?;
                let Value::Entity(parent) = parent else {
                    bail!("a byline's parent is a node");
                };
                let mut path = self
                    .cards
                    .get(&parent)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("a byline under a card node not held"))?;
                path.push(format!("author:{}", key(&field(row, "author")?)));
                let name = key(&field(row, "name")?);
                if gone.remove(row.entity()).is_some() {
                    edits.push(Edit::Set {
                        path: path.clone(),
                        hole: "name".into(),
                        value: name,
                    });
                } else {
                    edits.push(Edit::Insert {
                        path: path.clone(),
                        holes: BTreeMap::from([("name".into(), name)]),
                    });
                }
                self.bylines.insert(row.entity().clone(), path);
            }
            for path in gone.into_values() {
                edits.push(Edit::Remove { path });
            }
        }
        Ok(normalize(edits))
    }

    fn held(&self) -> usize {
        self.cards.len() + self.bylines.len()
    }
}

/// The view's subscriptions and the renderer's state.
struct View {
    subscriptions: [Subscription<ConceptQuery>; 3],
    renderer: Renderer,
}

impl View {
    fn over(env: &Env) -> Result<Self> {
        let queries = [
            query(card_node())?,
            query(card_tags())?,
            query(byline_node())?,
        ];
        Ok(Self {
            subscriptions: queries.map(|query| env.branch.subscribe(query)),
            renderer: Renderer::default(),
        })
    }

    async fn poll(&mut self, env: &Env) -> Result<[Option<Delta<ConceptConclusion>>; 3]> {
        let [cards, tags, bylines] = &mut self.subscriptions;
        Ok([
            cards.poll(&env.operator).await?,
            tags.poll(&env.operator).await?,
            bylines.poll(&env.operator).await?,
        ])
    }

    fn edits(&mut self, deltas: [Option<Delta<ConceptConclusion>>; 3]) -> Result<Vec<Edit>> {
        let [cards, tags, bylines] = deltas;
        self.renderer.edits(cards, tags, bylines)
    }

    /// Node facts the subscriptions hold.
    fn rows(&self) -> usize {
        self.subscriptions
            .iter()
            .map(|subscription| subscription.results().len())
            .sum()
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

fn with_rules(mut seed: Changes) -> Result<Changes> {
    for rule in rules()? {
        rule.assert(&mut seed);
    }
    Ok(seed)
}

/// A scenario: what is written before the view stands, and each step's
/// commit after it.
struct Scenario {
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
        seed,
        steps,
        first_render,
    })
}

fn scenario(name: &str) -> Result<Scenario> {
    match name {
        "authored" => authored(),
        "tag" => large(false),
        "render" => large(true),
        other => bail!("no scenario {other}"),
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
    let mut view = View::over(&env)?;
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
            println!(
                "# held: {} node facts, {} rendered nodes",
                view.rows(),
                view.renderer.held()
            );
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
            .iter()
            .flatten()
            .map(|delta| delta.asserted.len() + delta.retracted.len())
            .sum();
        let started = Instant::now();
        let edits = timed(measured, Phase::Edits, || view.edits(deltas))?;
        let edited = started.elapsed();
        if print {
            println!("## {step}: {rows} delta rows");
            for edit in &edits {
                println!("{edit:?}");
            }
            println!(
                "# held: {} node facts, {} rendered nodes",
                view.rows(),
                view.renderer.held()
            );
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
