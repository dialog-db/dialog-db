//! What one changed fact costs a live query, in wall-clock time.
#![allow(missing_docs)]
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use dialog_common::ConditionalSync;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Value};
use dialog_perf::env::{Env, attribute, concept, entity, query, rule, text, var};
use dialog_query::attribute::Relation;
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::{
    Application, AttributeStatement, Conclusion, ConceptQuery, DeductiveRule, Parameters, Premise,
    Proposition, Term,
};
use dialog_repository::{LayerDeclaration, LayerType, session_layer};
use serde_json::{Value as Json, json};

type Row = (&'static str, Entity, Value, Cardinality);
const ONE: Cardinality = Cardinality::One;
const MANY: Cardinality = Cardinality::Many;

fn statement((the, of, is, cardinality): &Row) -> AttributeStatement {
    AttributeStatement {
        the: Relation::from(attribute(the)),
        of: of.clone(),
        is: is.clone(),
        cardinality: Some(*cardinality),
    }
}

fn changes(rows: &[Row], layer: Option<&Entity>, assert: bool) -> Changes {
    let mut changes = Changes::new();
    for row in rows {
        match (layer, assert) {
            (None, true) => statement(row).assert(&mut changes),
            (None, false) => statement(row).retract(&mut changes),
            (Some(layer), true) => statement(row).at(layer.clone()).assert(&mut changes),
            (Some(layer), false) => statement(row).at(layer.clone()).retract(&mut changes),
        }
    }
    changes
}

struct Shape<Q> {
    name: &'static str,
    rules: Vec<DeductiveRule>,
    seed: Vec<Row>,
    extra: Row,
    change: Row,
    query: Q,
}

fn field(the: &str, kind: &str, more: Json) -> Json {
    let mut field = json!({ "the": the, "as": kind });
    for (key, value) in more.as_object().into_iter().flatten() {
        field[key] = value.clone();
    }
    field
}

fn deduce(to: Json, from: Vec<(Json, Json)>) -> DeductiveRule {
    let when: Vec<Json> = from
        .into_iter()
        .map(|(assert, terms)| json!({ "assert": assert, "where": terms }))
        .collect();
    rule(json!({ "deduce": to, "when": when }))
}

fn with(name: &str, field: Json) -> Json {
    json!({ "with": { name: field } })
}

fn copy(from: &str, to: &str) -> DeductiveRule {
    deduce(
        with("v", field(to, "text:", json!({}))),
        vec![(
            with("s", field(from, "text:", json!({}))),
            json!({ "this": var("this"), "s": var("v") }),
        )],
    )
}

fn median(times: &[Duration]) -> f64 {
    let mut times = times.to_vec();
    times.sort();
    times[times.len() / 2].as_secs_f64() * 1e3
}

fn worst(times: &[Duration]) -> f64 {
    times.iter().max().map_or(0.0, |time| time.as_secs_f64() * 1e3)
}

async fn run<Q>(size: usize, shape: Shape<Q>) -> Result<()>
where
    Q: Application + Clone + ConditionalSync + 'static,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
{
    let notes: Entity = "memory:notes".parse()?;
    for condition in ["all-saved", "one-in-session", "one-in-memory", "change-in-session"] {
        let mut env = Env::open().await?;
        env.install(&shape.rules).await?;
        env.commit(changes(&shape.seed, None, true)).await?;
        env.reopen().await?;
        let operator = &env.operator;
        let stack = env.branch.stack().perform(operator).await?;
        stack
            .assert(LayerDeclaration::new(notes.clone(), LayerType::Branch))
            .perform(operator)
            .await?;
        let session = session_layer();
        let place = match condition {
            "one-in-session" => Some(&session),
            "one-in-memory" => Some(&notes),
            _ => None,
        };
        let extra = std::slice::from_ref(&shape.extra);
        stack.assert(changes(extra, place, true)).perform(operator).await?;
        let layer = (condition == "change-in-session").then_some(&session);

        let mut subscription = stack.subscription(shape.query.clone());
        let started = Instant::now();
        subscription.poll(operator).await?;
        let first = started.elapsed().as_secs_f64() * 1e3;
        let change = std::slice::from_ref(&shape.change);
        let (mut added, mut removed, mut writes) = (Vec::new(), Vec::new(), Vec::new());
        let (mut moved, mut anew) = ([0usize; 2], [0usize; 2]);
        let began = Instant::now();
        for round in 0..13 {
            if round > 5 && began.elapsed() > Duration::from_secs(20) {
                break;
            }
            for (at, assert) in [true, false].into_iter().enumerate() {
                let started = Instant::now();
                stack.assert(changes(change, layer, assert)).perform(operator).await?;
                let write = started.elapsed();
                let before = subscription.recomputes();
                let started = Instant::now();
                let delta = subscription.poll(operator).await?;
                let took = started.elapsed();
                let delta = delta.ok_or_else(|| {
                    anyhow::anyhow!("{} {condition} {size}: nothing moved ({assert})", shape.name)
                })?;
                moved[at] = delta.asserted.len() + delta.retracted.len();
                if round < 2 {
                    continue;
                }
                anew[at] += subscription.recomputes() - before;
                writes.push(write);
                if assert { &mut added } else { &mut removed }.push(took);
            }
        }
        let mut fresh = Vec::new();
        let mut rows = 0;
        for _ in 0..3 {
            let started = Instant::now();
            rows = stack.query().select(shape.query.clone()).perform(operator).try_vec().await?.len();
            fresh.push(started.elapsed());
        }
        ensure!(rows == subscription.results().len(), "{} {condition}: kept {} fresh {rows}", shape.name, subscription.results().len());
        for (at, (op, times)) in [("added", &added), ("removed", &removed)].into_iter().enumerate() {
            println!(
                "{}\t{size}\t{condition}\t{op}\t{:.3}\t{:.3}\t{}\t{}\t{}/{}\t{:.3}\t{:.3}\t{:.3}\t{:.3}",
                shape.name, median(times), worst(times), rows, moved[at], anew[at], times.len(),
                median(&writes), worst(&writes), median(&fresh), first
            );
        }
    }
    Ok(())
}

fn premises(parts: Vec<(Json, Vec<(&str, &str)>)>, names: &[&'static str], this: &str) -> Result<PremiseQuery> {
    let premises = parts
        .into_iter()
        .map(|(predicate, terms)| {
            let mut parameters = Parameters::new();
            for (name, variable) in terms {
                parameters.insert(name.into(), Term::var(variable));
            }
            Premise::Assert(Proposition::Concept(ConceptQuery {
                predicate: concept(predicate),
                terms: parameters,
            }))
        })
        .collect();
    Ok(PremiseQuery::new(premises, names.iter().copied())?.this(this)?)
}

fn items(size: usize, the: &'static str) -> Vec<Row> {
    (0..size).map(|n| (the, entity("item", n), text(format!("t{n}")), ONE)).collect()
}

fn node(n: usize) -> Entity {
    entity("node", n)
}

async fn shape(name: &str, size: usize) -> Result<()> {
    let many = || json!({ "cardinality": "many" });
    let title = |n: usize| -> Row { ("item/title", entity("item", n), text(format!("t{n}")), ONE) };
    let one = |the: &str| concept(with("v", field(the, "text:", json!({}))));
    match name {
        "relation" => run(size, Shape {
            name: "relation", rules: vec![], seed: items(size, "item/title"),
            extra: title(size), change: title(size + 1), query: query(&one("item/title"), &["v"], None),
        }).await,
        "join" => {
            let author = |n: usize| -> Row { ("item/author", entity("item", n), Value::Entity(entity("author", n % 64)), MANY) };
            let mut seed: Vec<Row> = (0..size).map(author).collect();
            seed.extend((0..64).map(|n| -> Row { ("author/name", entity("author", n), text(format!("a{n}")), ONE) }));
            run(size, Shape {
                name: "join", rules: vec![], seed, extra: author(size), change: author(size + 1),
                query: premises(vec![
                    (with("author", field("item/author", "entity:", many())), vec![("this", "t"), ("author", "author")]),
                    (with("name", field("author/name", "text:", json!({}))), vec![("this", "author"), ("name", "name")]),
                ], &["t", "author", "name"], "t")?,
            }).await
        }
        "rule" => run(size, Shape {
            name: "rule", rules: vec![copy("item/title", "list/title")], seed: items(size, "item/title"),
            extra: title(size), change: title(size + 1), query: query(&one("list/title"), &["v"], None),
        }).await,
        "rule-chain" => run(size, Shape {
            name: "rule-chain",
            rules: vec![copy("item/title", "hop/a"), copy("hop/a", "hop/b"), copy("hop/b", "hop/c"), copy("hop/c", "hop/d")],
            seed: items(size, "item/title"), extra: title(size), change: title(size + 1),
            query: query(&one("hop/d"), &["v"], None),
        }).await,
        "closure-short" => {
            let parent = with("parent", field("family/parent", "entity:", many()));
            let head = with("ancestor", field("family/ancestor", "entity:", many()));
            let link = |chain: usize, depth: usize| -> Row {
                let of = |depth| entity(&format!("chain-{chain}"), depth);
                ("family/parent", of(depth), Value::Entity(of(depth - 1)), MANY)
            };
            let chains = size / 8;
            run(size, Shape {
                name: "closure-short",
                rules: vec![
                    deduce(head.clone(), vec![(parent.clone(), json!({ "this": var("this"), "parent": var("ancestor") }))]),
                    deduce(head.clone(), vec![
                        (parent, json!({ "this": var("this"), "parent": var("parent") })),
                        (head.clone(), json!({ "this": var("parent"), "ancestor": var("ancestor") })),
                    ]),
                ],
                seed: (0..chains).flat_map(|chain| (1..=8).map(move |depth| link(chain, depth))).collect(),
                extra: link(chains, 1), change: link(0, 9),
                query: query(&concept(head), &["ancestor"], None),
            }).await
        }
        "carry-chain" | "carry-elected" => {
            let elected = name == "carry-elected";
            let link = |n: usize, to: usize| -> Row { ("node/parent", node(n), Value::Entity(node(to)), MANY) };
            let head = with("mark", field("node/mark", "text:", many()));
            let mut seed: Vec<Row> = (1..size).map(|n| link(n, n - 1)).collect();
            seed.push(("node/root", node(0), text("v"), MANY));
            let read = match elected {
                true => with("mark", field("node/mark", "text:", json!({}))),
                false => head.clone(),
            };
            run(size, Shape {
                name: if elected { "carry-elected" } else { "carry-chain" },
                rules: vec![
                    deduce(head.clone(), vec![(with("root", field("node/root", "text:", many())), json!({ "this": var("this"), "root": var("mark") }))]),
                    deduce(head.clone(), vec![
                        (with("parent", field("node/parent", "entity:", many())), json!({ "this": var("this"), "parent": var("parent") })),
                        (head, json!({ "this": var("parent"), "mark": var("mark") })),
                    ]),
                ],
                seed, extra: link(size, size / 2), change: link(size + 1, size - 1),
                query: query(&concept(read), &["mark"], None),
            }).await
        }
        "pick-max" => {
            let score = |n: usize, points: u128| -> Row { ("item/points", entity("item", n), Value::from(points), MANY) };
            run(size, Shape {
                name: "pick-max", rules: vec![],
                seed: (0..size).flat_map(|n| (1..4).map(move |k| score(n, k))).collect(),
                extra: score(1, 9), change: score(0, 10),
                query: query(&concept(with("points", field("item/points", "natural:", json!({ "cardinality": "many", "pick": "max" })))), &["points"], None),
            }).await
        }
        "derived-one" => {
            let note = |n: usize, k: usize| -> Row { ("item/note", entity("item", n), text(format!("n{k}")), MANY) };
            let head = with("v", field("list/note", "text:", many()));
            run(size, Shape {
                name: "derived-one",
                rules: vec![deduce(head, vec![(with("s", field("item/note", "text:", many())), json!({ "this": var("this"), "s": var("v") }))])],
                seed: (0..size).flat_map(|n| (0..2).map(move |k| note(n, k))).collect(),
                extra: note(1, 9), change: note(0, 10),
                query: query(&one("list/note"), &["v"], None),
            }).await
        }
        "record" => {
            const FIELDS: [&str; 5] = ["rec/a", "rec/b", "rec/c", "rec/d", "rec/e"];
            let cell = |n: usize, k: usize| -> Row { (FIELDS[k], entity("item", n), text(format!("{k}-{n}")), ONE) };
            let mut seed: Vec<Row> = (0..size).flat_map(|n| (0..5).map(move |k| cell(n, k))).collect();
            seed.extend((0..4).map(|k| cell(size, k)));
            let fields: Json = ["a", "b", "c", "d", "e"].iter().zip(FIELDS).map(|(name, the)| (name.to_string(), field(the, "text:", json!({})))).collect::<serde_json::Map<_, _>>().into();
            run(size, Shape {
                name: "record", rules: vec![], seed,
                extra: ("rec/a", entity("item", 1), text("other"), ONE), change: cell(size, 4),
                query: query(&concept(json!({ "with": fields })), &["a", "b", "c", "d", "e"], None),
            }).await
        }
        "optional" => {
            let note = |n: usize| -> Row { ("item/note", entity("item", n), text(format!("n{n}")), ONE) };
            let mut seed = items(size, "item/title");
            seed.extend((0..size).step_by(2).map(note));
            run(size, Shape {
                name: "optional", rules: vec![], seed, extra: note(3), change: note(1),
                query: query(&concept(json!({ "with": {
                    "title": field("item/title", "text:", json!({})),
                    "note": field("item/note", "text:", json!({ "optional": true })),
                } })), &["title", "note"], None),
            }).await
        }
        other => anyhow::bail!("no shape {other}"),
    }
}

fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(shape(&arguments[0], arguments[1].parse()?))
}
