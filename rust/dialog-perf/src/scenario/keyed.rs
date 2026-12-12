//! Reads of a keyed collection: the entries of one domain of attributes
//! under one entity, the name half of each entry's attribute its key. A
//! chat log keyed by position, read a window of keys at a time by a rule
//! whose bounds are constants (#950), and read from its end, the greatest
//! keys first (#954). Each read should take the rows of its range, not
//! the collection.

use std::future::Future;
use std::pin::Pin;

use anyhow::Result;
use dialog_corpus::{Cardinality, Entity, Instruction, Value};
use dialog_query::{ConceptQuery, Keyed, Parameters, Term};

use super::{Outcome, Prepared};
use crate::env::{Env, concept, entity, fact, rule, text, var};

/// The domain of the log's entries.
const DOMAIN: &str = "chat.log";

/// How many keys a window holds, and how many a read from the end takes.
const WIDTH: usize = 50;

/// The entity that holds the log.
fn log() -> Entity {
    entity("log", 0)
}

/// The key of the entry at `position`. Its padding orders the keys as the
/// positions.
fn key(position: usize) -> String {
    format!("n{position:05}")
}

/// An env holding a log of `size` entries, each naming a message with a
/// body.
async fn chat(size: usize) -> Result<Env> {
    let mut env = Env::open().await?;
    let log = log();
    let facts = (0..size).flat_map(|position| {
        let message = entity("message", position);
        [
            Instruction::Assert(
                fact(
                    &log,
                    &format!("{DOMAIN}/{}", key(position)),
                    Value::Entity(message.clone()),
                ),
                Cardinality::Many,
            ),
            Instruction::Assert(
                fact(&message, "chat/body", text(format!("message {position}"))),
                Cardinality::One,
            ),
        ]
    });
    env.commit(facts.collect()).await?;
    env.reopen().await?;
    Ok(env)
}

/// The window's head, the key and the body of each message in it.
fn page() -> serde_json::Value {
    serde_json::json!({ "with": {
        "key": { "the": "chat.page/key", "as": "text:" },
        "body": { "the": "chat.page/body", "as": "text:" }
    }})
}

/// The rule of the window `[lower, lower + WIDTH)` of the log, its bounds
/// constants: the shape #950 restates as a range of the attribute.
fn window(lower: usize) -> dialog_query::DeductiveRule {
    rule(serde_json::json!({
        "deduce": page(),
        "when": [
            {
                "assert": { "with": { "log": {
                    "the": { "domain": DOMAIN, "keyed": "dictionary" },
                    "as": "entity:",
                    "pick": "all"
                }}},
                "where": {
                    "this": { "entity:": log().to_string() },
                    "log": { "the": var("key"), "is": var("this") }
                }
            },
            {
                "assert": { "with": { "body": { "the": "chat/body", "as": "text:" } } },
                "where": { "this": var("this"), "body": var("body") }
            },
            { "assert": ">=", "where": { "of": var("key"), "with": key(lower) } },
            { "assert": "<", "where": { "of": var("key"), "with": key(lower + WIDTH) } }
        ]
    }))
}

/// The query of every row of the window.
fn rows() -> ConceptQuery {
    let mut terms = Parameters::new();
    for name in ["this", "key", "body"] {
        terms.insert(name.into(), Term::var(name));
    }
    ConceptQuery {
        predicate: concept(page()),
        terms,
    }
}

struct Range {
    env: Env,
    size: usize,
}

impl Prepared for Range {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            // A counting subscription's first poll is one evaluation of the
            // window, as a read is, with the rows its scans gave counted.
            let mut subscription = self.env.branch.subscribe(rows()).counting();
            let delta = subscription.poll(&self.env.operator).await?;
            let found = delta.map(|delta| delta.asserted).unwrap_or_default();
            let mut keys = found
                .iter()
                .map(|row| row.get::<String>("key"))
                .collect::<Result<Vec<_>, _>>()?;
            keys.sort();
            let lower = self.size / 2;
            let expected: Vec<String> = (lower..lower + WIDTH).map(key).collect();
            anyhow::ensure!(keys == expected, "the window answers its {WIDTH} keys");
            let read = subscription
                .rows_read()
                .ok_or_else(|| anyhow::anyhow!("a counting subscription counts"))?;
            self.env.count("rows.read", read as u64);
            Ok(Outcome::from([("rows".into(), found.len() as u64)]))
        })
    }
}

/// `read-keyed-range`: a log of `size` entries, each naming a message
/// with a body, and the rule of a window of [`WIDTH`] keys in its
/// middle, its bounds constants; then one read of the window, its rows
/// read the counter `rows.read`.
pub async fn range(size: usize) -> Result<Box<dyn Prepared>> {
    let env = chat(size).await?;
    env.install(&[window(size / 2)]).await?;
    Ok(Box::new(Range { env, size }))
}

struct End {
    env: Env,
    size: usize,
}

impl Prepared for End {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let read = self
                .env
                .branch
                .query()
                .keys(log(), DOMAIN.parse()?, Keyed::Dictionary, None, WIDTH)
                .perform(&self.env.operator)
                .await?;
            let expected: Vec<String> = (self.size - WIDTH..self.size).rev().map(key).collect();
            anyhow::ensure!(
                read.keys == expected,
                "the {WIDTH} greatest keys, the greatest first"
            );
            self.env.count("keys.rows", read.rows as u64);
            Ok(Outcome::from([("keys".into(), read.keys.len() as u64)]))
        })
    }
}

/// `read-keyed-end`: a log of `size` entries, its blocks let go of, then
/// one read of its [`WIDTH`] greatest keys: the blocks it faults in are
/// about one path of the tree and the leaves of the keys it takes.
pub async fn end(size: usize) -> Result<Box<dyn Prepared>> {
    let env = chat(size).await?;
    env.forget();
    Ok(Box::new(End { env, size }))
}
