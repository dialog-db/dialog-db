//! The write path: bulk and per-row commits, commits that rewrite one
//! standing key every time, writes that succeed standing claims, writes
//! to a relation a rule derives, writes that dispatch a chain of
//! inductive rules, and a write that moves a derived relation an
//! inductive rule reads beside a command no one wrote.
// Measures the one-shot `.commit().publish().perform(..)` the gates were
// recorded with; moving it to `Branch::transact` is the maintainer's call.
#![allow(deprecated)]

use std::future::Future;
use std::pin::Pin;

use anyhow::Result;
use dialog_corpus::{Cardinality, Value};
use dialog_query::InductiveRule;

use super::{Outcome, Prepared, seed_stuff};
use crate::env::{Env, assert_all, entity, fact, rule, text, var};

struct Batch {
    env: Env,
    size: usize,
}

impl Prepared for Batch {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            seed_stuff(&self.env, self.size, Cardinality::Many).await?;
            Ok(Outcome::from([("facts".into(), 2 * self.size as u64)]))
        })
    }
}

/// `commit-batch`: an empty branch, then one transaction of `size`
/// entities.
pub async fn batch(size: usize) -> Result<Box<dyn Prepared>> {
    let env = Env::open().await?;
    Ok(Box::new(Batch { env, size }))
}

struct Rows {
    env: Env,
    size: usize,
}

impl Prepared for Rows {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            for index in 0..self.size {
                let this = entity("stuff", index);
                let facts = [
                    fact(&this, "stuff/name", text(format!("name-{index}"))),
                    fact(&this, "stuff/role", text(format!("role-{}", index % 8))),
                ];
                self.env
                    .commit(assert_all(facts, Cardinality::Many))
                    .await?;
            }
            Ok(Outcome::from([("commits".into(), self.size as u64)]))
        })
    }
}

/// `commit-rows`: an empty branch, then `size` commits of one entity.
pub async fn rows(size: usize) -> Result<Box<dyn Prepared>> {
    let env = Env::open().await?;
    Ok(Box::new(Rows { env, size }))
}

struct HotKey {
    env: Env,
    size: usize,
}

impl Prepared for HotKey {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            // The fact every commit re-asserts: the same entity, attribute
            // and value each time, so every commit writes the same three
            // index keys again. An application's own bookkeeping entry
            // (a context marker, a cursor) has this shape.
            let marker = entity("marker", 0);
            for index in 0..self.size {
                let this = entity("stuff", index);
                let facts = [
                    fact(&this, "stuff/name", text(format!("name-{index}"))),
                    fact(&marker, "marker/context", text("current")),
                ];
                self.env
                    .commit(assert_all(facts, Cardinality::Many))
                    .await?;
            }
            Ok(Outcome::from([("commits".into(), self.size as u64)]))
        })
    }
}

/// `commit-hot-key`: an empty branch, then `size` commits that each
/// assert one fresh fact and re-assert one standing fact.
pub async fn hot_key(size: usize) -> Result<Box<dyn Prepared>> {
    let env = Env::open().await?;
    Ok(Box::new(HotKey { env, size }))
}

struct Succeed {
    env: Env,
    size: usize,
}

impl Prepared for Succeed {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let facts = (0..self.size).map(|index| {
                fact(
                    &entity("stuff", index),
                    "stuff/name",
                    text(format!("renamed-{index}")),
                )
            });
            self.env.commit(assert_all(facts, Cardinality::One)).await?;
            Ok(Outcome::from([("facts".into(), self.size as u64)]))
        })
    }
}

/// `commit-succeed`: `size` entities named under `last`, then one
/// transaction renaming every one.
pub async fn succeed(size: usize) -> Result<Box<dyn Prepared>> {
    let mut env = Env::open().await?;
    seed_stuff(&env, size, Cardinality::One).await?;
    env.reopen().await?;
    Ok(Box::new(Succeed { env, size }))
}

struct Derived {
    env: Env,
    size: usize,
}

impl Prepared for Derived {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let facts = (0..self.size).map(|index| {
                fact(
                    &entity("stuff", index),
                    "derived/name",
                    text(format!("stored-{index}")),
                )
            });
            self.env.commit(assert_all(facts, Cardinality::One)).await?;
            Ok(Outcome::from([("facts".into(), self.size as u64)]))
        })
    }
}

/// `commit-derived`: a rule deriving `derived/name` from `stuff/name`
/// and `size` named entities, then one transaction writing
/// `derived/name` under `last` for every one.
pub async fn derived(size: usize) -> Result<Box<dyn Prepared>> {
    let mut env = Env::open().await?;
    let copy = rule(serde_json::json!({
        "deduce": { "with": { "name": { "the": "derived/name", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "name": { "the": "stuff/name", "as": "text:" } } },
            "where": { "this": var("this"), "name": var("name") }
        }]
    }));
    env.install(&[copy]).await?;
    seed_stuff(&env, size, Cardinality::One).await?;
    env.reopen().await?;
    Ok(Box::new(Derived { env, size }))
}

/// How many inductive rules the `rule-dispatch` chain relays through.
const RELAYS: usize = 3;

/// An inductive rule asserting `dispatch/a{to}` wherever
/// `dispatch/a{to - 1}` holds, with the same target.
fn relay(to: usize) -> Result<InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": {
            "with": { "target": { "the": format!("dispatch/a{to}"), "as": "entity:" } }
        },
        "when": [{
            "assert": {
                "with": { "target": { "the": format!("dispatch/a{}", to - 1), "as": "entity:" } }
            },
            "where": { "this": var("this"), "target": var("target") }
        }]
    }))?)
}

struct Dispatch {
    env: Env,
    size: usize,
}

impl Prepared for Dispatch {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let facts = (0..self.size).map(|index| {
                fact(
                    &entity("stuff", index),
                    "dispatch/a0",
                    Value::Entity(entity("target", index)),
                )
            });
            self.env
                .commit(assert_all(facts, Cardinality::Many))
                .await?;
            Ok(Outcome::from([(
                "facts".into(),
                ((RELAYS + 1) * self.size) as u64,
            )]))
        })
    }
}

/// The notebook a block is reached from, derived by [`reach_rules`].
fn reach() -> serde_json::Value {
    serde_json::json!({ "with": {
        "root": { "the": "doc.reach/root", "as": "entity:" }
    }})
}

/// The command that inserts a block after another: a transient concept.
fn insert() -> serde_json::Value {
    serde_json::json!({ "with": {
        "after": { "the": "cmd.insert/after", "as": "entity:" },
        "block": { "the": "cmd.insert/block", "as": "entity:" }
    }})
}

/// The recursive deductive rules of `doc.reach/root`: the notebook's
/// first block is reached from it, and so is each block a reached block
/// names next.
fn reach_rules() -> [dialog_query::DeductiveRule; 2] {
    let first = rule(serde_json::json!({
        "deduce": reach(),
        "when": [{
            "assert": { "with": { "first": { "the": "doc.notebook/first", "as": "entity:" } } },
            "where": { "this": var("root"), "first": var("this") }
        }]
    }));
    let next = rule(serde_json::json!({
        "deduce": reach(),
        "when": [
            { "assert": reach(), "where": { "this": var("prev"), "root": var("root") } },
            {
                "assert": { "with": { "next": { "the": "doc.block/next", "as": "entity:" } } },
                "where": { "this": var("prev"), "next": var("this") }
            }
        ]
    }));
    [first, next]
}

/// The inductive rule that links a block after the one an insert command
/// names, where that one is reached from a notebook: it reads the command
/// beside a premise a recursive rule derives.
fn insert_after() -> Result<InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": {
            "with": { "next": { "the": "doc.block/next", "as": "entity:" } }
        },
        "when": [
            { "assert": insert(), "where": { "after": var("this"), "block": var("next") } },
            { "assert": reach(), "where": { "this": var("this"), "root": var("root") } }
        ]
    }))?)
}

/// The `index`th block of the notebook.
fn block(index: usize) -> dialog_corpus::Entity {
    entity("block", index)
}

struct Induce {
    env: Env,
    size: usize,
}

impl Prepared for Induce {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            // A move: the last block gets a next one, a plain fact and no
            // command, so the insert rule has nothing to conclude.
            self.env
                .commit(assert_all(
                    [fact(
                        &block(self.size - 1),
                        "doc.block/next",
                        Value::Entity(block(self.size)),
                    )],
                    Cardinality::One,
                ))
                .await?;
            Ok(Outcome::from([("facts".into(), 1)]))
        })
    }
}

/// `commit-induce-derived`: a notebook of `size` blocks linked as a list,
/// a recursive deductive rule deriving the notebook each block is reached
/// from, and an inductive rule reading an insert command beside it (the
/// shape of #943 and #791); then a commit linking one more block, which
/// writes no command. The commit moves the derived relation the rule
/// reads, so the rule is a candidate of the round, and with no command
/// row it is not fired in full. A full firing shows in the exact
/// counters: with the skip taken out, the commit took 5 more
/// `resolve_bundle` and `resolve_rules` and one `settle_cell`, and about
/// 65 times the allocations, at 512 blocks.
pub async fn induce_derived(size: usize) -> Result<Box<dyn Prepared>> {
    let mut env = Env::open().await?;
    let insert: dialog_query::ConceptDescriptor = serde_json::from_value(insert())?;
    let [first, next] = reach_rules();
    let links = (1..size).map(|index| {
        fact(
            &block(index - 1),
            "doc.block/next",
            Value::Entity(block(index)),
        )
    });
    let start = fact(
        &entity("notebook", 0),
        "doc.notebook/first",
        Value::Entity(block(0)),
    );
    env.branch
        .transaction()
        .assert(first)
        .assert(next)
        .assert(insert_after()?)
        .assert(dialog_repository::Transient(insert.this()))
        .integrate(assert_all(
            std::iter::once(start).chain(links),
            Cardinality::One,
        ))
        .commit()
        .publish()
        .perform(&env.operator)
        .await?;
    env.reopen().await?;
    Ok(Box::new(Induce { env, size }))
}

/// `rule-dispatch`: a chain of inductive rules relaying `dispatch/a0`
/// through `dispatch/a3`, then one transaction asserting `dispatch/a0` for
/// `size` entities: the commit dispatches a round of induction per link.
pub async fn dispatch(size: usize) -> Result<Box<dyn Prepared>> {
    let env = Env::open().await?;
    let mut transaction = env.branch.transaction();
    for to in 1..=RELAYS {
        transaction = transaction.assert(relay(to)?);
    }
    transaction
        .commit()
        .publish()
        .perform(&env.operator)
        .await?;
    Ok(Box::new(Dispatch { env, size }))
}

async fn take(branch: &dialog_repository::Branch, operator: &crate::env::Operator, index: usize, held: bool) -> Result<()> {
    let value = if held { format!("name-{index}") } else { "absent".into() };
    let tell = std::env::var_os("TELL").is_some();
    let told = dialog_repository::Retractions::new();
    branch.transact(|transaction| {
        let mut changes = dialog_corpus::Changes::new();
        dialog_corpus::Update::dissociate(&mut changes, "stuff/name".parse().unwrap(), entity("stuff", index), text(value.clone()));
        let transaction = transaction.integrate(changes);
        let transaction = if tell { transaction.tell(&told) } else { transaction };
        async move { Ok::<_, dialog_repository::CommitError>(transaction) }
    }).perform(operator).await?;
    Ok(())
}

struct Take { env: Env, size: usize }
impl Prepared for Take {
    fn env(&self) -> &Env { &self.env }
    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            for index in 0..self.size {
                take(&self.env.branch, &self.env.operator, index, index % 2 == 0).await?;
            }
            Ok(Outcome::new())
        })
    }
}
pub async fn tmp_take(size: usize) -> Result<Box<dyn Prepared>> {
    let mut env = Env::open().await?;
    seed_stuff(&env, 1000, Cardinality::Many).await?;
    env.reopen().await?;
    Ok(Box::new(Take { env, size }))
}

struct Cold { env: Env, reader: crate::env::Operator, adopter: dialog_repository::Branch, size: usize }
impl Prepared for Cold {
    fn env(&self) -> &Env { &self.env }
    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            take(&self.adopter, &self.reader, self.size / 2, self.size % 2 == 0).await?;
            Ok(Outcome::new())
        })
    }
}
pub async fn tmp_cold(size: usize) -> Result<Box<dyn Prepared>> {
    let env = Env::open().await?;
    seed_stuff(&env, 1000, Cardinality::Many).await?;
    let crate::env::Adopter { reader, branch: adopter, .. } = env.adopter("adopter", crate::env::SCENARIO_BRANCH).await?;
    Ok(Box::new(Cold { env, reader, adopter, size }))
}
