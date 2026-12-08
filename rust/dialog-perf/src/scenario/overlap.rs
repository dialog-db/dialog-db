//! Value ranges over one of K attributes that share a value type and
//! whose values overlap: the workload of `research/split-value-index`.
//!
//! `size` rows, each with K integer, K float and K text attributes and
//! [`REFERENCES`] entity-valued ones. The K attributes of one type hold
//! values that interleave in value order, so any range of one of them
//! also spans the other K - 1. Every query reads attribute 0 and asks
//! for the same rows at every K, so only K varies; K is
//! `DIALOG_PERF_K` (1 when unset), and the outcome records it.
//!
//! These scenarios are not in the gated catalog (no baseline is
//! recorded for them): `perf run overlap-read` runs them ad hoc. The
//! read scenario measures each query kind cold (every cache let go of,
//! so blocks read are what the range touches) and then warm, and adds
//! per kind: `<kind>.blocks`, `<kind>.bytes`, `<kind>.rows`, and, where
//! the system counts them (see [`crate::retired`]),
//! `<kind>.instructions.cold` and `<kind>.instructions.warm`. It also
//! records the tree's own estimate of each range (`estimate.*`). For a
//! sitting that profiles one kind, `DIALOG_PERF_ONLY` names the kinds to
//! run (comma-separated) and `DIALOG_PERF_REPEAT` repeats its warm pass
//! that many times (its `instructions.warm` is then the mean of one
//! pass). Each kind's setup, cold run and warm passes close a
//! [`crate::segment`] (`<kind>.setup`, `.cold`, `.warm`), so a callgrind
//! run with `--dump-before=dialog_perf_segment` counts them apart.
//!
//! Two write scenarios go beside it: `overlap-commit` measures the
//! batched commits that seed the rows, and `overlap-append` seeds them
//! and then measures rows committed one transaction each. Both add
//! `commit.instructions` where the system counts them.

use std::future::Future;
use std::pin::Pin;

use anyhow::Result;
use dialog_corpus::{Cardinality, Fact, Selector, Value};
use dialog_query::attribute::query::all::AttributeQueryAll;
use dialog_query::query::Output as _;
use dialog_query::type_system::Type as Kind;
use dialog_query::{Entity, Term};
use futures_util::TryStreamExt as _;

use super::{Outcome, Prepared};
use crate::env::{Env, assert_all, attribute, entity, fact};

pub(crate) mod shape;

/// How many narrow ranges, prefixes or point lookups a query kind makes.
const PROBES: usize = 20;

/// Rows a narrow range or a prefix returns.
const WIDTH: usize = 10;

/// Entity-valued attributes each row carries, for the backlinks.
const REFERENCES: usize = 4;

/// How many rows point at one target, per reference attribute.
const FAN_IN: usize = 10;

/// Claims per committed transaction while seeding, about (whole rows are
/// committed together): large enough to seed fast, small enough to keep
/// one transaction's memory bounded.
const BATCH: usize = 20_000;

/// The first row's timestamp, in milliseconds.
const EPOCH: i128 = 1_760_000_000_000;

/// Milliseconds between two rows' timestamps.
const STEP: i128 = 60_000;

/// The number of attributes per value type, from `DIALOG_PERF_K`.
pub fn attributes() -> usize {
    std::env::var("DIALOG_PERF_K")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|k: &usize| (1..=64).contains(k))
        .unwrap_or(1)
}

fn int_attribute(j: usize) -> String {
    format!("overlap.int/a{j:02}")
}

fn float_attribute(j: usize) -> String {
    format!("overlap.float/a{j:02}")
}

fn text_attribute(j: usize) -> String {
    format!("overlap.text/a{j:02}")
}

fn reference_attribute(r: usize) -> String {
    format!("overlap.ref/r{r}")
}

/// Row `i`'s timestamp under attribute `j`: the K attributes of a row
/// lie within a second of one another, so every attribute's values
/// interleave with every other's.
fn int(i: usize, j: usize) -> i128 {
    EPOCH + i as i128 * STEP + j as i128 * 500
}

/// Row `i`'s float under attribute `j`, in `[i, i + 1)`.
fn float(i: usize, j: usize) -> f64 {
    i as f64 + (j as f64 + 0.25) / 64.0
}

/// Row `i`'s text under attribute `j`. Every row of a window of ten
/// shares the prefix [`prefix`] names, under every attribute.
fn text(i: usize, j: usize) -> String {
    format!("v{i:07}.{j:02}")
}

/// The prefix of the ten rows `window * 10 .. window * 10 + 10`.
fn prefix(window: usize) -> String {
    format!("v{window:06}")
}

fn targets(size: usize) -> usize {
    (size / FAN_IN).max(1)
}

fn target(index: usize) -> Entity {
    entity("target", index)
}

/// Row `i`'s facts at K attributes per type.
fn row(i: usize, k: usize, size: usize) -> Vec<Fact> {
    let this = entity("row", i);
    let mut facts = Vec::with_capacity(3 * k + REFERENCES);
    for j in 0..k {
        facts.push(fact(&this, &int_attribute(j), Value::SignedInt(int(i, j))));
        facts.push(fact(&this, &float_attribute(j), Value::Float(float(i, j))));
        facts.push(fact(&this, &text_attribute(j), Value::String(text(i, j))));
    }
    for r in 0..REFERENCES {
        let pointed = target((i + r) % targets(size));
        facts.push(fact(&this, &reference_attribute(r), Value::Entity(pointed)));
    }
    facts
}

/// Commit `size` rows at K attributes per type, in batches.
async fn seed(env: &Env, size: usize, k: usize) -> Result<u64> {
    let mut facts = 0u64;
    let mut start = 0;
    while start < size {
        let end = (start + BATCH / (3 * k + REFERENCES)).clamp(start + 1, size);
        let batch: Vec<Fact> = (start..end).flat_map(|i| row(i, k, size)).collect();
        facts += batch.len() as u64;
        env.commit(assert_all(batch, Cardinality::One)).await?;
        start = end;
    }
    Ok(facts)
}

/// The rows of `the` whose value the kind admits, through the engine.
async fn claims(env: &Env, the: &str, is: Term<dialog_query::types::Any>) -> Result<u64> {
    let query = AttributeQueryAll::new(
        Term::from(dialog_query::Relation::from(attribute(the))),
        Term::<Entity>::var("row"),
        is,
        Term::var("cause"),
    );
    Ok(env
        .branch
        .select(query)
        .perform(&env.operator)
        .try_vec()
        .await?
        .len() as u64)
}

/// The claims `selector` reads, through the branch's claim reader.
async fn selected(
    env: &Env,
    selector: Selector<dialog_corpus::selector::Constrained>,
) -> Result<u64> {
    let rows: Vec<Fact> = env
        .branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(&env.operator)
        .await?
        .try_collect()
        .await?;
    Ok(rows.len() as u64)
}

/// The tree's estimate of `selector`'s range.
async fn estimate(
    env: &Env,
    selector: Selector<dialog_corpus::selector::Constrained>,
) -> Result<u64> {
    Ok(env
        .branch
        .claims()
        .select(selector)
        .estimate_perform(&env.operator)
        .await?
        .unwrap_or(0))
}

/// A range of `kind` from `from` to `to`, both inclusive.
fn between(kind: Kind, from: &Value, to: Option<&Value>) -> Term<dialog_query::types::Any> {
    let mut kind = kind
        .with_interval(from, true, true)
        .expect("a comparable value admits an interval");
    if let Some(to) = to {
        kind = kind
            .with_interval(to, true, false)
            .expect("the meet keeps both bounds");
    }
    Term::var("value").with_kind(kind)
}

/// The first row of the `probe`th window, spread over the rows, every
/// window moved on by `DIALOG_PERF_SHIFT` windows (0 when unset), so a
/// sitting can ask whether a cost belongs to the probes' positions.
fn window(probe: usize, size: usize) -> usize {
    let windows = (size / WIDTH).max(1);
    (probe * windows / PROBES + shift()) % windows
}

/// Windows every probe moves by, from `DIALOG_PERF_SHIFT`.
fn shift() -> usize {
    std::env::var("DIALOG_PERF_SHIFT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(0)
}

/// One query kind of the read scenario: what it reads, and how many
/// rows it must return.
#[derive(Clone, Copy)]
pub(crate) enum Query {
    /// [`PROBES`] ranges of ten timestamps of attribute 0.
    IntNarrow,
    /// [`PROBES`] ranges of ten floats of attribute 0.
    FloatNarrow,
    /// [`PROBES`] prefixes, ten rows each, of attribute 0's text.
    TextPrefix,
    /// One range of attribute 0's timestamps: the later half of them.
    IntWide,
    /// [`PROBES`] exact timestamps of attribute 0.
    IntExact,
    /// [`PROBES`] exact texts of attribute 0.
    TextExact,
    /// [`PROBES`] targets: every claim pointing at one, any attribute.
    BacklinkAny,
    /// [`PROBES`] targets: the claims of reference 0 pointing at one.
    BacklinkThe,
    /// [`PROBES`] exact texts, no attribute named.
    TextValueOnly,
}

impl Query {
    const ALL: [Query; 9] = [
        Query::IntNarrow,
        Query::FloatNarrow,
        Query::TextPrefix,
        Query::IntWide,
        Query::IntExact,
        Query::TextExact,
        Query::BacklinkAny,
        Query::BacklinkThe,
        Query::TextValueOnly,
    ];

    fn name(self) -> &'static str {
        match self {
            Query::IntNarrow => "int-narrow",
            Query::FloatNarrow => "float-narrow",
            Query::TextPrefix => "text-prefix",
            Query::IntWide => "int-wide",
            Query::IntExact => "int-exact",
            Query::TextExact => "text-exact",
            Query::BacklinkAny => "backlink-any",
            Query::BacklinkThe => "backlink-the",
            Query::TextValueOnly => "text-value-only",
        }
    }

    /// The rows this kind must return over `size` rows.
    fn expected(self, size: usize) -> u64 {
        match self {
            Query::IntNarrow | Query::FloatNarrow | Query::TextPrefix => (PROBES * WIDTH) as u64,
            Query::IntWide => (size - size / 2) as u64,
            Query::IntExact | Query::TextExact | Query::TextValueOnly => PROBES as u64,
            Query::BacklinkAny => (PROBES * REFERENCES * FAN_IN) as u64,
            Query::BacklinkThe => (PROBES * FAN_IN) as u64,
        }
    }

    async fn run(self, env: &Env, size: usize) -> Result<u64> {
        let mut rows = 0;
        match self {
            Query::IntNarrow => {
                for probe in 0..PROBES {
                    let first = window(probe, size) * WIDTH;
                    let (from, to) = (
                        Value::SignedInt(int(first, 0)),
                        Value::SignedInt(int(first + WIDTH - 1, 0)),
                    );
                    let is = between(Kind::from(from.data_type()), &from, Some(&to));
                    rows += claims(env, &int_attribute(0), is).await?;
                }
            }
            Query::FloatNarrow => {
                for probe in 0..PROBES {
                    let first = window(probe, size) * WIDTH;
                    let (from, to) = (
                        Value::Float(float(first, 0)),
                        Value::Float(float(first + WIDTH - 1, 0)),
                    );
                    let is = between(Kind::from(from.data_type()), &from, Some(&to));
                    rows += claims(env, &float_attribute(0), is).await?;
                }
            }
            Query::TextPrefix => {
                for probe in 0..PROBES {
                    let kind = Kind::from(dialog_corpus::ValueDataType::String)
                        .with_prefix(prefix(window(probe, size)))
                        .expect("text takes a prefix");
                    rows +=
                        claims(env, &text_attribute(0), Term::var("value").with_kind(kind)).await?;
                }
            }
            Query::IntWide => {
                let from = Value::SignedInt(int(size / 2, 0));
                let is = between(Kind::from(from.data_type()), &from, None);
                rows += claims(env, &int_attribute(0), is).await?;
            }
            Query::IntExact => {
                for probe in 0..PROBES {
                    let is = Value::SignedInt(int(window(probe, size) * WIDTH, 0));
                    rows += claims(env, &int_attribute(0), Term::Constant(is)).await?;
                }
            }
            Query::TextExact => {
                for probe in 0..PROBES {
                    let is = Value::String(text(window(probe, size) * WIDTH, 0));
                    rows += claims(env, &text_attribute(0), Term::Constant(is)).await?;
                }
            }
            Query::BacklinkAny => {
                for probe in 0..PROBES {
                    let pointed = target(probe * targets(size) / PROBES);
                    rows += selected(env, Selector::new().is(Value::Entity(pointed))).await?;
                }
            }
            Query::BacklinkThe => {
                for probe in 0..PROBES {
                    let is = Value::Entity(target(probe * targets(size) / PROBES));
                    rows += claims(env, &reference_attribute(0), Term::Constant(is)).await?;
                }
            }
            Query::TextValueOnly => {
                for probe in 0..PROBES {
                    let is = Value::String(text(window(probe, size) * WIDTH, 0));
                    rows += selected(env, Selector::new().is(is)).await?;
                }
            }
        }
        Ok(rows)
    }
}

/// The tree's estimates of one attribute's ranges, recorded beside the
/// reads: what a join-ordering planner would see.
async fn estimates(env: &Env, size: usize) -> Result<()> {
    let first = window(0, size) * WIDTH;
    let the = || attribute(&int_attribute(0));
    let narrow = Selector::new().the(the()).is_between(
        Value::SignedInt(int(first, 0)),
        Value::SignedInt(int(first + WIDTH - 1, 0)),
    );
    let exact = Selector::new()
        .the(the())
        .is(Value::SignedInt(int(first, 0)));
    let text_prefix = Selector::new()
        .the(attribute(&text_attribute(0)))
        .is_starting_with(prefix(window(0, size)));
    let backlink = Selector::new().is(Value::Entity(target(0)));
    for (name, selector) in [
        ("estimate.attribute", Selector::new().the(the())),
        ("estimate.int-narrow", narrow),
        ("estimate.int-exact", exact),
        ("estimate.text-prefix", text_prefix),
        ("estimate.backlink-any", backlink),
    ] {
        let estimated = estimate(env, selector).await?;
        env.count(name, estimated);
    }
    Ok(())
}

struct Read {
    env: Env,
    size: usize,
    k: usize,
}

impl Prepared for Read {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let env = &self.env;
            let mut outcome = Outcome::from([("k".into(), self.k as u64)]);
            let only = std::env::var("DIALOG_PERF_ONLY").ok();
            let repeat = std::env::var("DIALOG_PERF_REPEAT")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(1)
                .max(1);
            for query in Query::ALL {
                let name = query.name();
                if only
                    .as_deref()
                    .is_some_and(|only| !only.split(',').any(|only| only == name))
                {
                    continue;
                }
                env.forget();
                let (reads, bytes) = (env.tally().reads(), env.tally().read_bytes());
                crate::segment(&format!("{name}.setup"));
                let before = crate::retired::instructions();
                let rows = query.run(env, self.size).await?;
                let cold = crate::retired::instructions();
                crate::segment(&format!("{name}.cold"));
                let (reads, bytes) = (
                    env.tally().reads() - reads,
                    env.tally().read_bytes() - bytes,
                );
                for _ in 0..repeat {
                    query.run(env, self.size).await?;
                }
                let warm = crate::retired::instructions();
                crate::segment(&format!("{name}.warm"));
                // A kind that returns other rows than it must is reported,
                // not failed, so a layout that answers wrongly is seen with
                // its cost; a sweep refuses to chart it.
                let expected = query.expected(self.size);
                if rows != expected {
                    eprintln!("{name}: {rows} rows, expected {expected}");
                }
                outcome.insert(format!("{name}.expected"), expected);
                env.count(&format!("{name}.blocks"), reads as u64);
                env.count(&format!("{name}.bytes"), bytes as u64);
                if let (Some(before), Some(cold), Some(warm)) = (before, cold, warm) {
                    env.count(&format!("{name}.instructions.cold"), cold - before);
                    env.count(&format!("{name}.instructions.warm"), (warm - cold) / repeat);
                }
                outcome.insert(format!("{name}.rows"), rows);
            }
            env.forget();
            estimates(env, self.size).await?;
            Ok(outcome)
        })
    }
}

/// `overlap-read`: `size` rows at K attributes per type, then each
/// query kind cold and warm.
pub async fn read(size: usize) -> Result<Box<dyn Prepared>> {
    let k = attributes();
    let mut env = Env::open().await?;
    seed(&env, size, k).await?;
    env.reopen().await?;
    Ok(Box::new(Read { env, size, k }))
}

struct Commit {
    env: Env,
    size: usize,
    k: usize,
}

impl Prepared for Commit {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let before = crate::retired::instructions();
            let facts = seed(&self.env, self.size, self.k).await?;
            if let (Some(before), Some(after)) = (before, crate::retired::instructions()) {
                self.env.count("commit.instructions", after - before);
            }
            Ok(Outcome::from([
                ("k".into(), self.k as u64),
                ("facts".into(), facts),
            ]))
        })
    }
}

/// Rows `overlap-append` commits, one transaction each.
const APPENDS: usize = 50;

struct Append {
    env: Env,
    size: usize,
    k: usize,
}

impl Prepared for Append {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let before = crate::retired::instructions();
            let mut facts = 0u64;
            let trace = std::env::var_os("DIALOG_PERF_TRACE").is_some();
            let canonical = std::env::var_os("DIALOG_PERF_CANONICAL").is_some();
            for i in self.size..self.size + APPENDS {
                let batch = row(i, self.k, self.size);
                facts += batch.len() as u64;
                if trace {
                    self.env.capture();
                }
                let changes = assert_all(batch, Cardinality::One);
                if canonical {
                    self.env.commit_canonical(changes).await?;
                } else {
                    self.env.commit(changes).await?;
                }
                if trace {
                    shape::writes(&self.env, &self.env.captured());
                }
            }
            if let (Some(before), Some(after)) = (before, crate::retired::instructions()) {
                self.env.count("commit.instructions", after - before);
            }
            Ok(Outcome::from([
                ("k".into(), self.k as u64),
                ("facts".into(), facts),
            ]))
        })
    }
}

/// `overlap-append`: `size` rows at K attributes per type, then
/// [`APPENDS`] more rows, each its own transaction, as an application
/// that records one row at a time writes them. With `DIALOG_PERF_TRACE`
/// set, the blocks each commit writes are sorted by node kind and key
/// region ([`shape::writes`]); with `DIALOG_PERF_CANONICAL` set, each
/// commit flushes every write buffer. Every new row's
/// timestamps are the latest, so on main they land at the one end of the
/// number band, and under the split at the end of each attribute's run.
pub async fn append(size: usize) -> Result<Box<dyn Prepared>> {
    let k = attributes();
    let mut env = Env::open().await?;
    seed(&env, size, k).await?;
    env.reopen().await?;
    Ok(Box::new(Append { env, size, k }))
}

/// `overlap-shape`: `size` rows at K attributes per type (flushed into
/// the canonical tree with `DIALOG_PERF_CANONICAL` set), then the tree's
/// census and the blocks each traced query kind reads, by level (see
/// [`shape`]).
pub async fn shape(size: usize) -> Result<Box<dyn Prepared>> {
    let k = attributes();
    let mut env = Env::open().await?;
    seed(&env, size, k).await?;
    if std::env::var_os("DIALOG_PERF_CANONICAL").is_some() {
        env.canonicalize().await?;
    }
    env.reopen().await?;
    Ok(Box::new(Shape { env, size, k }))
}

struct Shape {
    env: Env,
    size: usize,
    k: usize,
}

impl Prepared for Shape {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let nodes = shape::census(&self.env).await?;
            for query in [
                Query::IntNarrow,
                Query::FloatNarrow,
                Query::TextPrefix,
                Query::IntExact,
                Query::BacklinkAny,
                Query::BacklinkThe,
            ] {
                shape::trace(&self.env, self.size, query, &nodes).await?;
            }
            Ok(Outcome::from([("k".into(), self.k as u64)]))
        })
    }
}

/// `overlap-commit`: an empty branch, then `size` rows at K attributes
/// per type, committed in batches.
pub async fn commit(size: usize) -> Result<Box<dyn Prepared>> {
    let env = Env::open().await?;
    Ok(Box::new(Commit {
        env,
        size,
        k: attributes(),
    }))
}
