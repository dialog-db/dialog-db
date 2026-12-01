//! The engine-side time from a single-fact change to its subscription's
//! delta, for the research topic `research/ivm-audit` (`frame-budget.md`).
//!
//! For each shape (a concept over one stored field, and a rule joining two
//! entities), each place the facts are held (the durable branch, and a
//! stack's `session:` layer alone, written through a stack transaction and
//! straight into the layer), and each view size, it builds the view, polls
//! it once, and then times `runs` single-fact changes, each one write and
//! one poll, after `warmup` untimed ones. Every timed poll must report a
//! delta of two rows (the row's old value retracted, the new asserted) and
//! no recompute; a run that does not is refused.
//!
//! ```text
//! cargo run --release -p dialog-perf --example frame_budget -- [runs] [warmup] [sizes...]
//! cargo run --release -p dialog-perf --example frame_budget -- profile <shape> <place> <size> <runs>
//! ```
//!
//! The `profile` form builds one case and runs its changes inside
//! `measured`, which is never inlined, so callgrind can collect it alone:
//! `valgrind --tool=callgrind --collect-atstart=no --toggle-collect='*measured*' ...`.
#![allow(deprecated)]

use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use dialog_corpus::{Cardinality, Changes, Statement as _};
use dialog_perf::env::{Env, assert_all, concept, entity, fact, query, rule, text, var};
use dialog_query::{ConceptQuery, DeductiveRule};
use dialog_repository::{Ephemeral, Stack, Subscription, session_layer};
use serde_json::json;

/// The view a case subscribes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    /// `item/title`, one stored field per item.
    Stored,
    /// `view/employer-name` of a person: the name of the company the
    /// person's `person/employer` names, a rule joining two entities.
    Join,
}

/// Where the view's facts are held, and how a change is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// The branch's tree: every change a commit.
    Durable,
    /// A stack's `session:` layer, every fact and every change written
    /// through a stack transaction.
    SessionTransaction,
    /// A stack's `session:` layer, every change applied to the layer
    /// directly.
    SessionLayer,
}

impl Shape {
    fn parse(name: &str) -> Result<Self> {
        Ok(match name {
            "stored" => Shape::Stored,
            "join" => Shape::Join,
            other => bail!("no shape {other}"),
        })
    }
}

impl Place {
    fn parse(name: &str) -> Result<Self> {
        Ok(match name {
            "durable" => Place::Durable,
            "session-transaction" => Place::SessionTransaction,
            "session-layer" => Place::SessionLayer,
            other => bail!("no place {other}"),
        })
    }
}

fn employer_rule() -> DeductiveRule {
    let read = |the: &str, kind: &str, of: &str, is: &str| {
        json!({
            "assert": { "with": { "value": { "the": the, "as": kind } } },
            "where": { "this": var(of), "value": var(is) }
        })
    };
    rule(json!({
        "deduce": { "with": { "employer": { "the": "view/employer-name", "as": "text:" } } },
        "when": [
            read("person/employer", "entity:", "this", "company"),
            read("company/name", "text:", "company", "employer")
        ]
    }))
}

fn view(shape: Shape) -> ConceptQuery {
    match shape {
        Shape::Stored => query(
            &concept(json!({ "with": { "title": { "the": "item/title", "as": "text:" } } })),
            &["title"],
            None,
        ),
        Shape::Join => query(
            &concept(json!({ "with": {
                "employer": { "the": "view/employer-name", "as": "text:" }
            }})),
            &["employer"],
            None,
        ),
    }
}

/// The facts of a view of `size` rows. For the join, a company per ten
/// people, each person employed by one.
fn seed(shape: Shape, size: usize) -> Changes {
    match shape {
        Shape::Stored => assert_all(
            (0..size).map(|index| {
                fact(
                    &entity("item", index),
                    "item/title",
                    text(format!("Item {index}")),
                )
            }),
            Cardinality::One,
        ),
        Shape::Join => {
            let companies = size.div_ceil(10);
            let names = (0..companies).map(|index| {
                fact(
                    &entity("company", index),
                    "company/name",
                    text(format!("Company {index}")),
                )
            });
            let people = (0..size).map(|index| {
                fact(
                    &entity("person", index),
                    "person/employer",
                    dialog_corpus::Value::Entity(entity("company", index % companies)),
                )
            });
            assert_all(names.chain(people), Cardinality::One)
        }
    }
}

/// The `round`th single-fact change: one row's value moves. For the
/// stored view, an item renamed; for the join, a person moved to another
/// company, which moves that person's row alone.
fn change(shape: Shape, size: usize, round: usize) -> Changes {
    let at = (round * 7919) % size;
    match shape {
        Shape::Stored => assert_all(
            [fact(
                &entity("item", at),
                "item/title",
                text(format!("Item {at} r{round}")),
            )],
            Cardinality::One,
        ),
        Shape::Join => {
            let companies = size.div_ceil(10);
            let to = (at % companies + 1 + round % (companies.max(2) - 1)) % companies;
            assert_all(
                [fact(
                    &entity("person", at),
                    "person/employer",
                    dialog_corpus::Value::Entity(entity("company", to)),
                )],
                Cardinality::One,
            )
        }
    }
}

/// A case, built and polled once.
struct Case {
    env: Env,
    shape: Shape,
    place: Place,
    size: usize,
    stack: Option<Stack>,
    layer: Option<Ephemeral>,
    subscription: Subscription<ConceptQuery>,
    round: usize,
}

impl Case {
    async fn build(shape: Shape, place: Place, size: usize) -> Result<Self> {
        let env = Env::open().await?;
        let rules = match shape {
            Shape::Stored => vec![],
            Shape::Join => vec![employer_rule()],
        };
        if !rules.is_empty() {
            env.install(&rules).await?;
        }
        let (stack, layer, subscription) = match place {
            Place::Durable => {
                env.commit(seed(shape, size)).await?;
                (None, None, env.branch.subscribe(view(shape)))
            }
            Place::SessionTransaction | Place::SessionLayer => {
                let stack = env.branch.stack().perform(&env.operator).await?;
                let layer = stack
                    .layer(&session_layer())
                    .and_then(|layer| layer.ephemeral().cloned())
                    .ok_or_else(|| anyhow::anyhow!("a stack holds its own layer"))?;
                layer.apply(seed(shape, size))?;
                let subscription = stack.subscription(view(shape));
                (Some(stack), Some(layer), subscription)
            }
        };
        let mut case = Case {
            env,
            shape,
            place,
            size,
            stack,
            layer,
            subscription,
            round: 0,
        };
        let first = case
            .subscription
            .poll(&case.env.operator)
            .await?
            .ok_or_else(|| anyhow::anyhow!("the first poll answers"))?;
        if first.asserted.len() != size {
            bail!(
                "{shape:?} {place:?} {size}: {} rows, not {size}",
                first.asserted.len()
            );
        }
        Ok(case)
    }

    /// One change and the poll that reports it: the time of the write,
    /// and of the poll.
    async fn step(&mut self) -> Result<(Duration, Duration)> {
        self.round += 1;
        let changes = change(self.shape, self.size, self.round);
        let recomputes = self.subscription.recomputes();
        let started = Instant::now();
        match self.place {
            Place::Durable => self.env.commit(changes).await?,
            Place::SessionTransaction => {
                let stack = self
                    .stack
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("a stack"))?;
                let mut transaction = stack.transaction();
                for instruction in changes {
                    if let dialog_corpus::Instruction::Assert(fact, _) = instruction {
                        transaction = transaction.assert(
                            dialog_query::attribute::statement::AttributeStatement {
                                the: fact.the.into(),
                                of: fact.of,
                                is: fact.is,
                                cause: None,
                                cardinality: Some(dialog_query::Cardinality::One),
                            }
                            .at(session_layer()),
                        );
                    }
                }
                transaction
                    .commit()
                    .publish()
                    .perform(&self.env.operator)
                    .await?;
            }
            Place::SessionLayer => {
                self.layer
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("a layer"))?
                    .apply(changes)?;
            }
        }
        let written = Instant::now();
        let delta = self
            .subscription
            .poll(&self.env.operator)
            .await?
            .ok_or_else(|| anyhow::anyhow!("a change moves the view"))?;
        let polled = Instant::now();
        if delta.asserted.len() != 1 || delta.retracted.len() != 1 {
            bail!(
                "{:?} {:?} {}: a delta of {} asserted and {} retracted",
                self.shape,
                self.place,
                self.size,
                delta.asserted.len(),
                delta.retracted.len()
            );
        }
        if self.subscription.recomputes() != recomputes {
            bail!(
                "{:?} {:?} {}: the change recomputed the view",
                self.shape,
                self.place,
                self.size
            );
        }
        Ok((written - started, polled - written))
    }
}

/// The `fraction` quantile of `samples`, nearest rank.
fn quantile(samples: &mut [Duration], fraction: f64) -> Duration {
    samples.sort();
    let rank = ((samples.len() as f64) * fraction).ceil() as usize;
    samples[rank.clamp(1, samples.len()) - 1]
}

fn micros(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1e6
}

/// Every change of a profiled case, alone, for callgrind to collect.
#[inline(never)]
fn measured(runtime: &tokio::runtime::Runtime, case: &mut Case, runs: usize) -> Result<()> {
    runtime.block_on(async {
        for _ in 0..runs {
            case.step().await?;
        }
        Ok(())
    })
}

fn main() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    if arguments.first().map(String::as_str) == Some("profile") {
        let [_, shape, place, size, runs] = arguments.as_slice() else {
            bail!("profile <shape> <place> <size> <runs>");
        };
        let mut case = runtime.block_on(Case::build(
            Shape::parse(shape)?,
            Place::parse(place)?,
            size.parse()?,
        ))?;
        runtime.block_on(async {
            for _ in 0..10 {
                case.step().await?;
            }
            anyhow::Ok(())
        })?;
        return measured(&runtime, &mut case, runs.parse()?);
    }
    let runs: usize = arguments
        .first()
        .map(|runs| runs.parse())
        .transpose()?
        .unwrap_or(200);
    let warmup: usize = arguments
        .get(1)
        .map(|warmup| warmup.parse())
        .transpose()?
        .unwrap_or(20);
    let sizes: Vec<usize> = if arguments.len() > 2 {
        arguments[2..]
            .iter()
            .map(|size| size.parse())
            .collect::<Result<_, _>>()?
    } else {
        vec![100, 1_000, 10_000]
    };
    println!(
        "shape\tplace\tsize\twrite_p50_us\twrite_p99_us\tpoll_p50_us\tpoll_p99_us\ttotal_p50_us\ttotal_p99_us\tper_16ms_p50\tper_16ms_p99\truns"
    );
    for shape in [Shape::Stored, Shape::Join] {
        for place in [
            Place::Durable,
            Place::SessionTransaction,
            Place::SessionLayer,
        ] {
            for &size in &sizes {
                let mut case = runtime.block_on(Case::build(shape, place, size))?;
                let mut writes = Vec::with_capacity(runs);
                let mut polls = Vec::with_capacity(runs);
                let mut totals = Vec::with_capacity(runs);
                runtime.block_on(async {
                    for index in 0..warmup + runs {
                        let (write, poll) = case.step().await?;
                        if index >= warmup {
                            writes.push(write);
                            polls.push(poll);
                            totals.push(write + poll);
                        }
                    }
                    anyhow::Ok(())
                })?;
                let (w50, w99) = (quantile(&mut writes, 0.5), quantile(&mut writes, 0.99));
                let (p50, p99) = (quantile(&mut polls, 0.5), quantile(&mut polls, 0.99));
                let (t50, t99) = (quantile(&mut totals, 0.5), quantile(&mut totals, 0.99));
                let frame = Duration::from_millis(16);
                println!(
                    "{shape:?}\t{place:?}\t{size}\t{:.0}\t{:.0}\t{:.0}\t{:.0}\t{:.0}\t{:.0}\t{}\t{}\t{runs}",
                    micros(w50),
                    micros(w99),
                    micros(p50),
                    micros(p99),
                    micros(t50),
                    micros(t99),
                    frame.as_nanos() / t50.as_nanos().max(1),
                    frame.as_nanos() / t99.as_nanos().max(1),
                );
            }
        }
    }
    Ok(())
}
