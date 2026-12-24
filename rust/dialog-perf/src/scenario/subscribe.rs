//! A standing query's re-poll after a commit: rows moved between the
//! cases of a ranked field, a note added under many subscriptions, a
//! block of a sequence, an author's name a premise query joins, and a
//! link of a recursive closure.

use std::future::Future;
use std::pin::Pin;

use anyhow::Result;
use dialog_corpus::{Cardinality, Fact};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::{ConceptConclusion, ConceptQuery, Parameters, Premise, Proposition, Term};
use dialog_repository::{Branch, Delta, Subscription};

use super::rule::{DEPTH, accounts, ancestor, chains, status};
use super::{Outcome, Prepared};
use crate::env::{Adopter, Env, Operator, assert_all, entity, fact, query, text};

/// How many accounts the measured commit promotes.
const MOVED: usize = 10;

struct Repoll {
    env: Env,
    subscription: Subscription<ConceptQuery>,
}

/// The rows `subscription`'s evaluations read so far; each subscription
/// that reports them counts.
fn rows_read<Q>(subscription: &Subscription<Q>) -> Result<usize>
where
    Q: dialog_query::Application + Clone + dialog_common::ConditionalSync,
    Q::Conclusion: dialog_query::Conclusion + PartialEq + Clone + dialog_common::ConditionalSync,
{
    subscription
        .rows_read()
        .ok_or_else(|| anyhow::anyhow!("a counting subscription counts"))
}

impl Prepared for Repoll {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            // Registered accounts (index 1 mod 4) become active.
            let facts = (0..MOVED).map(|moved| {
                fact(
                    &entity("account", 4 * moved + 1),
                    "account/active",
                    text("yes"),
                )
            });
            let read = self.subscription.rows_read();
            self.env.commit(assert_all(facts, Cardinality::One)).await?;
            let delta = self.subscription.poll(&self.env.operator).await?;
            let (asserted, retracted) = delta
                .as_ref()
                .map(|delta| (delta.asserted.len(), delta.retracted.len()))
                .unwrap_or((0, 0));
            // Only `subscribe-repoll-wide` counts: the baseline of
            // `subscribe-repoll` was recorded without the counter.
            if let (Some(before), Some(after)) = (read, self.subscription.rows_read()) {
                self.env.count("rows.read", (after - before) as u64);
            }
            Ok(Outcome::from([
                ("asserted".into(), asserted as u64),
                ("retracted".into(), retracted as u64),
                ("recomputes".into(), self.subscription.recomputes() as u64),
                (
                    "maintenances".into(),
                    self.subscription.maintenances() as u64,
                ),
            ]))
        })
    }
}

/// `subscribe-repoll`: the status rules over `size` accounts and a
/// subscription to every status, polled once; then a commit promoting
/// `MOVED` accounts and the poll that follows it.
pub async fn repoll(size: usize) -> Result<Box<dyn Prepared>> {
    let env = accounts(size).await?;
    let subscription = env.branch.subscribe(query(&status(), &["status"], None));
    repolled(env, subscription, size).await
}

/// `subscribe-repoll-wide`: `subscribe-repoll` over ten times the
/// accounts, its subscription counting the rows its evaluations read, so
/// the measured poll's reads are the counter `rows.read`. The commit moves
/// the same `MOVED` accounts, so the pair holds that a repoll after a
/// commit touching ten of `size` rows does not grow with `size`.
pub async fn repoll_wide(size: usize) -> Result<Box<dyn Prepared>> {
    let env = accounts(size).await?;
    let subscription = env
        .branch
        .subscribe(query(&status(), &["status"], None))
        .counting();
    repolled(env, subscription, size).await
}

/// `subscription` polled once over `size` accounts, ready for the
/// measured commit.
async fn repolled(
    env: Env,
    mut subscription: Subscription<ConceptQuery>,
    size: usize,
) -> Result<Box<dyn Prepared>> {
    let initial: Option<Delta<ConceptConclusion>> = subscription.poll(&env.operator).await?;
    anyhow::ensure!(
        initial.is_some_and(|delta| delta.asserted.len() == size),
        "the first poll answers every account"
    );
    Ok(Box::new(Repoll { env, subscription }))
}

/// The note concept a per-entity display reads: a title and a body.
fn note() -> dialog_query::ConceptDescriptor {
    crate::env::concept(serde_json::json!({ "with": {
        "title": { "the": "note/title", "as": "text:" },
        "body": { "the": "note/body", "as": "text:" }
    }}))
}

struct Fanout {
    env: Env,
    subscriptions: Vec<Subscription<ConceptQuery>>,
    size: usize,
}

impl Prepared for Fanout {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            self.env
                .commit(assert_all(added_note(self.size), Cardinality::One))
                .await?;
            let mut changed = 0u64;
            for subscription in &mut self.subscriptions {
                if subscription.poll(&self.env.operator).await?.is_some() {
                    changed += 1;
                }
            }
            Ok(Outcome::from([
                ("subscriptions".into(), self.subscriptions.len() as u64),
                ("changed".into(), changed),
            ]))
        })
    }
}

/// The two facts of note `index`.
fn note_facts(index: usize) -> [Fact; 2] {
    let this = entity("note", index);
    [
        fact(&this, "note/title", text(format!("Note {index}"))),
        fact(
            &this,
            "note/body",
            text(format!(
                "Body of note {index}, long enough to be a real payload."
            )),
        ),
    ]
}

/// The two facts of a note written elsewhere, as the measured commits add
/// it: short, so the commit's cost is the note and not its text.
fn added_note(index: usize) -> [Fact; 2] {
    let this = entity("note", index);
    [
        fact(&this, "note/title", text("new")),
        fact(&this, "note/body", text("written elsewhere")),
    ]
}

/// The subscriptions a list view of `size` notes holds on `branch`: one
/// to the list and one to each note's fields, each polled once.
async fn note_subscriptions(
    branch: &Branch,
    operator: &Operator,
    size: usize,
) -> Result<Vec<Subscription<ConceptQuery>>> {
    let mut subscriptions = vec![branch.subscribe(query(&note(), &["title", "body"], None))];
    for index in 0..size {
        subscriptions.push(branch.subscribe(query(
            &note(),
            &["title", "body"],
            Some(&entity("note", index)),
        )));
    }
    for subscription in &mut subscriptions {
        subscription.poll(operator).await?;
    }
    Ok(subscriptions)
}

/// `subscribe-fanout`: `size` notes, one subscription to each note's
/// fields (as a list view renders one display per item) and one to the
/// list; then a commit adding a note and a poll of every subscription.
pub async fn fanout(size: usize) -> Result<Box<dyn Prepared>> {
    let mut env = Env::open().await?;
    env.commit(assert_all((0..size).flat_map(note_facts), Cardinality::One))
        .await?;
    env.reopen().await?;
    let subscriptions = note_subscriptions(&env.branch, &env.operator, size).await?;
    Ok(Box::new(Fanout {
        env,
        subscriptions,
        size,
    }))
}

struct Pulled {
    env: Env,
    reader: Operator,
    adopter: Branch,
    upstream: Branch,
    subscriptions: Vec<Subscription<ConceptQuery>>,
}

impl Prepared for Pulled {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            // The device pulls the note the other wrote, then every
            // subscription re-checks the commit. The pull's own
            // differences and the subscriptions diff the same two trees:
            // the changed path is read from the archive once, by whichever
            // reads it first, and answered from memory to the rest.
            self.adopter
                .pull(dialog_repository::Download::MinimalRanges)
                .from(&self.upstream)
                .perform(&self.reader)
                .await?;
            let mut changed = 0u64;
            for subscription in &mut self.subscriptions {
                if subscription.poll(&self.reader).await?.is_some() {
                    changed += 1;
                }
            }
            Ok(Outcome::from([
                ("subscriptions".into(), self.subscriptions.len() as u64),
                ("changed".into(), changed),
            ]))
        })
    }
}

/// `subscribe-pulled`: `size` notes, adopted by a device holding a
/// subscription per note and one to the list, warm for its own tree; the
/// origin commits a note the device has not pulled, whose blocks are cold
/// for it; then the device's pull and the poll of every subscription.
pub async fn pulled(size: usize) -> Result<Box<dyn Prepared>> {
    let env = Env::open().await?;
    env.commit(assert_all((0..size).flat_map(note_facts), Cardinality::One))
        .await?;
    let Adopter {
        reader,
        branch: adopter,
        upstream,
    } = env.adopter("device", crate::env::SCENARIO_BRANCH).await?;
    let subscriptions = note_subscriptions(&adopter, &reader, size).await?;

    // The origin's commit seals its nodes into the caches the peer holds,
    // which the device's session shares. Forget them all, then read the
    // device's own tree once more, so that tree is warm and the commit's
    // blocks are the cold ones, as a write from another device is.
    env.commit(assert_all(added_note(size), Cardinality::One))
        .await?;
    env.forget();
    adopter
        .select(query(&note(), &["title", "body"], None))
        .perform(&reader)
        .try_vec()
        .await?;
    Ok(Box::new(Pulled {
        env,
        reader,
        adopter,
        upstream,
        subscriptions,
    }))
}

/// The notebook every block of `subscribe-sequence` belongs to.
fn notebook() -> dialog_corpus::Entity {
    entity("notebook", 0)
}

/// The position of the `index`th block the notebook starts with. A
/// position drops its trailing `0` digits, so each ends in another.
fn position(index: usize) -> String {
    format!("N{index:05}V")
}

/// The notebook's entry at `position`, naming the block of that name.
fn block(position: &str) -> Fact {
    let block: dialog_corpus::Entity = format!("id:block-{position}")
        .parse()
        .expect("a position spells an entity");
    fact(
        &notebook(),
        &format!("doc.block/{position}"),
        dialog_corpus::Value::Entity(block),
    )
}

/// Every block of the notebook, with its position, read pick-all: every
/// row is about the notebook.
fn blocks() -> ConceptQuery {
    serde_json::from_value(serde_json::json!({
        "assert": { "with": { "block": {
            "the": { "domain": "doc.block", "keyed": "sequence" },
            "as": "entity:",
            "pick": "all"
        } } },
        "where": {
            "this": dialog_corpus::Value::Entity(notebook()),
            "block": { "the": { "?": { "name": "at" } }, "is": { "?": { "name": "block" } } }
        }
    }))
    .expect("the notebook's blocks are a query")
}

struct Sequence {
    env: Env,
    subscription: Subscription<ConceptQuery>,
    size: usize,
}

impl Prepared for Sequence {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            // A block after the last, one between the middle two, and the
            // first one's removal, each committed and polled on its own.
            let changes = [
                assert_all([block(&position(self.size))], Cardinality::One),
                assert_all(
                    [block(&format!("{}V", position(self.size / 2)))],
                    Cardinality::One,
                ),
                [dialog_corpus::Instruction::Retract(block(&position(0)))]
                    .into_iter()
                    .collect(),
            ];
            let (mut asserted, mut retracted) = (0u64, 0u64);
            for change in changes {
                self.env.commit(change).await?;
                if let Some(delta) = self.subscription.poll(&self.env.operator).await? {
                    asserted += delta.asserted.len() as u64;
                    retracted += delta.retracted.len() as u64;
                }
            }
            Ok(Outcome::from([
                ("asserted".into(), asserted),
                ("retracted".into(), retracted),
                ("rows".into(), self.subscription.results().len() as u64),
                ("recomputes".into(), self.subscription.recomputes() as u64),
                (
                    "maintenances".into(),
                    self.subscription.maintenances() as u64,
                ),
            ]))
        })
    }
}

/// `subscribe-sequence`: a notebook of `size` blocks kept as a sequence
/// under the notebook, and a subscription to them read pick-all, so every
/// row is about one entity; then three commits, a block appended, one
/// inserted between the middle two and the first removed, each followed
/// by the subscription's poll.
pub async fn sequence(size: usize) -> Result<Box<dyn Prepared>> {
    let mut env = Env::open().await?;
    env.commit(assert_all(
        (0..size).map(|index| block(&position(index))),
        Cardinality::One,
    ))
    .await?;
    env.reopen().await?;
    let mut subscription = env.branch.subscribe(blocks());
    let initial: Option<Delta<ConceptConclusion>> = subscription.poll(&env.operator).await?;
    anyhow::ensure!(
        initial.is_some_and(|delta| delta.asserted.len() == size),
        "the first poll answers every block"
    );
    Ok(Box::new(Sequence {
        env,
        subscription,
        size,
    }))
}

/// How many authors `subscribe-premise` shares its cards among.
const AUTHORS: usize = 64;

/// Each author of each card with the author's name, as a premise query
/// that names its entity, the card: a row for each pairing, joining the
/// card to another entity, its author (#935).
fn bylines() -> Result<PremiseQuery> {
    let mut card = Parameters::new();
    card.insert("this".into(), Term::var("t"));
    card.insert("author".into(), Term::var("author"));
    let mut author = Parameters::new();
    author.insert("this".into(), Term::var("author"));
    author.insert("name".into(), Term::var("name"));
    let premise = |predicate: serde_json::Value, terms: Parameters| {
        Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: crate::env::concept(predicate),
            terms,
        }))
    };
    Ok(PremiseQuery::new(
        vec![
            premise(
                serde_json::json!({ "with": {
                    "author": { "the": "card/author", "as": "entity:", "cardinality": "many" }
                }}),
                card,
            ),
            premise(
                serde_json::json!({ "with": {
                    "name": { "the": "author/name", "as": "text:" }
                }}),
                author,
            ),
        ],
        ["t", "author", "name"],
    )?
    .this("t")?)
}

/// What a measured poll of `subscription` did since `read`, `recomputes`
/// and `maintenances` were taken: the rows it moved and kept as the
/// outcome, and the rows its evaluations read as the counter `rows.read`.
fn maintained<Q>(
    env: &Env,
    subscription: &Subscription<Q>,
    delta: &Delta<Q::Conclusion>,
    (read, recomputes, maintenances): (usize, usize, usize),
) -> Result<Outcome>
where
    Q: dialog_query::Application + Clone + dialog_common::ConditionalSync,
    Q::Conclusion: dialog_query::Conclusion + PartialEq + Clone + dialog_common::ConditionalSync,
{
    env.count("rows.read", (rows_read(subscription)? - read) as u64);
    Ok(Outcome::from([
        ("asserted".into(), delta.asserted.len() as u64),
        ("retracted".into(), delta.retracted.len() as u64),
        ("rows".into(), subscription.results().len() as u64),
        (
            "recomputes".into(),
            (subscription.recomputes() - recomputes) as u64,
        ),
        (
            "maintenances".into(),
            (subscription.maintenances() - maintenances) as u64,
        ),
    ]))
}

/// What [`maintained`] measures from, taken before the measured commit.
fn mark<Q>(subscription: &Subscription<Q>) -> Result<(usize, usize, usize)>
where
    Q: dialog_query::Application + Clone + dialog_common::ConditionalSync,
    Q::Conclusion: dialog_query::Conclusion + PartialEq + Clone + dialog_common::ConditionalSync,
{
    Ok((
        rows_read(subscription)?,
        subscription.recomputes(),
        subscription.maintenances(),
    ))
}

struct Bylines {
    env: Env,
    subscription: Subscription<PremiseQuery>,
}

impl Prepared for Bylines {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let before = mark(&self.subscription)?;
            self.env
                .commit(assert_all(
                    [fact(&entity("author", 0), "author/name", text("Renamed"))],
                    Cardinality::One,
                ))
                .await?;
            let delta = self
                .subscription
                .poll(&self.env.operator)
                .await?
                .ok_or_else(|| anyhow::anyhow!("the rename moves the author's bylines"))?;
            maintained(&self.env, &self.subscription, &delta, before)
        })
    }
}

/// `subscribe-premise`: `size` cards, each by one of [`AUTHORS`] named
/// authors, and a subscription to the premise query joining each card to
/// its author's name (#935), counting the rows it reads, polled once;
/// then a commit renaming one author, whose `size / AUTHORS` cards'
/// bylines move, and the poll, which maintains the query rather than
/// evaluating it again whole.
pub async fn premise(size: usize) -> Result<Box<dyn Prepared>> {
    let mut env = Env::open().await?;
    let names = (0..AUTHORS).map(|index| {
        fact(
            &entity("author", index),
            "author/name",
            text(format!("Author {index}")),
        )
    });
    let cards = (0..size).map(|index| {
        fact(
            &entity("card", index),
            "card/author",
            dialog_corpus::Value::Entity(entity("author", index % AUTHORS)),
        )
    });
    env.commit(assert_all(names.chain(cards), Cardinality::One))
        .await?;
    env.reopen().await?;
    let mut subscription = env.branch.subscribe(bylines()?).counting();
    let initial = subscription.poll(&env.operator).await?;
    anyhow::ensure!(
        initial.is_some_and(|delta| delta.asserted.len() == size),
        "the first poll answers every card's byline"
    );
    Ok(Box::new(Bylines { env, subscription }))
}

struct Closure {
    env: Env,
    subscription: Subscription<ConceptQuery>,
}

impl Prepared for Closure {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let before = mark(&self.subscription)?;
            // The first chain gains a link below its deepest: the new
            // child's ancestors are the chain's, `DEPTH` pairs.
            self.env
                .commit(assert_all(
                    [fact(
                        &entity("chain-0", DEPTH),
                        "family/parent",
                        dialog_corpus::Value::Entity(entity("chain-0", DEPTH - 1)),
                    )],
                    Cardinality::Many,
                ))
                .await?;
            let delta = self
                .subscription
                .poll(&self.env.operator)
                .await?
                .ok_or_else(|| anyhow::anyhow!("the new link extends the closure"))?;
            maintained(&self.env, &self.subscription, &delta, before)
        })
    }
}

/// `subscribe-recursive`: `rule-recursive`'s base and recursive ancestor
/// rules over `size` chains of `DEPTH` links, and a subscription to every
/// ancestor pair, counting the rows it reads, polled once; then a commit
/// adding a link below the first chain's deepest, and the poll. The poll
/// continues the retained fixpoint (`recomputes` stays 0), yet when this
/// scenario was added its evaluations read about as many rows as the
/// closure holds (6,002 of 6,025 at 20 chains): `rows.read` holds that
/// cost, and a continuation that reads only what the link reaches lowers
/// it.
pub async fn recursive(size: usize) -> Result<Box<dyn Prepared>> {
    let env = chains(size).await?;
    let mut subscription = env
        .branch
        .subscribe(query(&ancestor(), &["ancestor"], None))
        .counting();
    let initial = subscription.poll(&env.operator).await?;
    let pairs = size * DEPTH * (DEPTH - 1) / 2;
    anyhow::ensure!(
        initial.is_some_and(|delta| delta.asserted.len() == pairs),
        "the first poll answers every one of the {pairs} ancestor pairs"
    );
    Ok(Box::new(Closure { env, subscription }))
}
