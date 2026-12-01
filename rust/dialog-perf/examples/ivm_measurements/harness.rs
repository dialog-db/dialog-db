// The body of `ivm_measurements`, compiled once per provider: the module
// that includes it defines `Space`, `PROVIDER` and `storage()`.

use std::time::{Duration, Instant};

use anyhow::{anyhow, bail};
use dialog_capability::Subject;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Value};
use dialog_credentials::{Ed25519Signer, SignerCredential};
use dialog_peer::{Peer, Session};
use dialog_query::query::Application;
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::types::Any;
use dialog_query::{
    ConceptDescriptor, ConceptQuery, DeductiveRule, DeductiveRuleDescriptor, Fold, MapPattern,
    Output as _, Parameters, Term,
};
use dialog_repository::{
    Branch, Ephemeral, FoldSubscription, NestedFoldSubscription, RepositoryExt as _, Stack,
    Subscription, session_layer,
};
use serde_json::json;

/// The operator every case commits and reads through.
pub type Operator = Peer<Space, Session>;

/// A repository with one branch open, and the operator it is driven by.
pub struct Env {
    operator: Operator,
    branch: Branch,
    _profile: Peer<Space>,
    _scratch: Option<super::Scratch>,
}

impl Env {
    async fn open() -> Result<Self> {
        let (storage, location, scratch) = storage().await?;
        let credential = SignerCredential::from(Ed25519Signer::import(&[0x5f; 32]).await?);
        let profile = dialog_peer::helpers::open_peer_as(storage, location, credential).await?;
        let operator = profile
            .session(b"perf")
            .space(profile.state())
            .allow(Subject::any())
            .await?;
        let repository = profile.space("perf").open().perform(&operator).await?;
        let branch = repository
            .branch("scenario")
            .open()
            .perform(&operator)
            .await?;
        Ok(Self {
            operator,
            branch,
            _profile: profile,
            _scratch: scratch,
        })
    }

    async fn commit(&self, changes: Changes) -> Result<()> {
        self.branch
            .transaction()
            .integrate(changes)
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        Ok(())
    }

    async fn install(&self, rules: &[DeductiveRule]) -> Result<()> {
        let mut transaction = self.branch.transaction();
        for rule in rules {
            transaction = transaction.assert(rule);
        }
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        Ok(())
    }
}

/// Where a case's facts are held, and how a change is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// In the branch's tree; every change a durable commit.
    Durable,
    /// In a stack's `session:` layer; every change applied to the layer.
    Session,
}

const PLACES: [Place; 2] = [Place::Durable, Place::Session];

/// Whether `name` is among the comma-separated names the environment
/// variable `key` lists; every name is when it is unset.
fn chosen(key: &str, name: &str) -> bool {
    std::env::var(key).map_or(true, |names| names.split(',').any(|listed| listed == name))
}

impl Place {
    fn name(self) -> &'static str {
        match self {
            Place::Durable => "durable",
            Place::Session => "session",
        }
    }
}

/// A case's repository with its facts in place, its rules in the tree.
struct Site {
    env: Env,
    stack: Option<Stack>,
    layer: Option<Ephemeral>,
}

impl Site {
    async fn open(place: Place, rules: &[DeductiveRule], seed: Changes) -> Result<Self> {
        let env = Env::open().await?;
        if !rules.is_empty() {
            env.install(rules).await?;
        }
        match place {
            Place::Durable => {
                env.commit(seed).await?;
                Ok(Self {
                    env,
                    stack: None,
                    layer: None,
                })
            }
            Place::Session => {
                let stack = env.branch.stack().perform(&env.operator).await?;
                let layer = stack
                    .layer(&session_layer())
                    .and_then(|layer| layer.ephemeral().cloned())
                    .ok_or_else(|| anyhow!("a stack holds its own layer"))?;
                layer.apply(seed)?;
                Ok(Self {
                    env,
                    stack: Some(stack),
                    layer: Some(layer),
                })
            }
        }
    }

    fn operator(&self) -> &Operator {
        &self.env.operator
    }

    async fn write(&self, changes: Changes) -> Result<()> {
        match &self.layer {
            Some(layer) => {
                layer.apply(changes)?;
            }
            None => self.env.commit(changes).await?,
        }
        Ok(())
    }

    fn subscribe(&self, query: ConceptQuery) -> Subscription<ConceptQuery> {
        match &self.stack {
            Some(stack) => stack.subscription(query),
            None => self.env.branch.subscribe(query),
        }
        .counting()
    }

    fn fold(&self, fold: Fold<ConceptQuery, ConceptQuery>) -> FoldSubscription<ConceptQuery, ConceptQuery> {
        match &self.stack {
            Some(stack) => stack.fold_subscription(fold),
            None => self.env.branch.subscribe_fold(fold),
        }
    }

    fn nested(&self, fold: Pages) -> NestedFoldSubscription<ConceptQuery, Cards> {
        match &self.stack {
            Some(stack) => stack.nested_fold_subscription(fold),
            None => self.env.branch.subscribe_nested_fold(fold),
        }
    }

    async fn select<Q: Application>(&self, query: Q) -> Result<Vec<Q::Conclusion>> {
        Ok(match &self.stack {
            Some(stack) => {
                stack
                    .query()
                    .select(query)
                    .perform(self.operator())
                    .try_vec()
                    .await?
            }
            None => {
                self.env
                    .branch
                    .select(query)
                    .perform(self.operator())
                    .try_vec()
                    .await?
            }
        })
    }
}

/// The `index`th entity of `tag`.
fn entity(tag: &str, index: usize) -> Entity {
    format!("id:{tag}-{index}")
        .parse()
        .expect("a tag and an index spell an entity")
}

fn fact(of: &Entity, the: &str, is: Value) -> Fact {
    Fact {
        the: the.parse().expect("an attribute name parses"),
        of: of.clone(),
        is,
        cause: None,
    }
}

fn text(value: impl Into<String>) -> Value {
    Value::String(value.into())
}

fn one(facts: impl IntoIterator<Item = Fact>) -> Changes {
    facts
        .into_iter()
        .map(|fact| Instruction::Assert(fact, Cardinality::One))
        .collect()
}

fn var(name: &str) -> serde_json::Value {
    json!({ "?": { "name": name } })
}

fn rule(json: serde_json::Value) -> DeductiveRule {
    let descriptor: DeductiveRuleDescriptor =
        serde_json::from_value(json).expect("a rule descriptor parses");
    descriptor.compile().expect("a rule compiles")
}

fn descriptor(with: serde_json::Value) -> ConceptDescriptor {
    serde_json::from_value(json!({ "with": with })).expect("a concept descriptor parses")
}

/// A query of the concept `with` describes, each named field given its term.
fn applied(with: serde_json::Value, terms: &[(&str, Term<Any>)]) -> ConceptQuery {
    let mut parameters = Parameters::new();
    for (name, term) in terms {
        parameters.insert((*name).to_string(), term.clone());
    }
    ConceptQuery {
        predicate: descriptor(with),
        terms: parameters,
    }
}

fn v(name: &str) -> Term<Any> {
    Term::var(name)
}

/// Whether `left` and `right` hold the same rows, as multisets.
fn same<T: PartialEq>(left: &[T], right: &[T]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut unmatched: Vec<&T> = right.iter().collect();
    for row in left {
        match unmatched.iter().position(|other| *other == row) {
            Some(at) => {
                unmatched.swap_remove(at);
            }
            None => return false,
        }
    }
    true
}

/// What one change cost.
#[derive(Clone, Copy, Default)]
struct Sample {
    write: Duration,
    poll: Duration,
    /// The part of `poll` spent on subscriptions the change did not move.
    unaffected: Duration,
    /// Rows the polled subscriptions' fact scans read; `None` where the
    /// subscription cannot count them.
    rows: Option<usize>,
    unaffected_rows: usize,
    /// Unaffected subscriptions whose poll evaluated and reported an
    /// empty delta instead of skipping.
    unaffected_evaluated: usize,
    allocs: u64,
    moved: usize,
    recomputes: usize,
    maintenances: usize,
    refolds: usize,
    /// Bytes freed when a subscription made in the step was dropped.
    retained: Option<i64>,
}

/// The `fraction` quantile, nearest rank.
fn quantile<T: Copy + Ord>(samples: &[T], fraction: f64) -> T {
    let mut sorted = samples.to_vec();
    sorted.sort();
    let rank = ((sorted.len() as f64) * fraction).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

fn micros(duration: Duration) -> String {
    format!("{:.0}", duration.as_secs_f64() * 1e6)
}

/// What a case reports beside its samples.
#[derive(Clone, Copy, Default)]
struct Extra {
    retained: Option<i64>,
    first_poll: Duration,
    first_rows: Option<usize>,
}

fn report(
    measurement: &str,
    shape: &str,
    place: Place,
    param: usize,
    labeled: &[(&'static str, Vec<Sample>)],
    extra: Extra,
) {
    for (label, samples) in labeled {
        let writes: Vec<Duration> = samples.iter().map(|s| s.write).collect();
        let polls: Vec<Duration> = samples.iter().map(|s| s.poll).collect();
        let totals: Vec<Duration> = samples.iter().map(|s| s.write + s.poll).collect();
        let unaffected: Vec<Duration> = samples.iter().map(|s| s.unaffected).collect();
        let rows: Vec<usize> = samples.iter().filter_map(|s| s.rows).collect();
        let allocs: Vec<u64> = samples.iter().map(|s| s.allocs).collect();
        let moved: Vec<usize> = samples.iter().map(|s| s.moved).collect();
        let retained: Vec<i64> = samples.iter().filter_map(|s| s.retained).collect();
        let retained = if retained.is_empty() {
            extra.retained
        } else {
            Some(quantile(&retained, 0.5))
        };
        let or_na = |value: Option<String>| value.unwrap_or_else(|| "na".into());
        println!(
            "{measurement}\t{shape}\t{PROVIDER}\t{}\t{param}\t{label}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            place.name(),
            samples.len(),
            micros(quantile(&writes, 0.5)),
            micros(quantile(&writes, 0.99)),
            micros(quantile(&polls, 0.5)),
            micros(quantile(&polls, 0.99)),
            micros(quantile(&totals, 0.5)),
            micros(quantile(&totals, 0.99)),
            micros(quantile(&unaffected, 0.5)),
            micros(quantile(&unaffected, 0.99)),
            or_na((!rows.is_empty()).then(|| quantile(&rows, 0.5).to_string())),
            or_na(rows.iter().max().map(ToString::to_string)),
            samples.iter().map(|s| s.unaffected_rows).max().unwrap_or(0),
            quantile(&samples.iter().map(|s| s.unaffected_evaluated).collect::<Vec<_>>(), 0.5),
            quantile(&allocs, 0.5),
            quantile(&moved, 0.5),
            samples.iter().map(|s| s.recomputes).sum::<usize>(),
            samples.iter().map(|s| s.maintenances).sum::<usize>(),
            samples.iter().map(|s| s.refolds).sum::<usize>(),
            or_na(retained.map(|bytes| bytes.to_string())),
            micros(extra.first_poll),
            or_na(extra.first_rows.map(|rows| rows.to_string())),
        );
    }
}

/// A case: something standing, and the change made to it each round.
trait Case {
    /// How many kinds of change a case alternates between.
    const KINDS: usize = 1;

    async fn step(&mut self, round: usize) -> Result<(&'static str, Sample)>;
}

/// Run `warmup` untimed rounds and then `runs` timed ones of each kind.
async fn drive<C: Case>(
    case: &mut C,
    runs: usize,
    warmup: usize,
) -> Result<Vec<(&'static str, Vec<Sample>)>> {
    let mut labeled: Vec<(&'static str, Vec<Sample>)> = Vec::new();
    let warm = warmup * C::KINDS;
    for round in 0..warm + runs * C::KINDS {
        let (label, sample) = case.step(round).await?;
        if round < warm {
            continue;
        }
        match labeled.iter_mut().find(|(known, _)| *known == label) {
            Some((_, samples)) => samples.push(sample),
            None => labeled.push((label, vec![sample])),
        }
    }
    Ok(labeled)
}

/// A concept subscription polled once: its delta's sizes, what it read,
/// and how it took the poll.
struct Polled {
    delta: Option<(usize, usize)>,
    took: Duration,
    allocs: u64,
    rows: usize,
    recomputes: usize,
    maintenances: usize,
}

async fn poll(subscription: &mut Subscription<ConceptQuery>, operator: &Operator) -> Result<Polled> {
    let (recomputes, maintenances) = (subscription.recomputes(), subscription.maintenances());
    let rows = subscription.rows_read().unwrap_or(0);
    let allocs = super::calls();
    let started = Instant::now();
    let delta = subscription.poll(operator).await?;
    let took = started.elapsed();
    let allocs = super::calls() - allocs;
    Ok(Polled {
        delta: delta.map(|delta| (delta.asserted.len(), delta.retracted.len())),
        took,
        allocs,
        rows: subscription.rows_read().unwrap_or(0) - rows,
        recomputes: subscription.recomputes() - recomputes,
        maintenances: subscription.maintenances() - maintenances,
    })
}

/// The time of `write`.
async fn timed(site: &Site, changes: Changes) -> Result<Duration> {
    let started = Instant::now();
    site.write(changes).await?;
    Ok(started.elapsed())
}

/// Check that `subscription` holds what a fresh select gives.
async fn check(site: &Site, subscription: &Subscription<ConceptQuery>, query: ConceptQuery) -> Result<()> {
    let fresh = site.select(query).await?;
    if !same(subscription.results(), &fresh) {
        bail!(
            "the subscription holds {} rows, a fresh select {}",
            subscription.results().len(),
            fresh.len()
        );
    }
    Ok(())
}

/// The bytes freed when `value` is dropped.
fn retained<T>(value: T) -> i64 {
    let before = super::live();
    drop(value);
    before - super::live()
}

/// The first poll of a subscription: its time and the rows it read.
async fn first(site: &Site, subscription: &mut Subscription<ConceptQuery>, rows: usize) -> Result<Extra> {
    let polled = poll(subscription, site.operator()).await?;
    match polled.delta {
        Some((asserted, 0)) if asserted == rows => {}
        other => bail!("the first poll gave {other:?}, not {rows} rows"),
    }
    Ok(Extra {
        retained: None,
        first_poll: polled.took,
        first_rows: Some(polled.rows),
    })
}

pub async fn measure(which: &str, runs: usize, warmup: usize) -> Result<()> {
    match which {
        "fanout" => fanout(runs, warmup).await,
        "subscriptions" => subscriptions(runs, warmup).await,
        "window" => window(runs, warmup).await,
        "outline" => outline(runs, warmup).await,
        other => bail!("no measurement {other}"),
    }
}

// Measurement 1: fan-out.

/// The heads a change moves, and the people outside them.
const FANOUTS: [usize; 3] = [10, 100, 1_000];
const BACKGROUND: usize = 1_000;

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

fn employer_view() -> ConceptQuery {
    applied(
        json!({ "employer": { "the": "view/employer-name", "as": "text:" } }),
        &[("this", v("this")), ("employer", v("employer"))],
    )
}

/// One company employing `n` people, and [`BACKGROUND`] people over a
/// hundred other companies.
fn employment(n: usize) -> Changes {
    let hot = entity("company-hot", 0);
    let mut facts = vec![fact(&hot, "company/name", text("Hot"))];
    for index in 0..100 {
        facts.push(fact(
            &entity("company", index),
            "company/name",
            text(format!("Company {index}")),
        ));
    }
    for index in 0..n {
        facts.push(fact(
            &entity("hot-person", index),
            "person/employer",
            Value::Entity(hot.clone()),
        ));
    }
    for index in 0..BACKGROUND {
        facts.push(fact(
            &entity("person", index),
            "person/employer",
            Value::Entity(entity("company", index % 100)),
        ));
    }
    one(facts)
}

struct Renamed {
    site: Site,
    subscription: Subscription<ConceptQuery>,
    n: usize,
}

impl Case for Renamed {
    async fn step(&mut self, round: usize) -> Result<(&'static str, Sample)> {
        let write = timed(
            &self.site,
            one([fact(
                &entity("company-hot", 0),
                "company/name",
                text(format!("Hot r{round}")),
            )]),
        )
        .await?;
        let polled = poll(&mut self.subscription, self.site.operator()).await?;
        if polled.delta != Some((self.n, self.n)) {
            bail!("a rename over {} heads gave {:?}", self.n, polled.delta);
        }
        Ok((
            "rename",
            Sample {
                write,
                poll: polled.took,
                rows: Some(polled.rows),
                allocs: polled.allocs,
                moved: self.n * 2,
                recomputes: polled.recomputes,
                maintenances: polled.maintenances,
                ..Sample::default()
            },
        ))
    }
}

/// A fold of `aggregator` over the amounts of each group's entries.
fn ledger(aggregator: Aggregator) -> Fold<ConceptQuery, ConceptQuery> {
    Fold::new(
        applied(
            json!({ "title": { "the": "group/title", "as": "text:" } }),
            &[("this", v("g")), ("title", v("title"))],
        ),
        applied(
            json!({
                "group": { "the": "entry/group", "as": "entity:" },
                "amount": { "the": "entry/amount", "as": "integer:" }
            }),
            &[("this", v("e")), ("group", v("g")), ("amount", v("amount"))],
        ),
        Reduce::new(
            vec!["g".into()],
            vec![ReduceEntry::new("total", aggregator, v("amount"))],
        ),
    )
}

/// One group of `n` entries, and [`BACKGROUND`] entries over a hundred
/// other groups.
fn entries(n: usize) -> Changes {
    let mut facts = vec![fact(&entity("group-hot", 0), "group/title", text("hot"))];
    for index in 0..100 {
        facts.push(fact(
            &entity("group", index),
            "group/title",
            text(format!("group {index}")),
        ));
    }
    let mut entry = |tag: &str, index: usize, group: Entity| {
        let this = entity(tag, index);
        facts.push(fact(&this, "entry/group", Value::Entity(group)));
        facts.push(fact(&this, "entry/amount", Value::SignedInt(index as i128)));
    };
    for index in 0..n {
        entry("hot-entry", index, entity("group-hot", 0));
    }
    for index in 0..BACKGROUND {
        entry("entry", index, entity("group", index % 100));
    }
    one(facts)
}

struct Refolded {
    site: Site,
    subscription: FoldSubscription<ConceptQuery, ConceptQuery>,
    n: usize,
}

impl Case for Refolded {
    async fn step(&mut self, round: usize) -> Result<(&'static str, Sample)> {
        let write = timed(
            &self.site,
            one([fact(
                &entity("hot-entry", round % self.n),
                "entry/amount",
                Value::SignedInt(1_000_000 + round as i128),
            )]),
        )
        .await?;
        let subscription = &mut self.subscription;
        let (recomputes, maintenances, refolds) = (
            subscription.recomputes(),
            subscription.maintenances(),
            subscription.refolds(),
        );
        let allocs = super::calls();
        let started = Instant::now();
        let delta = subscription.poll(self.site.operator()).await?;
        let took = started.elapsed();
        let allocs = super::calls() - allocs;
        let delta = delta.map(|delta| (delta.asserted.len(), delta.retracted.len()));
        if delta != Some((1, 1)) {
            bail!("one entry moved under a fold of {} gave {delta:?}", self.n);
        }
        Ok((
            "entry",
            Sample {
                write,
                poll: took,
                rows: None,
                allocs,
                moved: 2,
                recomputes: subscription.recomputes() - recomputes,
                maintenances: subscription.maintenances() - maintenances,
                refolds: subscription.refolds() - refolds,
                ..Sample::default()
            },
        ))
    }
}

async fn fanout(runs: usize, warmup: usize) -> Result<()> {
    for place in PLACES {
        if !chosen("IVM_PLACES", place.name()) {
            continue;
        }
        for n in FANOUTS {
            let site = Site::open(place, &[employer_rule()], employment(n)).await?;
            let mut subscription = site.subscribe(employer_view());
            let mut extra = first(&site, &mut subscription, n + BACKGROUND).await?;
            let mut case = Renamed {
                site,
                subscription,
                n,
            };
            let labeled = drive(&mut case, runs, warmup).await?;
            check(&case.site, &case.subscription, employer_view()).await?;
            extra.retained = Some(retained(case.subscription));
            report("fanout", "join", place, n, &labeled, extra);
        }
        for (shape, aggregator) in [("fold-sum", Aggregator::Sum), ("fold-distinct", Aggregator::Distinct)] {
            for n in FANOUTS {
                let site = Site::open(place, &[], entries(n)).await?;
                let mut subscription = site.fold(ledger(aggregator));
                let started = Instant::now();
                let initial = subscription.poll(site.operator()).await?;
                let first_poll = started.elapsed();
                match initial {
                    Some(delta) if delta.asserted.len() == 101 => {}
                    other => bail!(
                        "the fold's first poll gave {:?} rows, not 101",
                        other.map(|delta| delta.asserted.len())
                    ),
                }
                let mut case = Refolded { site, subscription, n };
                let labeled = drive(&mut case, runs, warmup).await?;
                let fresh = case.site.select(ledger(aggregator)).await?;
                let kept: Vec<_> = case.subscription.results().cloned().collect();
                if !same(&kept, &fresh) {
                    bail!("the standing fold differs from a fresh select");
                }
                let extra = Extra {
                    retained: Some(retained(case.subscription)),
                    first_poll,
                    first_rows: None,
                };
                report("fanout", shape, place, n, &labeled, extra);
            }
        }
    }
    Ok(())
}

// Measurement 2: many open subscriptions.

const OPEN: [usize; 3] = [10, 50, 200];
/// Rows each subscription shows.
const SHOWN: usize = 20;

/// What a mix's subscriptions have in common: one poll, its delta's sizes
/// and the rows it read, where it counts them.
trait Standing {
    async fn round(&mut self, operator: &Operator) -> Result<(Option<(usize, usize)>, Option<usize>)>;
    fn evaluations(&self) -> (usize, usize, usize);
}

impl Standing for Subscription<ConceptQuery> {
    async fn round(&mut self, operator: &Operator) -> Result<(Option<(usize, usize)>, Option<usize>)> {
        let rows = self.rows_read().unwrap_or(0);
        let delta = self.poll(operator).await?;
        Ok((
            delta.map(|delta| (delta.asserted.len(), delta.retracted.len())),
            Some(self.rows_read().unwrap_or(0) - rows),
        ))
    }

    fn evaluations(&self) -> (usize, usize, usize) {
        (self.recomputes(), self.maintenances(), 0)
    }
}

type Cards = Fold<ConceptQuery, ConceptQuery>;
type Pages = Fold<ConceptQuery, Cards>;

impl Standing for NestedFoldSubscription<ConceptQuery, Cards> {
    async fn round(&mut self, operator: &Operator) -> Result<(Option<(usize, usize)>, Option<usize>)> {
        let delta = self.poll(operator).await?;
        Ok((
            delta.map(|delta| (delta.asserted.len(), delta.retracted.len())),
            None,
        ))
    }

    fn evaluations(&self) -> (usize, usize, usize) {
        (
            self.recomputes(),
            self.maintenances(),
            self.refolds() + self.inputs().refolds(),
        )
    }
}

/// The mixes of open subscriptions.
#[derive(Clone, Copy)]
enum Mix {
    /// Each its own attribute.
    Disjoint,
    /// Each the items of one list, all reading `item/list` and `item/title`.
    Shared,
    /// Each a nested fold, notebooks of cards with their tags, in a
    /// namespace of its own.
    Nested,
}

impl Mix {
    fn name(self) -> &'static str {
        match self {
            Mix::Disjoint => "disjoint",
            Mix::Shared => "shared-attribute",
            Mix::Nested => "nested-fold",
        }
    }

    /// The facts of `k` subscriptions' worth of rows.
    fn seed(self, k: usize) -> Changes {
        let mut facts = Vec::new();
        for i in 0..k {
            match self {
                Mix::Disjoint => {
                    for j in 0..SHOWN {
                        facts.push(fact(
                            &entity(&format!("k{i}-item"), j),
                            &format!("k{i}/title"),
                            text(format!("item {j}")),
                        ));
                    }
                }
                Mix::Shared => {
                    for j in 0..SHOWN {
                        let item = entity(&format!("list{i}-item"), j);
                        facts.push(fact(&item, "item/list", Value::Entity(entity("list", i))));
                        facts.push(fact(&item, "item/title", text(format!("item {j}"))));
                    }
                }
                Mix::Nested => {
                    // 4 notebooks of 5 cards, each card with two tags.
                    for notebook in 0..4 {
                        let book = entity(&format!("nb{i}"), notebook);
                        facts.push(fact(&book, &format!("nb{i}/title"), text(format!("notebook {notebook}"))));
                        for card in 0..5 {
                            let todo = entity(&format!("todo{i}"), notebook * 5 + card);
                            facts.push(fact(&todo, &format!("todo{i}/notebook"), Value::Entity(book.clone())));
                            facts.push(fact(&todo, &format!("todo{i}/title"), text(format!("card {card}"))));
                        }
                    }
                }
            }
        }
        let mut changes: Vec<Instruction> = one(facts).into_iter().collect();
        if let Mix::Nested = self {
            for i in 0..k {
                for todo in 0..20 {
                    for tag in ["a", "b"] {
                        changes.push(Instruction::Assert(
                            fact(&entity(&format!("todo{i}"), todo), &format!("todo{i}/tag"), text(tag)),
                            Cardinality::Many,
                        ));
                    }
                }
            }
        }
        changes.into_iter().collect()
    }

    /// The change that moves one row of subscription 0.
    fn change(self, round: usize) -> Changes {
        let (of, the) = match self {
            Mix::Disjoint => (entity("k0-item", round % SHOWN), "k0/title"),
            Mix::Shared => (entity("list0-item", round % SHOWN), "item/title"),
            Mix::Nested => (entity("todo0", round % SHOWN), "todo0/title"),
        };
        one([fact(&of, the, text(format!("renamed r{round}")))])
    }

    fn query(self, i: usize) -> ConceptQuery {
        match self {
            Mix::Disjoint => applied(
                json!({ "title": { "the": format!("k{i}/title"), "as": "text:" } }),
                &[("this", v("this")), ("title", v("title"))],
            ),
            Mix::Shared => applied(
                json!({
                    "list": { "the": "item/list", "as": "entity:" },
                    "title": { "the": "item/title", "as": "text:" }
                }),
                &[
                    ("this", v("this")),
                    ("list", Term::constant(entity("list", i))),
                    ("title", v("title")),
                ],
            ),
            Mix::Nested => unreachable!("a nested mix subscribes folds"),
        }
    }
}

/// The notebooks of namespace `i`, each with its cards and their tags.
fn pages(i: usize) -> Result<Pages> {
    let cards = Fold::new(
        applied(
            json!({
                "notebook": { "the": format!("todo{i}/notebook"), "as": "entity:" },
                "title": { "the": format!("todo{i}/title"), "as": "text:" }
            }),
            &[("this", v("t")), ("notebook", v("member-of")), ("title", v("todo-title"))],
        ),
        applied(
            json!({ "tag": { "the": format!("todo{i}/tag"), "as": "text:", "cardinality": "many" } }),
            &[("this", v("t")), ("tag", v("tag"))],
        ),
        Reduce::new(
            vec!["t".into()],
            vec![
                ReduceEntry::new("notebook", Aggregator::Min, v("member-of")),
                ReduceEntry::new("title", Aggregator::Min, v("todo-title")),
                ReduceEntry::new("tags", Aggregator::Distinct, v("tag")),
            ],
        ),
    )
    .with_projection(
        "card",
        MapPattern::new([
            (text("id"), v("t").into()),
            (text("title"), v("title").into()),
            (text("tags"), v("tags").into()),
        ])?,
    )?;
    Ok(Fold::new(
        applied(
            json!({ "title": { "the": format!("nb{i}/title"), "as": "text:" } }),
            &[("this", v("notebook")), ("title", v("notebook-title"))],
        ),
        cards,
        Reduce::new(
            vec!["notebook".into()],
            vec![ReduceEntry::new("cards", Aggregator::Distinct, v("card"))],
        ),
    ))
}

struct Open<S> {
    site: Site,
    mix: Mix,
    subscriptions: Vec<S>,
}

impl<S: Standing> Case for Open<S> {
    async fn step(&mut self, round: usize) -> Result<(&'static str, Sample)> {
        let write = timed(&self.site, self.mix.change(round)).await?;
        let before: Vec<_> = self.subscriptions.iter().map(Standing::evaluations).collect();
        let allocs = super::calls();
        let mut sample = Sample {
            write,
            rows: Some(0),
            ..Sample::default()
        };
        for (index, subscription) in self.subscriptions.iter_mut().enumerate() {
            let started = Instant::now();
            let (delta, rows) = subscription.round(self.site.operator()).await?;
            let took = started.elapsed();
            sample.poll += took;
            match (index, delta) {
                (0, Some((1, 1))) => {}
                (0, other) => bail!("the affected subscription gave {other:?}"),
                (_, None) => {}
                // An unaffected subscription that evaluated and found
                // nothing moved: its evaluation is counted, not refused.
                (_, Some((0, 0))) => sample.unaffected_evaluated += 1,
                (index, Some(other)) => bail!("subscription {index} moved by {other:?}"),
            }
            sample.rows = match (sample.rows, rows) {
                (Some(total), Some(rows)) => Some(total + rows),
                _ => None,
            };
            if index > 0 {
                sample.unaffected += took;
                sample.unaffected_rows += rows.unwrap_or(0);
            }
        }
        sample.allocs = super::calls() - allocs;
        sample.moved = 2;
        for (subscription, (recomputes, maintenances, refolds)) in self.subscriptions.iter().zip(before) {
            let (r, m, f) = subscription.evaluations();
            sample.recomputes += r - recomputes;
            sample.maintenances += m - maintenances;
            sample.refolds += f - refolds;
        }
        Ok(("rename-one", sample))
    }
}

async fn open_mix<S: Standing>(
    site: Site,
    mix: Mix,
    k: usize,
    subscriptions: Vec<S>,
    runs: usize,
    warmup: usize,
) -> Result<(Vec<(&'static str, Vec<Sample>)>, Extra, Open<S>)> {
    let mut case = Open {
        site,
        mix,
        subscriptions,
    };
    let started = Instant::now();
    for subscription in case.subscriptions.iter_mut() {
        let (delta, _) = subscription.round(case.site.operator()).await?;
        if delta.is_none() {
            bail!("a first poll answers");
        }
    }
    let first_poll = started.elapsed() / k as u32;
    let labeled = drive(&mut case, runs, warmup).await?;
    Ok((
        labeled,
        Extra {
            retained: None,
            first_poll,
            first_rows: None,
        },
        case,
    ))
}

async fn subscriptions(runs: usize, warmup: usize) -> Result<()> {
    for place in PLACES {
        if !chosen("IVM_PLACES", place.name()) {
            continue;
        }
        for mix in [Mix::Disjoint, Mix::Shared, Mix::Nested] {
            for k in OPEN {
                let site = Site::open(place, &[], mix.seed(k)).await?;
                let (labeled, mut extra) = match mix {
                    Mix::Nested => {
                        let subscriptions = (0..k)
                            .map(|i| Ok(site.nested(pages(i)?)))
                            .collect::<Result<Vec<_>>>()?;
                        let (labeled, mut extra, case) =
                            open_mix(site, mix, k, subscriptions, runs, warmup).await?;
                        let fresh = case.site.select(pages(0)?).await?;
                        let kept: Vec<_> = case.subscriptions[0].results().cloned().collect();
                        if !same(&kept, &fresh) {
                            bail!("the nested fold differs from a fresh select");
                        }
                        extra.retained = Some(retained(case.subscriptions) / k as i64);
                        (labeled, extra)
                    }
                    _ => {
                        let subscriptions: Vec<_> =
                            (0..k).map(|i| site.subscribe(mix.query(i))).collect();
                        let (labeled, mut extra, case) =
                            open_mix(site, mix, k, subscriptions, runs, warmup).await?;
                        check(&case.site, &case.subscriptions[0], mix.query(0)).await?;
                        extra.retained = Some(retained(case.subscriptions) / k as i64);
                        (labeled, extra)
                    }
                };
                extra.first_rows = None;
                report("subscriptions", mix.name(), place, k, &labeled, extra);
            }
        }
    }
    Ok(())
}

// Measurement 3: a window move, and an outline.

const WIDTH: usize = 50;
const LISTS: [usize; 3] = [512, 10_000, 30_000];

fn window_fields(namespace: &str) -> serde_json::Value {
    json!({ "with": {
        "at": { "the": format!("{namespace}/at"), "as": "integer:" },
        "body": { "the": format!("{namespace}/body"), "as": "text:" }
    }})
}

fn message() -> serde_json::Value {
    json!({
        "assert": window_fields("message"),
        "where": { "this": var("this"), "at": var("at"), "body": var("body") }
    })
}

fn within(lower: serde_json::Value, upper: serde_json::Value) -> [serde_json::Value; 2] {
    [
        json!({ "assert": ">=", "where": { "of": var("at"), "with": lower } }),
        json!({ "assert": "<", "where": { "of": var("at"), "with": upper } }),
    ]
}

fn rows_of(namespace: &str) -> ConceptQuery {
    let fields = window_fields(namespace);
    applied(
        fields["with"].clone(),
        &[("this", v("this")), ("at", v("at")), ("body", v("body"))],
    )
}

/// The rule of the segment `[lower, lower + WIDTH)`, its bounds constants.
fn segment(lower: usize) -> (DeductiveRule, ConceptQuery) {
    let namespace = format!("window.segment.{lower}");
    let [above, below] = within(json!(lower as i64), json!((lower + WIDTH) as i64));
    let rule = rule(json!({
        "deduce": window_fields(&namespace),
        "when": [message(), above, below]
    }));
    (rule, rows_of(&namespace))
}

fn window_entity() -> Entity {
    entity("window", 0)
}

/// The rule of the rows a window entity holds, its bounds its facts.
fn paged() -> (DeductiveRule, ConceptQuery) {
    let [above, below] = within(var("lower"), var("upper"));
    let rule = rule(json!({
        "deduce": window_fields("window.page"),
        "when": [
            {
                "assert": { "with": {
                    "lower": { "the": "window/lower", "as": "integer:" },
                    "upper": { "the": "window/upper", "as": "integer:" }
                }},
                "where": {
                    "this": { "entity:": window_entity().to_string() },
                    "lower": var("lower"),
                    "upper": var("upper")
                }
            },
            message(),
            above,
            below
        ]
    }));
    (rule, rows_of("window.page"))
}

fn bounds(lower: usize) -> [Fact; 2] {
    [
        fact(&window_entity(), "window/lower", Value::SignedInt(lower as i128)),
        fact(
            &window_entity(),
            "window/upper",
            Value::SignedInt((lower + WIDTH) as i128),
        ),
    ]
}

fn messages(size: usize) -> Vec<Fact> {
    (0..size)
        .flat_map(|index| {
            let this = entity("message", index);
            [
                fact(&this, "message/at", Value::SignedInt(index as i128)),
                fact(&this, "message/body", text(format!("message {index}"))),
            ]
        })
        .collect()
}

struct Moved {
    site: Site,
    subscription: Subscription<ConceptQuery>,
    start: usize,
}

impl Case for Moved {
    async fn step(&mut self, round: usize) -> Result<(&'static str, Sample)> {
        let lower = self.start + (round + 1) % 2;
        let write = timed(&self.site, one(bounds(lower))).await?;
        let polled = poll(&mut self.subscription, self.site.operator()).await?;
        if polled.delta != Some((1, 1)) {
            bail!("a move by one row gave {:?}", polled.delta);
        }
        Ok((
            "move-one-row",
            Sample {
                write,
                poll: polled.took,
                rows: Some(polled.rows),
                allocs: polled.allocs,
                moved: 2,
                recomputes: polled.recomputes,
                maintenances: polled.maintenances,
                ..Sample::default()
            },
        ))
    }
}

struct Resubscribed {
    site: Site,
    start: usize,
}

impl Case for Resubscribed {
    async fn step(&mut self, round: usize) -> Result<(&'static str, Sample)> {
        let (_, query) = segment(self.start + round % 2);
        let started = Instant::now();
        let mut subscription = self.site.subscribe(query);
        let opened = started.elapsed();
        let polled = poll(&mut subscription, self.site.operator()).await?;
        if polled.delta != Some((WIDTH, 0)) {
            bail!("a constant window gave {:?}", polled.delta);
        }
        Ok((
            "subscribe-and-poll",
            Sample {
                poll: opened + polled.took,
                rows: Some(polled.rows),
                allocs: polled.allocs,
                moved: WIDTH,
                recomputes: polled.recomputes,
                maintenances: polled.maintenances,
                retained: Some(retained(subscription)),
                ..Sample::default()
            },
        ))
    }
}

async fn window(runs: usize, warmup: usize) -> Result<()> {
    for place in PLACES {
        if !chosen("IVM_PLACES", place.name()) {
            continue;
        }
        for size in LISTS {
            let start = size / 2;
            let (rule, query) = paged();
            let mut seed = messages(size);
            seed.extend(bounds(start));
            let site = Site::open(place, &[rule], one(seed)).await?;
            let mut subscription = site.subscribe(query.clone());
            let mut extra = first(&site, &mut subscription, WIDTH).await?;
            let mut case = Moved {
                site,
                subscription,
                start,
            };
            let labeled = drive(&mut case, runs, warmup).await?;
            check(&case.site, &case.subscription, query).await?;
            extra.retained = Some(retained(case.subscription));
            report("window", "joined", place, size, &labeled, extra);

            let rules = [segment(start).0, segment(start + 1).0];
            let site = Site::open(place, &rules, one(messages(size))).await?;
            let mut case = Resubscribed { site, start };
            let labeled = drive(&mut case, runs, warmup).await?;
            report("window", "constant-resubscribed", place, size, &labeled, Extra::default());
        }
    }
    Ok(())
}

/// The nodes of the outline; `IVM_NODES` overrides it, to find how its
/// cost grows.
fn nodes() -> usize {
    std::env::var("IVM_NODES")
        .ok()
        .and_then(|nodes| nodes.parse().ok())
        .unwrap_or(1_000)
}

fn position() -> serde_json::Value {
    json!({ "position": { "the": "outline/position", "as": "natural:", "cardinality": "many" } })
}

fn read(the: &str, kind: &str, of: &str, is: &str) -> serde_json::Value {
    json!({
        "assert": { "with": { "value": { "the": the, "as": kind, "cardinality": "many" } } },
        "where": { "this": var(of), "value": var(is) }
    })
}

/// The position of each node: the first node's is its `outline/start`,
/// the next node's one more. With `twice`, also a node two steps on is
/// two places on, a rule that reads `outline/next` twice.
fn outline_rules(twice: bool) -> Vec<DeductiveRule> {
    let with = position();
    let mut rules = vec![
        rule(json!({
            "deduce": { "with": with },
            "when": [read("outline/start", "natural:", "this", "position")]
        })),
        rule(json!({
            "deduce": { "with": with },
            "when": [
                read("outline/next", "entity:", "previous", "this"),
                { "assert": { "with": with }, "where": { "this": var("previous"), "position": var("before") } },
                { "assert": "math/sum", "where": { "of": var("before"), "with": 1, "is": var("position") } }
            ]
        })),
    ];
    if twice {
        rules.push(rule(json!({
            "deduce": { "with": with },
            "when": [
                read("outline/next", "entity:", "previous", "middle"),
                read("outline/next", "entity:", "middle", "this"),
                { "assert": { "with": with }, "where": { "this": var("previous"), "position": var("before") } },
                { "assert": "math/sum", "where": { "of": var("before"), "with": 2, "is": var("position") } }
            ]
        })));
    }
    rules
}

fn positions() -> ConceptQuery {
    applied(position(), &[("this", v("this")), ("position", v("position"))])
}

fn node(index: usize) -> Entity {
    entity("node", index)
}

fn inserted() -> Entity {
    entity("node-inserted", 0)
}

fn outline_seed() -> Changes {
    let mut facts = vec![fact(&node(0), "outline/start", Value::UnsignedInt(0))];
    for index in 0..nodes() - 1 {
        facts.push(fact(&node(index), "outline/next", Value::Entity(node(index + 1))));
    }
    one(facts)
}

struct Edited {
    site: Site,
    subscription: Subscription<ConceptQuery>,
}

impl Case for Edited {
    const KINDS: usize = 2;

    async fn step(&mut self, round: usize) -> Result<(&'static str, Sample)> {
        let middle = nodes() / 2;
        let (label, changes, expected) = if round.is_multiple_of(2) {
            (
                "insert-middle",
                one([
                    fact(&node(middle - 1), "outline/next", Value::Entity(inserted())),
                    fact(&inserted(), "outline/next", Value::Entity(node(middle))),
                ]),
                (nodes() - middle + 1, nodes() - middle),
            )
        } else {
            let mut changes: Vec<Instruction> =
                one([fact(&node(middle - 1), "outline/next", Value::Entity(node(middle)))])
                    .into_iter()
                    .collect();
            changes.push(Instruction::Retract(fact(
                &inserted(),
                "outline/next",
                Value::Entity(node(middle)),
            )));
            let changes: Changes = changes.into_iter().collect();
            ("delete-middle", changes, (nodes() - middle, nodes() - middle + 1))
        };
        let write = timed(&self.site, changes).await?;
        let polled = poll(&mut self.subscription, self.site.operator()).await?;
        if polled.delta != Some(expected) {
            bail!("{label} gave {:?}, not {expected:?}", polled.delta);
        }
        Ok((
            label,
            Sample {
                write,
                poll: polled.took,
                rows: Some(polled.rows),
                allocs: polled.allocs,
                moved: expected.0 + expected.1,
                recomputes: polled.recomputes,
                maintenances: polled.maintenances,
                ..Sample::default()
            },
        ))
    }
}

async fn outline(runs: usize, warmup: usize) -> Result<()> {
    for place in PLACES {
        if !chosen("IVM_PLACES", place.name()) {
            continue;
        }
        for (shape, twice) in [("outline", false), ("outline-declining", true)] {
            if !chosen("IVM_OUTLINE", shape) {
                continue;
            }
            let site = Site::open(place, &outline_rules(twice), outline_seed()).await?;
            let mut subscription = site.subscribe(positions());
            let mut extra = first(&site, &mut subscription, nodes()).await?;
            let mut case = Edited { site, subscription };
            let labeled = drive(&mut case, runs, warmup).await?;
            check(&case.site, &case.subscription, positions()).await?;
            extra.retained = Some(retained(case.subscription));
            report("outline", shape, place, nodes(), &labeled, extra);
        }
    }
    Ok(())
}
