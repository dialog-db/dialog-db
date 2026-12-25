//! What a read asks for before it is known to need it.
//!
//! The rules a read reaches are found one from another: a relation leads to
//! the rules that derive it, a rule to the relations it reads. A replica
//! that fetches on demand waits for each step of that, and the read's own
//! assembly takes a step of its own for each rule's body. The walk here runs
//! beside the assembly and follows what the rules are filed as reading, so
//! it finds the bodies the assembly will want sooner than the assembly does.
//!
//! Nothing is answered from here. What a peer files a rule as reading, or an
//! older release did not file, costs fetches or saves none, at most of what
//! [`FORETOLD`] relations lead to.

use std::collections::{HashMap, HashSet};
use std::ops::RangeInclusive;

use dialog_capability::Provider;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::selector_range;
use dialog_corpus::{
    Datum, Entity, Extent, Fact, Key, KeyViewConstruct, Likelihood, Preload, PreloadRequest,
    Selector, State, Value, ValueKey,
};
use dialog_query::concept::descriptor::ConceptDescriptor;
use dialog_query::rule::statement::{attribute_on, on_entity, reads_attr};
use dialog_search_tree::{DialogSearchTreeError, Entry};
use futures_util::stream::FuturesUnordered;
use futures_util::{Stream, StreamExt as _};
use parking_lot::Mutex;

use super::{QueryEnv, select_from_source};
use crate::Index;
use crate::repository::archive::TreeEnv;
use crate::repository::source::Source;
use crate::rules::{derives_selector, source_selector};

/// The most relations a read follows its rules through ahead of reading
/// them ([`QueryEnv::foretell_rules`]). Past any program written by hand,
/// and a bound on what a rule filed as reading everything makes a read
/// fetch.
pub(crate) const FORETOLD: usize = 256;

/// How far from a lookup's answer the walk looks among the entries that are
/// held, in entries, either way: a block or two.
const BESIDE: usize = 1024;

/// What a line files rules as reading, as far as a walk came across it.
#[derive(Default)]
struct Filed {
    /// The relations between these were all looked at.
    spans: Vec<RangeInclusive<Entity>>,
    /// The `on:` entities each rule is filed as reading.
    reads: HashMap<Entity, Vec<Entity>>,
}

/// A lookup of the walk in one line.
enum Step {
    /// The rules filed as deriving an `on:` entity.
    Deriving(Entity),
    /// What a rule is filed as reading.
    Reads(Entity),
}

/// Where a step of the walk leads.
#[derive(Default)]
struct Reached {
    rules: Vec<Entity>,
    relations: Vec<Entity>,
}

impl QueryEnv<'_> {
    /// Follow the rules a read of `concept` reaches by the relations each
    /// is filed as reading, and ask for the body of each as it is found.
    pub(super) async fn foretell_rules(&self, concept: &ConceptDescriptor) {
        let filed: Vec<Mutex<Filed>> = self.sources.iter().map(|_| Mutex::default()).collect();
        let mut followed: HashSet<Entity> = HashSet::new();
        let mut asked: HashSet<(usize, Entity)> = HashSet::new();
        let mut frontier: Vec<Entity> = Vec::new();
        for (_, field) in concept.with().iter() {
            if let Some(the) = field.the().attribute()
                && let Some(on) = on_entity(&the)
                && followed.insert(on.clone())
            {
                frontier.push(on);
            }
        }
        // Each lookup leads on as it is answered, whatever others wait for.
        let mut following = FuturesUnordered::new();
        loop {
            for on in frontier.drain(..) {
                for (line, filed) in filed.iter().enumerate() {
                    let step = Step::Deriving(on.clone());
                    following.push(self.foretell_step(line, step, filed));
                }
            }
            let Some((line, Reached { rules, relations })) = following.next().await else {
                return;
            };
            for rule in rules {
                if asked.insert((line, rule.clone())) {
                    following.push(self.foretell_step(line, Step::Reads(rule), &filed[line]));
                }
            }
            for on in relations {
                if followed.len() < FORETOLD && followed.insert(on.clone()) {
                    if let Some(the) = attribute_on(&on) {
                        self.foretell(Selector::new().the(the), Extent::Edges).await;
                    }
                    frontier.push(on);
                }
            }
        }
    }

    /// One lookup in the line at `line`, and where it leads. The body of a
    /// rule it finds is asked for.
    async fn foretell_step(
        &self,
        line: usize,
        step: Step,
        filed: &Mutex<Filed>,
    ) -> (usize, Reached) {
        let source = &self.sources[line];
        let mut reached = Reached::default();
        match step {
            Step::Deriving(on) => {
                for rule in self.foreseen(source, derives_selector(&on)).await {
                    let body = source_selector(&rule.of);
                    self.foretell(body, Extent::Whole).await;
                    reached.rules.push(rule.of);
                }
                if !reached.rules.is_empty() {
                    self.look_beside(source, &on, filed).await;
                    let filed = filed.lock();
                    let known = reached
                        .rules
                        .iter()
                        .filter_map(|rule| filed.reads.get(rule));
                    reached.relations = known.flatten().cloned().collect();
                }
            }
            Step::Reads(rule) => {
                let reads = Selector::new()
                    .the(reads_attr())
                    .of_starting_with(rule.as_str());
                for fact in self.foreseen(source, reads).await {
                    if let Value::Entity(on) = fact.is {
                        reached.relations.push(on);
                    }
                }
            }
        }
        (line, reached)
    }

    /// Note what `source` files rules as reading around the rules it files
    /// under `on`, as far as the blocks are held.
    ///
    /// A relation's rules are filed under it, the ones that read it beside
    /// the ones that derive it, and relations by their names, so those of
    /// one domain stand together: the block that names a rule often tells
    /// what the rule reads too, and no fetch waits for it. Fetches nothing,
    /// and passes [`BESIDE`] entries at most either way.
    async fn look_beside(&self, source: &Source, on: &Entity, filed: &Mutex<Filed>) {
        if filed.lock().spans.iter().any(|span| span.contains(on)) {
            return;
        }
        let view = source.as_view();
        let Some(root) = view.root() else {
            return;
        };
        let tree = Index::at(view.subject(), NodeHash::from(root)).locally();
        let store: &dyn TreeEnv = self.env;
        let Ok(manifest) = tree.manifest(&store).await else {
            return;
        };
        let start = selector_range(&derives_selector(on), &manifest)
            .start()
            .clone();
        let least = <ValueKey<Key> as KeyViewConstruct>::min().into_key();
        let most = <ValueKey<Key> as KeyViewConstruct>::max().into_key();
        let (mut first, mut last) = (on.clone(), on.clone());
        let mut reads = Vec::new();
        let after = tree.stream_range(start.clone()..=most, &store);
        for (rule, on, reading) in filed_among(after).await {
            last = on.clone().max(last);
            reads.extend(reading.then_some((rule, on)));
        }
        let before = tree.stream_range_reverse(least..start, &store);
        for (rule, on, reading) in filed_among(before).await {
            first = on.clone().min(first);
            reads.extend(reading.then_some((rule, on)));
        }
        let mut filed = filed.lock();
        filed.spans.push(first..=last);
        for (rule, on) in reads {
            filed.reads.entry(rule).or_default().push(on);
        }
    }

    /// Ask for `extent` of `selector` to be fetched, and say whether that
    /// was taken up: not where nothing is fetched ahead, nor by a verdict on
    /// a commit, which reads what the commit's rules reach and evaluates
    /// nothing.
    pub(super) async fn foretell(&self, selector: Selector<Constrained>, extent: Extent) -> bool {
        if self.verdict.is_some() {
            return false;
        }
        let hint = PreloadRequest {
            selector,
            extent,
            likelihood: Likelihood::Likely,
        };
        Provider::<Preload>::execute(self, hint).await
    }

    /// The facts of `selector` in `source`, for a guess: none where they do
    /// not read, which whoever reads them for an answer meets.
    async fn foreseen(&self, source: &Source, selector: Selector<Constrained>) -> Vec<Fact> {
        let Ok(rows) = select_from_source(source, self.env, selector).await else {
            return Vec::new();
        };
        let rows: Vec<_> = rows.collect().await;
        rows.into_iter()
            .filter_map(|row| row.ok()?.to_owned().ok())
            .collect()
    }
}

/// The rules `entries` file under an `on:` entity, each with that entity and
/// whether it is filed as reading it: up to the first entry that does not
/// read or is filed under another value, and [`BESIDE`] of them.
async fn filed_among(
    entries: impl Stream<Item = Result<Entry<Key, State<Datum>>, DialogSearchTreeError>>,
) -> Vec<(Entity, Entity, bool)> {
    let reads = reads_attr();
    let mut entries = Box::pin(entries.take(BESIDE));
    let mut filed = Vec::new();
    while let Some(Ok(entry)) = entries.next().await {
        let State::Added(datum) = &entry.value else {
            continue;
        };
        let Ok(fact) = Fact::from_key_datum_with_value(&entry.key, datum, None) else {
            continue;
        };
        match fact.is {
            Value::Entity(on) if on.as_str().starts_with("on:") => {
                filed.push((fact.of, on, fact.the == reads));
            }
            _ => break,
        }
    }
    filed
}
