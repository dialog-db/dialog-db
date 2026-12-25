//! The rules about syntax a branch stores, found by the operators of the
//! forms being compiled.
//!
//! A compile needs the rules that take part in expanding its forms and no
//! others, on a replica that may hold none of the branch's blocks. It asks
//! [`SyntaxRules::take`] for the operators its forms apply:
//!
//! 1. The rules indexed under each operator (`dialog.rule/operator`).
//! 2. For each relation of an author's that one of them concludes, the rules
//!    that conclude it and the rules that read it. For each one of them reads,
//!    the rules that conclude it. So on until nothing new is named.
//!
//! The lookups of one step are asked together, so a step costs one trip to a
//! remote and not one for each rule. Where an expansion holds an operator not
//! asked for yet, the compile takes it too.
//!
//! Every read is of the revision the set was opened at. Two replicas at one
//! revision therefore take the same rules, or one of them fails: a block that
//! cannot be read is an error and never a rule left out.
//!
//! A rule that reads what other rules conclude of a form, an expansion or a
//! warning, takes part whatever the operator, and is asked for with the first.
//!
//! # What is not a rule here
//!
//! A peer may store what it likes, so a rule is told by its value and entity
//! alone ([`SyntaxRule::read`]) and an index entry is only a way to it. What
//! is no rule here is set aside ([`SyntaxRules::set_aside`]), and every form
//! compiles without it. One of a newer version is set aside too, though a newer
//! replica expands by it, so a compile says so at the forms that lead to it
//! ([`SyntaxRules::unread`]).
//!
//! Rules that are each good can be bad together, where one concludes a relation
//! unless another holds and the other the reverse. Every rule of such a cycle
//! is set aside. Each rule of a cycle leads to all the others, so a set that
//! holds one holds the cycle, and which rules are set aside does not depend on
//! the operators asked for.

use std::collections::{BTreeMap, BTreeSet};

use dialog_capability::Provider;
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{DialogCorpusError, Entity, Fact, Relation, Selector, Value};
use dialog_effects::archive::{Get, Load as ArchiveLoad};
use dialog_effects::blob::Load as BlobLoad;
use dialog_query::definition::syntax::{FOLLOWED, SyntaxRule, operator_entity};
use dialog_query::rule::statement::on_entity;
use dialog_search_tree::nodes;
use futures_util::TryStreamExt as _;
use futures_util::future::try_join_all;

use crate::repository::source::Source;
use crate::rules::error::{RuleError, judge_definition};
use crate::rules::{derives_attr, operator_attr, reads_attr, source_selector};
use crate::{Branch, CommitError, Select};

/// A place in an index: the attribute and the key.
type Place = (Relation, Entity);

/// The rules about syntax read so far of one revision of a branch.
///
/// Opened by [`Branch::syntax_rules`].
#[derive(Debug)]
pub struct SyntaxRules {
    /// The branch, at the revision read.
    at: Source,
    rules: BTreeMap<Entity, SyntaxRule>,
    set_aside: BTreeMap<Entity, RuleError>,
    /// The rules set aside for what others of the set say.
    parted: BTreeMap<Entity, SyntaxRule>,
    /// What stood at each place looked up.
    found: BTreeMap<Place, Vec<Entity>>,
    /// Every entity read, whatever it is.
    read: BTreeSet<Entity>,
    /// The operators whose rules are all read.
    whole: BTreeSet<String>,
}

impl Branch {
    /// The rules about syntax the branch stores at the revision it is at now,
    /// none read yet.
    pub fn syntax_rules(&self) -> SyntaxRules {
        SyntaxRules::of(Source::from(self.clone()))
    }
}

/// The places that lead on from `rule`.
fn onward(rule: &SyntaxRule) -> Vec<Place> {
    let concluded = rule.concludes().iter().filter_map(on_entity);
    let read = (rule.reads().iter())
        .filter(|the| !FOLLOWED.contains(&the.as_str()))
        .filter_map(on_entity);
    concluded
        .flat_map(|on| [(derives_attr(), on.clone()), (reads_attr(), on)])
        .chain(read.map(|on| (derives_attr(), on)))
        .collect()
}

/// The places of the rules that take part whatever the operator.
fn always() -> impl Iterator<Item = Place> {
    let relations = FOLLOWED.iter().filter_map(|the| the.parse().ok());
    relations
        .filter_map(|the: Relation| on_entity(&the))
        .map(|on| (reads_attr(), on))
}

/// The place the rules of `operator` are listed at.
fn listed(operator: &str) -> Option<Place> {
    Some((operator_attr(), operator_entity(operator)?))
}

impl SyntaxRules {
    /// The rules of `at`, none read yet.
    fn of(at: Source) -> Self {
        SyntaxRules {
            at,
            rules: BTreeMap::new(),
            set_aside: BTreeMap::new(),
            parted: BTreeMap::new(),
            found: BTreeMap::new(),
            read: BTreeSet::new(),
            whole: BTreeSet::new(),
        }
    }

    /// Reads the rules that take part in expanding a form of one of
    /// `operators`, those not read before. Whether any operator was new.
    ///
    /// An error is a read that failed. What was read stays, and the set does
    /// not hold every rule of `operators`: nothing is to be compiled by it
    /// until the same call succeeds.
    pub async fn take<'o, Env>(
        &mut self,
        operators: impl IntoIterator<Item = &'o str>,
        env: &Env,
    ) -> Result<bool, DialogCorpusError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<nodes::Write<CorpusNode>>
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync,
    {
        let new: BTreeSet<String> = (operators.into_iter())
            .filter(|operator| !self.whole.contains(*operator))
            .map(str::to_string)
            .collect();
        if new.is_empty() {
            return Ok(false);
        }
        let named = new.iter().filter_map(|name| listed(name));
        self.follow(named.chain(always()).collect(), env).await?;
        self.whole.extend(new);
        self.part_joint();
        Ok(true)
    }

    /// Reads every rule listed at one of the places `open`, and what each
    /// leads on to.
    async fn follow<Env>(
        &mut self,
        mut open: BTreeSet<Place>,
        env: &Env,
    ) -> Result<(), DialogCorpusError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<nodes::Write<CorpusNode>>
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync,
    {
        // What was read before leads on as well: a call that failed may have
        // stopped between a rule and what it leads to.
        let mut seen: BTreeSet<Place> = BTreeSet::new();
        while !open.is_empty() {
            let asked: Vec<Place> = (open.iter())
                .filter(|place| !self.found.contains_key(place))
                .cloned()
                .collect();
            let selectors = asked.iter().map(|(the, key)| {
                Selector::new()
                    .the(the.clone())
                    .is(Value::Entity(key.clone()))
            });
            let listings = self.select(selectors, env).await?;
            let listings: Vec<Vec<Entity>> = (listings.into_iter())
                .map(|facts| facts.into_iter().map(|fact| fact.of).collect())
                .collect();
            let entities: BTreeSet<Entity> = (listings.iter().flatten())
                .filter(|entity| !self.read.contains(entity))
                .cloned()
                .collect();
            let entities: Vec<Entity> = entities.into_iter().collect();
            let sources = self
                .select(entities.iter().map(source_selector), env)
                .await?;
            for (entity, facts) in entities.into_iter().zip(sources) {
                self.judge(entity, facts);
            }
            for (place, listing) in asked.into_iter().zip(listings) {
                for entity in &listing {
                    self.absent(&place, entity);
                }
                self.found.insert(place, listing);
            }
            seen.extend(open.iter().cloned());
            open = (open.iter())
                .flat_map(|place| &self.found[place])
                .filter_map(|entity| self.rule(entity))
                .flat_map(onward)
                .filter(|place| !seen.contains(place))
                .collect();
        }
        Ok(())
    }

    /// Whether every rule of `operator` was read.
    pub fn holds(&self, operator: &str) -> bool {
        self.whole.contains(operator)
    }

    /// The rule of `entity`, on a cycle or not.
    fn rule(&self, entity: &Entity) -> Option<&SyntaxRule> {
        self.rules.get(entity).or_else(|| self.parted.get(entity))
    }

    /// Sets aside every rule on a cycle of relations through an `unless` or a
    /// fold ([`RuleError::SyntaxCycle`]), and every one that reads what a rule
    /// with a fold concludes as the driver cannot
    /// ([`RuleError::ReadsGathered`]).
    fn part_joint(&mut self) {
        let mut leads: BTreeMap<&Relation, BTreeSet<&Relation>> = BTreeMap::new();
        for rule in self.rules.values() {
            for concluded in rule.concludes() {
                leads.entry(concluded).or_default().extend(rule.reads());
            }
        }
        // Every relation each one rests on, through any number of rules.
        let rests: BTreeMap<&Relation, BTreeSet<&Relation>> = (leads.keys())
            .map(|the| {
                let mut met = BTreeSet::new();
                let mut open: Vec<&Relation> = leads[the].iter().copied().collect();
                while let Some(next) = open.pop() {
                    if met.insert(next) {
                        open.extend(leads.get(next).into_iter().flatten().copied());
                    }
                }
                (*the, met)
            })
            .collect();
        let round = |one: &Relation, other: &Relation| {
            let rests = |one, other| rests.get(one).is_some_and(|met| met.contains(other));
            rests(one, other) && rests(other, one)
        };
        // The relations that rest on themselves through a rule that needs one
        // of them absent or whole.
        let parted: BTreeSet<&Relation> = (self.rules.values())
            .flat_map(|rule| {
                let strict = match rule.gathers() {
                    true => rule.reads(),
                    false => rule.denies(),
                };
                (rule.concludes().iter())
                    .flat_map(move |concluded| strict.iter().map(move |read| (concluded, read)))
            })
            .filter(|(concluded, read)| round(concluded, read))
            .map(|(concluded, _)| concluded)
            .collect();
        let mut cyclic = Vec::new();
        for (entity, rule) in &self.rules {
            let cycle: BTreeSet<&Relation> = (parted.iter())
                .filter(|the| {
                    let on = |one: &Relation| one == **the || round(one, the);
                    rule.concludes().iter().any(on) && rule.reads().iter().any(on)
                })
                .flat_map(|the| rests[the].iter().filter(|other| round(the, other)))
                .copied()
                .collect();
            if !cycle.is_empty() {
                let cycle = cycle.into_iter().map(|the| format!(":{the}")).collect();
                cyclic.push((entity.clone(), RuleError::SyntaxCycle { cycle }));
            }
        }
        let gathered: BTreeSet<&Relation> = (self.rules.values())
            .filter(|rule| rule.gathers())
            .flat_map(SyntaxRule::concludes)
            .collect();
        for (entity, rule) in &self.rules {
            let strict = |the: &Relation| {
                rule.gathers() || rule.denies().contains(the) || rule.opens().contains(the)
            };
            let mut read = rule.reads().iter();
            if let Some(the) = read.find(|the| gathered.contains(the) && strict(the))
                && !cyclic.iter().any(|(held, _)| held == entity)
            {
                let relation = the.to_string();
                cyclic.push((entity.clone(), RuleError::ReadsGathered { relation }));
            }
        }
        for (entity, error) in cyclic {
            if let Some(rule) = self.rules.remove(&entity) {
                self.parted.insert(entity.clone(), rule);
            }
            self.set_aside.insert(entity, error);
        }
    }

    /// Every rule read that takes part, by its entity.
    pub fn rules(&self) -> impl Iterator<Item = &SyntaxRule> {
        self.rules.values()
    }

    /// What was found and takes no part, with why.
    pub fn set_aside(&self) -> &BTreeMap<Entity, RuleError> {
        &self.set_aside
    }

    /// The rules that a form of `operator` leads to and that are of a newer
    /// version, or an index lists for `operator` and that cannot be read. What
    /// the form expands to can lack what they say, which its author is to be
    /// told.
    pub fn unread(&self, operator: &str) -> BTreeMap<&Entity, &RuleError> {
        let mut unread = BTreeMap::new();
        let mut open: Vec<Place> = listed(operator).into_iter().chain(always()).collect();
        let mut seen: BTreeSet<Place> = open.iter().cloned().collect();
        while let Some(place) = open.pop() {
            for entity in self.found.get(&place).into_iter().flatten() {
                match self.rule(entity) {
                    Some(rule) => {
                        let onward = onward(rule).into_iter();
                        open.extend(onward.filter(|place| seen.insert(place.clone())));
                    }
                    None => unread.extend(self.set_aside.get_key_value(entity)),
                }
            }
        }
        unread
    }

    /// Notes what `entity`, holding `facts` under `dialog.rule/source`, is.
    fn judge(&mut self, entity: Entity, facts: Vec<Fact>) {
        let mut errors = Vec::new();
        for fact in &facts {
            // Bytes are the body of an ordinary rule, which concludes facts
            // and takes no part in a compile.
            if matches!(fact.is, Value::Bytes(_)) {
                continue;
            }
            match judge_definition(&entity, &fact.is) {
                // One value alone is what the entity names.
                Ok(rule) => {
                    self.rules.insert(entity.clone(), rule);
                    self.read.insert(entity);
                    return;
                }
                Err(error) => errors.push(error),
            }
        }
        // A value beside a newer rule is not of its entity.
        let at = (errors.iter())
            .position(|error| matches!(error, RuleError::NewerDefinition { .. }))
            .unwrap_or_default();
        if at < errors.len() {
            let error = errors.swap_remove(at);
            self.set_aside.insert(entity.clone(), error);
        }
        self.read.insert(entity);
    }

    /// Notes `entity`, listed at `place`, where only a rule about syntax is
    /// listed there and it is none.
    fn absent(&mut self, place: &Place, entity: &Entity) {
        if place.0 == operator_attr() && self.rule(entity).is_none() {
            self.set_aside
                .entry(entity.clone())
                .or_insert(RuleError::Absent);
        }
    }

    /// The facts of each of `selectors`, asked together.
    async fn select<Env>(
        &self,
        selectors: impl IntoIterator<Item = Selector<Constrained>>,
        env: &Env,
    ) -> Result<Vec<Vec<Fact>>, DialogCorpusError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<nodes::Write<CorpusNode>>
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync,
    {
        try_join_all(selectors.into_iter().map(|selector| async move {
            let select = Select::from_view(self.at.as_view(), selector);
            let facts = select.to_owned().perform(env).await?;
            facts.try_collect().await
        }))
        .await
    }
}

/// Refuse a rule of `written`, which a commit writes to `at` as it withdraws
/// the rules `withdrawn`, that closes a cycle through an `unless` or a fold
/// with the rules there ([`RuleError::SyntaxCycle`]), or that cannot be used
/// beside them ([`RuleError::ReadsGathered`]): a peer's is set aside,
/// and the commit's own is refused where its author can act. Only a rule that
/// concludes or reads a relation of its author's can, so no other costs a read.
pub(crate) async fn refuse_joint<Env>(
    at: Source,
    written: Vec<SyntaxRule>,
    withdrawn: BTreeSet<Entity>,
    env: &Env,
) -> Result<(), CommitError>
where
    Env: Provider<Get>
        + Provider<ArchiveLoad>
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<nodes::Write<CorpusNode>>
        + Provider<BlobLoad>
        + Holds
        + ConditionalSync,
{
    let mut rules = SyntaxRules::of(at);
    let mut open = BTreeSet::new();
    let own: BTreeSet<Entity> = (written.iter()).map(|rule| rule.entity().clone()).collect();
    for rule in written {
        open.extend(onward(&rule));
        rules.read.insert(rule.entity().clone());
        rules.rules.insert(rule.entity().clone(), rule);
    }
    // One the commit withdraws is not there after it.
    rules.read.extend(withdrawn);
    rules.follow(open, env).await?;
    rules.part_joint();
    // One it writes that sets another aside is refused as one set aside is.
    let gathered: BTreeMap<String, &Entity> = (rules.rules.iter())
        .filter(|(entity, rule)| own.contains(*entity) && rule.gathers())
        .flat_map(|(entity, rule)| {
            rule.concludes()
                .iter()
                .map(move |the| (the.to_string(), entity))
        })
        .collect();
    let refused = rules.parted.keys().find_map(|entity| {
        let reason = rules.set_aside.get(entity)?;
        let rule = match reason {
            _ if own.contains(entity) => entity,
            RuleError::ReadsGathered { relation } => gathered.get(relation)?,
            _ => return None,
        };
        Some((rule.clone(), reason.clone()))
    });
    match refused {
        Some((rule, reason)) => Err(CommitError::InvalidRule { rule, reason }),
        None => Ok(()),
    }
}
