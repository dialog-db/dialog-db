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
//! The lookups of one step are asked together, and then the rules they list, so
//! a step costs two waits of a remote for each level of the tree a replica
//! lacks, and not two for each rule. Where an expansion holds an operator not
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
//! unless another holds and the other the reverse. The newest is set aside, and
//! the next, until the others can be used together, as rules over data are
//! ([`Installed`]): a rule that worked goes on working whatever a peer adds.
//! Each rule of a cycle leads to all the others, so a set that holds one holds
//! the cycle, and which rules are set aside does not depend on the operators
//! asked for.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;

use dialog_capability::Provider;
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{
    DialogCorpusError, Entity, Fact, FactView, Relation, Selector, Value, pass_over,
};
use dialog_effects::archive::{Get, Load as ArchiveLoad};
use dialog_effects::blob::Load as BlobLoad;
use dialog_query::concept::query::Installed;
use dialog_query::definition::syntax::{FOLLOWED, SyntaxRule, is_dialog_operator, operator_entity};
use dialog_query::rule::statement::on_entity;
use dialog_query::selection::Standing;
use dialog_search_tree::nodes;
use futures_util::TryStreamExt as _;
use futures_util::future::{join, try_join_all};

use crate::repository::fetch::alongside;
use crate::repository::source::Source;
use crate::rules::error::{RuleError, judge_syntax};
use crate::rules::{derives_attr, operator_attr, reads_attr, source_attr, stored_source_selector};
use crate::{Branch, CommitError, Select};

/// What the entity of every definition begins with, whatever its version:
/// the bodies of the rules about syntax lie under it, among those of every
/// other rule that deduces.
const DEFINITION: &str = "deduce:";

/// What the entity of every effect begins with.
const EFFECT: &str = "induce:";

/// How many blocks the bodies of definitions may lie in for a first lookup to
/// ask for them all. Beyond it a lookup reads only the blocks of the rules it
/// finds: a rule that is not used is not to be replicated, but by a few blocks
/// that save every lookup a round trip.
const BODY_BLOCKS: usize = 4;

/// How many blocks what a branch says of its ordinary rules may lie in to be
/// read beside a lookup that finds some of them ([`Branch::beside_rules`]).
///
/// Measured over 24 trees each of 100, 200 and 400 rules, for a word that
/// makes a rule, as the trees where it waited a trip longer than a check that
/// asks for less: with 4 blocks 12, 22 and 10; with 8 none, none and 10, for at
/// most 5 and 9 blocks more at 100 and 200. With 12 none, for 13 blocks more
/// at 400, over ten for the one trip.
const RULE_BLOCKS: usize = 8;

/// A place in an index: the attribute and the key.
type Place = (Relation, Entity);

/// The rules about syntax read so far of one revision of a branch.
///
/// Opened by [`Branch::syntax_rules`], or of no branch, by
/// [`SyntaxRules::unstored`]. A clone holds what was read, and reads on by
/// itself.
#[derive(Clone, Debug)]
pub struct SyntaxRules {
    /// The branch, at the revision read, where there is one.
    at: Option<Source>,
    rules: BTreeMap<Entity, SyntaxRule>,
    set_aside: BTreeMap<Entity, RuleError>,
    /// The rules set aside for what others of the set say.
    parted: BTreeMap<Entity, SyntaxRule>,
    /// When each rule was committed. One that is not there is not yet.
    installed: BTreeMap<Entity, Installed>,
    /// What stood at each place looked up.
    found: BTreeMap<Place, Vec<Entity>>,
    /// Every entity read, whatever it is.
    read: BTreeSet<Entity>,
    /// The operators whose rules are all read.
    whole: BTreeSet<String>,
    /// The operators a host expands itself ([`except`](Self::except)).
    kept: BTreeSet<String>,
    /// The rules left out whatever leads to them ([`without`](Self::without)).
    without: BTreeSet<Entity>,
}

impl Branch {
    /// The rules about syntax the branch stores at the revision it is at now,
    /// none read yet.
    pub fn syntax_rules(&self) -> SyntaxRules {
        SyntaxRules::of(Some(Source::from(self.clone())))
    }

    /// What `looking` answers, which finds rules of the branch that are then
    /// to be read. Where it waits for a remote, the blocks that hold what the
    /// branch says of each ordinary rule, its body and its name among them,
    /// are read beside it if they are few: what it finds is then read with no
    /// wait of its own. Where they are more, no such block is read.
    ///
    /// A block that cannot be read is left to the read that needs it.
    pub async fn beside_rules<T, Env>(&self, looking: impl Future<Output = T>, env: &Env) -> T
    where
        Env: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        alongside(looking, || async {
            let at = Source::from(self.clone());
            let few = |prefix: &str| {
                let rules = Selector::new().of_starting_with(prefix);
                Select::from_view(at.as_view(), rules).read_few(RULE_BLOCKS, env)
            };
            let _ = join(few(DEFINITION), few(EFFECT)).await;
        })
        .await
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

/// The rules of `rules` that cannot be used together, each with why: those on
/// a cycle of relations through an `unless` or a fold
/// ([`RuleError::SyntaxCycle`]), and those of which one reads what another
/// folds as the driver cannot ([`RuleError::ReadsGathered`]).
fn joint(rules: &BTreeMap<Entity, SyntaxRule>) -> BTreeMap<Entity, RuleError> {
    let mut leads: BTreeMap<&Relation, BTreeSet<&Relation>> = BTreeMap::new();
    for rule in rules.values() {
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
    let parted: BTreeSet<&Relation> = (rules.values())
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
    let mut bad = BTreeMap::new();
    for (entity, rule) in rules {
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
            bad.insert(entity.clone(), RuleError::SyntaxCycle { cycle });
        }
    }
    // A rule that gathers, and one that reads what it concludes under an
    // `unless`, by a pattern or into a fold.
    let gathered: BTreeSet<&Relation> = (rules.values())
        .filter(|rule| rule.gathers())
        .flat_map(SyntaxRule::concludes)
        .collect();
    let strict = |rule: &SyntaxRule, the: &Relation| {
        let (denies, opens) = (rule.denies(), rule.opens());
        rule.reads().contains(the)
            && (rule.gathers() || denies.contains(the) || opens.contains(the))
    };
    for the in gathered {
        if !rules.values().any(|rule| strict(rule, the)) {
            continue;
        }
        for (entity, rule) in rules {
            if strict(rule, the) || rule.gathers() && rule.concludes().contains(the) {
                let relation = the.to_string();
                let error = RuleError::ReadsGathered { relation };
                bad.entry(entity.clone()).or_insert(error);
            }
        }
    }
    bad
}

impl SyntaxRules {
    /// The rules of no branch: those given to [`lay`](Self::lay) alone, with
    /// nothing read.
    pub fn unstored() -> Self {
        SyntaxRules::of(None)
    }

    /// The rules of `at`, none read yet.
    fn of(at: Option<Source>) -> Self {
        SyntaxRules {
            at,
            rules: BTreeMap::new(),
            set_aside: BTreeMap::new(),
            parted: BTreeMap::new(),
            installed: BTreeMap::new(),
            found: BTreeMap::new(),
            read: BTreeSet::new(),
            whole: BTreeSet::new(),
            kept: BTreeSet::new(),
            without: BTreeSet::new(),
        }
    }

    /// These rules, but none for a form of one of `operators`: a host expands
    /// those itself, and a rule stored for one is for the hosts that do not.
    pub fn except<'o>(mut self, operators: impl IntoIterator<Item = &'o str>) -> Self {
        self.kept.extend(operators.into_iter().map(str::to_string));
        self
    }

    /// These rules, but none of `rules`, whether read already or not: those a
    /// document being checked uninstalls, or that are tried without.
    pub fn without(mut self, rules: impl IntoIterator<Item = Entity>) -> Self {
        for rule in rules {
            self.rules.remove(&rule);
            self.parted.remove(&rule);
            self.set_aside.remove(&rule);
            self.read.insert(rule.clone());
            self.without.insert(rule);
        }
        self.part_joint();
        self
    }

    /// Reads the rules that take part in expanding a form of one of
    /// `operators`, those not read before, looked up together. Whether any
    /// operator was new. One that is Dialog's own has no rule and is not
    /// looked up, so a compile of no other operator reads nothing.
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
            .filter(|operator| !is_dialog_operator(operator) && !self.kept.contains(*operator))
            .filter(|operator| !self.whole.contains(*operator))
            .map(str::to_string)
            .collect();
        if new.is_empty() {
            return Ok(false);
        }
        let named = new.iter().filter_map(|name| listed(name));
        let open = named.chain(always()).collect();
        self.follow(open, BTreeSet::new(), env).await?;
        self.whole.extend(new);
        self.part_joint();
        Ok(true)
    }

    /// Takes `written`, rules a commit is about to write, beside those of the
    /// branch, and reads what each leads on to. One the branch does not store
    /// is the newest. One it stores keeps the place it has there: a document
    /// that is applied again says nothing new. One of them that cannot be used
    /// beside the older ones is set aside ([`set_aside`]), and the commit is
    /// refused.
    ///
    /// An error is a read that failed, as of [`take`](Self::take).
    ///
    /// [`set_aside`]: Self::set_aside
    pub async fn lay<Env>(
        &mut self,
        written: impl IntoIterator<Item = SyntaxRule>,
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
        let written: Vec<SyntaxRule> = written.into_iter().collect();
        let open = written.iter().flat_map(onward).collect();
        let own = written.iter().map(|rule| rule.entity().clone()).collect();
        self.follow(open, own, env).await?;
        for rule in written {
            if self.rule(rule.entity()).is_none() {
                // What stands under its entity and is not it is no reason
                // against it.
                self.set_aside.remove(rule.entity());
                self.rules.insert(rule.entity().clone(), rule);
            }
        }
        self.part_joint();
        Ok(())
    }

    /// Reads every rule listed at one of the places `open`, and what each
    /// leads on to, and what is stored under each of `named`, asked with the
    /// first rules listed.
    async fn follow<Env>(
        &mut self,
        mut open: BTreeSet<Place>,
        mut named: BTreeSet<Entity>,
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
        let mut first = true;
        while !open.is_empty() || !named.is_empty() {
            let asked: Vec<Place> = (open.iter())
                .filter(|place| !self.found.contains_key(place))
                .cloned()
                .collect();
            let selectors = asked.iter().map(|(the, key)| {
                Selector::new()
                    .the(the.clone())
                    .is(Value::Entity(key.clone()))
            });
            let looking = self.select(selectors, env);
            // The rules listed are not known yet. Where all definitions
            // lie in a few blocks, those are asked for beside the listings,
            // and the reads below wait for nothing.
            let listings = match take(&mut first) {
                true => alongside(looking, || self.bring_bodies(env)).await?,
                false => looking.await?,
            };
            let listings: Vec<Vec<Entity>> = (listings.into_iter())
                .map(|facts| facts.into_iter().map(|(fact, _)| fact.of).collect())
                .collect();
            let entities: BTreeSet<Entity> = (listings.iter().flatten().cloned())
                .chain(take(&mut named))
                .filter(|entity| !self.read.contains(entity))
                .collect();
            let entities: Vec<Entity> = entities.into_iter().collect();
            let sources = self
                .select(entities.iter().map(stored_source_selector), env)
                .await?;
            for (entity, mut facts) in entities.into_iter().zip(sources) {
                facts.retain(|(fact, _)| fact.of == entity);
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

    /// Whether every rule of `operator` was read. One a host expands itself
    /// ([`except`](Self::except)) has none to read.
    pub fn holds(&self, operator: &str) -> bool {
        self.whole.contains(operator) || self.kept.contains(operator)
    }

    /// The rule of `entity`, on a cycle or not.
    fn rule(&self, entity: &Entity) -> Option<&SyntaxRule> {
        self.rules.get(entity).or_else(|| self.parted.get(entity))
    }

    /// Sets aside the newest of the rules that cannot be used together, until
    /// the others can ([`joint`]).
    fn part_joint(&mut self) {
        for (entity, rule) in take(&mut self.parted) {
            self.set_aside.remove(&entity);
            self.rules.insert(entity, rule);
        }
        let bad = joint(&self.rules);
        let open = self.oldest_first(bad.into_keys());
        // What is bad together is bad among these alone, so each is taken with
        // those before it.
        let mut taken: BTreeMap<Entity, SyntaxRule> = BTreeMap::new();
        for entity in open {
            let Some(rule) = self.rules.remove(&entity) else {
                continue;
            };
            taken.insert(entity.clone(), rule);
            if let Some(error) = joint(&taken).remove(&entity)
                && let Some(rule) = taken.remove(&entity)
            {
                self.set_aside.insert(entity.clone(), error);
                self.parted.insert(entity, rule);
            }
        }
        self.rules.extend(taken);
    }

    /// `entities` in the order their rules were installed, those of one
    /// install in the order of their identities.
    fn oldest_first(&self, entities: impl IntoIterator<Item = Entity>) -> Vec<Entity> {
        let installed = |entity: &Entity| self.installed.get(entity).cloned();
        let mut ordered: Vec<(Installed, Entity)> = (entities.into_iter())
            .map(|entity| (installed(&entity).unwrap_or(Installed::Pending), entity))
            .collect();
        ordered.sort();
        ordered.into_iter().map(|(_, entity)| entity).collect()
    }

    /// Every rule read that takes part, the oldest first.
    pub fn rules(&self) -> impl Iterator<Item = &SyntaxRule> {
        let ordered = self.oldest_first(self.rules.keys().cloned());
        ordered
            .into_iter()
            .filter_map(|entity| self.rules.get(&entity))
            .filter(|rule| rule.operators().is_disjoint(&self.kept))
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
        (self.leads_to(operator).into_iter())
            .filter(|entity| self.rule(entity).is_none())
            .filter_map(|entity| self.set_aside.get_key_value(entity))
            .collect()
    }

    /// Every rule that a form of `operator` leads to, of those read, one that
    /// takes no part among them.
    pub fn leads_to(&self, operator: &str) -> BTreeSet<&Entity> {
        let mut met = BTreeSet::new();
        let mut open: Vec<Place> = listed(operator).into_iter().chain(always()).collect();
        let mut seen: BTreeSet<Place> = open.iter().cloned().collect();
        while let Some(place) = open.pop() {
            for entity in self.found.get(&place).into_iter().flatten() {
                met.insert(entity);
                if let Some(rule) = self.rule(entity) {
                    let onward = onward(rule).into_iter();
                    open.extend(onward.filter(|place| seen.insert(place.clone())));
                }
            }
        }
        met
    }

    /// Notes what `entity`, holding `facts` under `dialog.rule/source`, is.
    fn judge(&mut self, entity: Entity, facts: Vec<(Fact, Standing)>) {
        let mut errors = Vec::new();
        for (fact, standing) in facts {
            // Bytes are what an earlier release stored a rule over facts as.
            if matches!(fact.is, Value::Bytes(_)) {
                continue;
            }
            match judge_syntax(&entity, &fact.is) {
                // A rule over facts takes no part in a compile.
                Err(RuleError::NotAboutSyntax) => {}
                // One value alone is what the entity names.
                Ok(rule) => {
                    let installed = Installed::Committed(standing);
                    self.installed.insert(entity.clone(), installed);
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
        if place.0 == operator_attr()
            && self.rule(entity).is_none()
            && !self.without.contains(entity)
        {
            self.set_aside
                .entry(entity.clone())
                .or_insert(RuleError::Absent);
        }
    }

    /// Reads the blocks all definitions lie in, where they are few
    /// ([`Select::read_few`]). One that fails is left to the read that needs
    /// it.
    async fn bring_bodies<Env>(&self, env: &Env)
    where
        Env: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        if let Some(at) = &self.at {
            let bodies = Selector::new()
                .the(source_attr())
                .of_starting_with(DEFINITION);
            let bodies = Select::from_view(at.as_view(), bodies);
            let _ = bodies.read_few(BODY_BLOCKS, env).await;
        }
    }

    /// The facts of each of `selectors`, asked together.
    async fn select<Env>(
        &self,
        selectors: impl IntoIterator<Item = Selector<Constrained>>,
        env: &Env,
    ) -> Result<Vec<Vec<(Fact, Standing)>>, DialogCorpusError>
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
        let Some(at) = &self.at else {
            return Ok(selectors.into_iter().map(|_| Vec::new()).collect());
        };
        try_join_all(selectors.into_iter().map(|selector| async move {
            let select = Select::from_view(at.as_view(), selector);
            let rows: Vec<FactView> = select.perform(env).await?.try_collect().await?;
            let mut facts = Vec::with_capacity(rows.len());
            for row in rows {
                match row.to_owned() {
                    Ok(fact) => facts.push((fact, Standing::new(row.standing()))),
                    Err(DialogCorpusError::CorruptEntry(reason)) => {
                        pass_over(row.key(), reason);
                    }
                    Err(error) => return Err(error),
                }
            }
            Ok(facts)
        }))
        .await
    }
}

/// Refuse a rule of `written`, which a commit writes to `at` as it withdraws
/// the rules `withdrawn`, that closes a cycle through an `unless` or a fold
/// with the rules there ([`RuleError::SyntaxCycle`]), or that cannot be used
/// beside them ([`RuleError::ReadsGathered`]): a peer's is set aside,
/// and the commit's own is refused where its author can act.
///
/// Gives those of `written` that `at` holds already. A rule is as old as the
/// claim that stores it, so the commit writes no claim of these: one written
/// again would become the newest, and be set aside for a rule it was older
/// than.
pub(crate) async fn refuse_joint<Env>(
    at: Source,
    written: Vec<SyntaxRule>,
    withdrawn: BTreeSet<Entity>,
    env: &Env,
) -> Result<Vec<Entity>, CommitError>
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
    let mut rules = SyntaxRules::of(Some(at));
    let own: BTreeSet<Entity> = (written.iter()).map(|rule| rule.entity().clone()).collect();
    // One the commit withdraws is not there after it.
    rules.read.extend(withdrawn);
    rules.lay(written, env).await?;
    // What a commit adds is the newest, so it is what is set aside.
    let refused = (rules.parted.keys())
        .find(|entity| own.contains(*entity))
        .and_then(|entity| rules.set_aside.get_key_value(entity))
        .map(|(entity, reason)| (entity.clone(), reason.clone()));
    match refused {
        Some((rule, reason)) => Err(CommitError::InvalidRule { rule, reason }),
        None => Ok((own.into_iter())
            .filter(|entity| rules.installed.contains_key(entity))
            .collect()),
    }
}
