//! Per-concept rule management with adornment-keyed plan caching.
//!
//! Each `ConceptRules` owns the *deductive* rules for a single
//! concept entity and caches execution plans keyed by adornment
//! (binding pattern). This is the per-concept counterpart to the
//! registry-level indexing in `RuleRegistry`. Inductive rules
//! ([`InductiveRule`](crate::rule::InductiveRule)) participate in
//! transactions rather than queries and will be installed via a
//! separate path in the future.

use std::cmp::Ordering;
use std::iter;

use super::adornment::Adornment;
use super::dispatch::Guards;
use super::fixpoint::Continuation;
use super::plan_cache::PlanCache;
use crate::DeductiveRule;
use crate::Entity;
use crate::attribute::layer::HeadLayer;
use crate::attribute::{LayersRead, The};
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::corpus::CorpusRelation;
use crate::environment::Environment;
use crate::parameters::Parameters;
use crate::planner::Header;
use crate::planner::{Conjunction, Disjunction, Plan};
use crate::recall::Recall;
use crate::rule::deductive::Origin;
use crate::rule::deductive::together::{Source, SourceKey, Sources};
use crate::selection::{Match, Standing};
use crate::session::{ProgramAnalysis, Quarantine};
use crate::unmade::Maker;
use crate::{Term, Value};
use std::collections::{BTreeSet, HashMap};
use std::slice::from_ref;
use std::sync::{Arc, OnceLock, RwLock};

/// When a rule was installed, in the order the program analysis sets
/// rules aside: the newest rule of a cycle goes first, since the rules
/// before it evaluated without one.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Installed {
    /// Built into the engine, or installed with no record of when: the
    /// oldest.
    Builtin,
    /// The n-th rule an in-memory registry took.
    Registered(u64),
    /// Committed, at the standing of the commit it is installed since:
    /// one that writes it again while it is installed is not counted.
    Committed(Standing),
    /// Asserted but not yet committed: newer than every committed rule.
    Pending,
}

/// The rule a candidate comes from: when it was installed, and the entity it
/// is held under, which is the entity its facts are stored under (the last
/// of them for a head split from several rules).
/// It orders by the install and then by the entity, so two rules one commit
/// installed, as every rule `Branch::upgrade_rules` stores anew is, still
/// rank one over the other, alike on every replica.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RuleSource(Arc<(Installed, Entity)>);

impl RuleSource {
    /// The rule `rule`, installed at `installed`.
    pub fn new(installed: Installed, rule: Entity) -> Self {
        Self(Arc::new((installed, rule)))
    }

    /// When the rule was installed.
    pub fn installed(&self) -> &Installed {
        &self.0.0
    }

    /// The rule's entity.
    pub fn rule(&self) -> &Entity {
        &self.0.1
    }
}

/// How two candidates that stand equal rank by where they come from, before
/// the hash of their values is asked: what is stored over what a rule
/// gives, of two rules' the one installed later, and of two installed
/// together the one whose entity sorts later. A hash of the values says
/// nothing of what an author meant, and which rule came later does: a view
/// defined again is read as the later one draws it (#2149). The order is
/// total, so every replica that holds the same rules and facts elects alike
/// in whatever order it meets the candidates. Were it not, three candidates
/// could each lose to another: with a stored `S` and rules `r1` then `r2`,
/// the hash may put `r1` over `S` and `S` over `r2` while the rules' order
/// puts `r2` over `r1`, and the winner would be whichever was met last.
pub(crate) fn by_source(one: Option<&RuleSource>, other: Option<&RuleSource>) -> Ordering {
    match (one, other) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(one), Some(other)) => one.cmp(other),
    }
}

/// Where a candidate's source lies among the sources an election may meet
/// ([`Ranks`]): what is stored above every rule's, and of two rules' the
/// one [`by_source`] puts first above the other. Two candidates compare by
/// it as their sources do, and it takes no room a candidate did not have,
/// where a [`RuleSource`] in each would be a pointer more in every one a
/// read gathers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Rank(u16);

impl Rank {
    /// Of what is stored.
    pub(crate) const STORED: Rank = Rank(u16::MAX);
}

/// The sources an election may meet, each with its [`Rank`].
///
/// A rank counts down from the last source, so past 65,535 distinct
/// sources the earliest of them share the lowest rank, and two candidates
/// of those fall to the hash of their values as two of one source do. The
/// ranks are still one order, the same on every replica that holds the
/// same rules.
#[derive(Clone, Debug, Default)]
pub(crate) struct Ranks(Vec<RuleSource>);

impl Ranks {
    /// Those of `sources`, in any order and with repeats.
    pub(crate) fn of(sources: impl IntoIterator<Item = RuleSource>) -> Self {
        // Each source once: the rows of a read name few sources many
        // times over, and a list of every mention would be as long as the
        // rows.
        let mut distinct: Vec<RuleSource> = Vec::new();
        for source in sources {
            if distinct.last() != Some(&source) && !distinct.contains(&source) {
                distinct.push(source);
            }
        }
        distinct.sort();
        Ranks(distinct)
    }

    /// The rank of `source`, `None` for what is stored. A source that is
    /// not among these ranks with the last of them that does not come
    /// after it, and below them all where it comes before every one, so
    /// the order of ranks never contradicts the order of sources.
    pub(crate) fn rank(&self, source: Option<&RuleSource>) -> Rank {
        let Some(source) = source else {
            return Rank::STORED;
        };
        // How many of these do not come after `source`: one more than the
        // place of the source it ranks with.
        let upto = self.0.partition_point(|held| held <= source);
        let below = self.0.len() - upto;
        let top = usize::from(u16::MAX - 1);
        let rank = top.saturating_sub(below);
        match upto {
            0 => Rank(0),
            _ => Rank(u16::try_from(rank).unwrap_or(0)),
        }
    }
}

/// Whether a value two derivations give counts as from the source of `one`
/// and not of `other`, each with what it stands as: the newer derivation's,
/// and of two that stand equal the one that ranks first. It is what an
/// election between the two would keep, so joining derivations before an
/// election and electing among them apart come to the same source.
pub(crate) fn newer_source(
    one: (Option<&Standing>, Option<&RuleSource>),
    other: (Option<&Standing>, Option<&RuleSource>),
) -> bool {
    match one.0.cmp(&other.0) {
        Ordering::Greater => true,
        Ordering::Less => false,
        Ordering::Equal => by_source(one.1, other.1) == Ordering::Greater,
    }
}

/// [`newer_source`] of two whose sources are ranked.
pub(crate) fn newer_ranked(
    one: (Option<&Standing>, Rank),
    other: (Option<&Standing>, Rank),
) -> bool {
    one > other
}

/// All rules for a single concept, with adornment-keyed plan caching.
///
/// Inspired by magic set optimization: each distinct binding pattern
/// (adornment) produces a specialized execution plan that exploits
/// known bindings for cheaper execution.
#[derive(Debug, Clone)]
pub struct ConceptRules {
    implicit: DeductiveRule,
    /// Whether `implicit` is a selecting rule reading some attribute
    /// through its attribute concept, rather than the descriptor's own
    /// implicit scan whose plans the descriptor memoizes.
    selecting: bool,
    /// Shared by every clone: a rule set assembled once is handed to
    /// each query that reads it, and copied only where one installs into
    /// its own.
    installed: Arc<Vec<DeductiveRule>>,
    /// When each installed rule was installed, beside it: the earliest
    /// install of the rule wherever it was found.
    installs: Arc<Vec<Installed>>,
    /// Each installed rule as a [`RuleSource`], made on first ask and shared by
    /// every clone until a rule is installed or left out.
    sources: Arc<OnceLock<Vec<RuleSource>>>,
    /// The rank of each of those, beside it, made and dropped as they are.
    ranks: Arc<OnceLock<(Ranks, Vec<Rank>)>>,
    /// Beside each installed rule, the rules it was split
    /// from, as they are held; empty where it is the one held, and
    /// shorter than `installed` where that is so of every rule after.
    /// `None` where it is so of all, and shared by the clones of a bundle,
    /// which each read makes.
    held: Option<Arc<Vec<Vec<DeductiveRule>>>>,
    plans: Plans,
    /// The index of the planned rules by guard, made on first ask and
    /// shared by every clone (see [`Guards`]).
    guards: Arc<OnceLock<Option<Arc<Guards>>>>,
    /// Cross-query cache of planned per-rule [`Conjunction`]s, keyed by
    /// content-addressed `(rule, adornment)`. Shared from the owning
    /// branch so a re-assembled `ConceptRules` (the layered case) reuses
    /// plans the previous query computed. A standalone instance gets a
    /// private one via [`PlanCache::default`].
    plan_cache: PlanCache,
    /// Present when this concept participates in a dependency
    /// cycle: the program analysis the fixpoint evaluator needs to
    /// tell in-component premises from base ones. Attached by
    /// [`RuleRegistry::acquire`](crate::session::RuleRegistry) and
    /// read by `ConceptQuery::evaluate`.
    recursion: Option<Arc<ProgramAnalysis>>,
    /// A standing subscription's retained fixpoint, when one is
    /// polling this concept: evaluation continues the retained
    /// answer table (or rebuilds into it) instead of computing a
    /// throwaway fixpoint.
    continuation: Option<Continuation>,
    /// For a concept selecting derived attributes that one rule alone
    /// derives: that rule re-headed onto the concept, the exact
    /// evaluation while nothing is stored under those attributes.
    exact: Option<Arc<Exact>>,
}

/// The plans of a rule set, by adornment.
type Plans = Arc<RwLock<HashMap<Adornment, Arc<Disjunction>>>>;

/// The one rule that derives every derived attribute of a selecting
/// concept, re-headed onto it, with the attributes whose stores must be
/// empty for it to be the concept's whole answer.
#[derive(Debug, Clone)]
pub struct Exact {
    /// The covering rule, concluding the selecting concept.
    pub rule: DeductiveRule,
    /// The attributes the rule is the only source of.
    pub attributes: Vec<CorpusRelation>,
    /// The identities the rule is installed or held under, any of which
    /// the analysis may set aside ([`ConceptRules::without`]).
    pub source: Vec<Entity>,
}

/// The identities the rule `rule` is held under, sorted: those of `held`,
/// the rules it was split from, or its own where it is none's.
pub(crate) fn held_as(rule: &Entity, held: &[DeductiveRule]) -> Vec<Entity> {
    if held.is_empty() {
        return vec![rule.clone()];
    }
    let held: BTreeSet<Entity> = held.iter().map(DeductiveRule::this).collect();
    held.into_iter().collect()
}

impl ConceptRules {
    /// Create a new `ConceptRules` from a concept predicate, with a
    /// private (unshared) plan cache. The predicate is used to derive the
    /// default rule.
    pub fn new(descriptor: &ConceptDescriptor) -> Self {
        Self::with_plan_cache(descriptor, PlanCache::default())
    }

    /// The plan cache this bundle plans through, to share with another
    /// assembled for the same query.
    pub fn plan_cache(&self) -> &PlanCache {
        &self.plan_cache
    }

    /// Create a new `ConceptRules` sharing `plan_cache` with its owner.
    ///
    /// The repository assembles a fresh `ConceptRules` per query from its
    /// layers; passing the branch's cache here lets each assembly reuse
    /// plans the previous one computed (see [`PlanCache`]).
    pub fn with_plan_cache(descriptor: &ConceptDescriptor, plan_cache: PlanCache) -> Self {
        Self::with_implicit(descriptor.implicit_rule(), false, plan_cache)
    }

    /// Create a `ConceptRules` whose stored-facts branch is `implicit`
    /// rather than the descriptor's own implicit rule.
    ///
    /// A concept selecting a derived attribute reads it through the
    /// attribute concept over it, so its selecting rule differs from the
    /// implicit scan and must not share the descriptor's memoized
    /// implicit plan: `selecting` says so, and such a rule is planned
    /// through this instance's own per-adornment cache instead.
    pub fn with_implicit(implicit: DeductiveRule, selecting: bool, plan_cache: PlanCache) -> Self {
        Self {
            implicit,
            selecting,
            installed: Arc::default(),
            installs: Arc::default(),
            sources: Arc::default(),
            ranks: Arc::default(),
            held: None,
            plans: Plans::default(),
            guards: Arc::default(),
            plan_cache,
            recursion: None,
            continuation: None,
            exact: None,
        }
    }

    /// Attach the covering rule a selecting concept evaluates exactly by
    /// while nothing is stored under the attributes it derives.
    pub fn with_exact(mut self, exact: Exact) -> Self {
        self.exact = Some(Arc::new(exact));
        self
    }

    /// The covering rule, if one was attached.
    pub fn exact(&self) -> Option<&Exact> {
        self.exact.as_deref()
    }

    /// The plan of the body of `rule`, a reducing rule of this set, with
    /// the variables of `scope` bound: the grouping fields a query names
    /// a constant for. Through the shared plan cache, so a fold asked
    /// again plans nothing.
    ///
    /// The plan is kept as a plain rule's is, by the rule and by which
    /// operands of its conclusion `scope` binds: for that key a plan is
    /// always the rule's premises planned with exactly those operands
    /// bound. A scope binding a name that is no operand is no such key,
    /// and is planned as it is asked.
    pub(crate) fn plan_fold(&self, rule: &DeductiveRule, scope: &Environment) -> Conjunction {
        let operands = rule.conclusion().sorted_operands();
        let adornment = Adornment::binding(&operands, scope);
        if adornment.into_environment(&operands) != *scope {
            return self.planned(rule, scope);
        }
        self.plan_cache
            .get_or_plan(rule, adornment, || self.planned(rule, scope))
    }

    /// The covering rule's plan for the given binding pattern, through
    /// the shared plan cache.
    pub fn plan_exact(&self, terms: &Parameters, matched: &Match) -> Option<Disjunction> {
        let exact = self.exact.as_ref()?;
        let operands = self.implicit.conclusion().sorted_operands();
        let adornment = Adornment::derive(&operands, terms, matched);
        let scope = adornment.into_environment(&operands);
        let plan = self
            .plan_cache
            .get_or_plan(&exact.rule, adornment, || exact.rule.plan(&scope));
        let named = written_entities(terms);
        Some(Disjunction::Solo(
            plan.gathering_for(&named).unwrap_or(plan),
        ))
    }

    /// Attach the program analysis marking this concept recursive.
    /// Evaluation switches to the semi-naive fixpoint when present.
    pub fn with_recursion(mut self, analysis: Arc<ProgramAnalysis>) -> Self {
        self.recursion = Some(analysis);
        self
    }

    /// The program analysis attached when this concept participates
    /// in a dependency cycle; `None` for ordinary concepts.
    pub fn recursion(&self) -> Option<&Arc<ProgramAnalysis>> {
        self.recursion.as_ref()
    }

    /// These rules for a read no cycle of the program yields.
    pub(crate) fn without_recursion(mut self) -> Self {
        self.recursion = None;
        self
    }

    /// Attach a standing subscription's retained fixpoints. Only
    /// consulted when the concept is recursive.
    pub fn with_continuation(mut self, continuation: Continuation) -> Self {
        self.continuation = Some(continuation);
        self
    }

    /// The retained fixpoint attached by a polling subscription, if
    /// any.
    pub fn continuation(&self) -> Option<&Continuation> {
        self.continuation.as_ref()
    }

    /// Install a rule deriving this concept, once: a rule already
    /// installed under the same identity is not installed twice.
    pub fn install(&mut self, rule: DeductiveRule) {
        self.install_at(rule, Installed::Builtin);
    }

    /// [`install`](Self::install), recording when the rule was
    /// installed: the program analysis sets the newest rule of a cycle
    /// aside first. A rule installed again keeps its first install.
    pub fn install_at(&mut self, rule: DeductiveRule, installed: Installed) {
        self.install_held(rule, installed, &[]);
    }

    /// [`install_at`](Self::install_at) of a head `rule` of the rule
    /// `held` as stored: what a report on the head names
    /// ([`held_as`](Self::held_as)), since a head of a rule with several,
    /// or of one rewritten to read a keyed collection, has an identity no
    /// rule is stored under.
    pub fn install_head(
        &mut self,
        rule: DeductiveRule,
        installed: Installed,
        held: &DeductiveRule,
    ) {
        match rule.shares_analysis(held) {
            true => self.install_held(rule, installed, &[]),
            false => self.install_held(rule, installed, from_ref(held)),
        }
    }

    fn install_held(&mut self, rule: DeductiveRule, installed: Installed, held: &[DeductiveRule]) {
        // A caller binds the head by this concept's field names, and
        // a rule concluding the same attributes under other names is
        // re-headed onto them first. A rule whose fields do not pair
        // up is installed as it is, which is what happened before.
        let rule = match rule.respelled(self.implicit.conclusion()) {
            Ok(Some(respelled)) => respelled,
            _ => rule,
        };
        if let Some(position) = self.installed.iter().position(|known| known.same(&rule)) {
            // One held already and installed again is no newer for it.
            if installed < self.installs[position] {
                Arc::make_mut(&mut self.installs)[position] = installed;
                self.forget_sources();
            }
            // Two rules held may have one head: both are remembered, the
            // one that is its own head among them.
            if held.is_empty() && self.held().len() <= position {
                return;
            }
            let known = Self::held_at(&mut self.held, position);
            let own = match known.is_empty() != held.is_empty() {
                true => from_ref(&self.installed[position]),
                false => &[],
            };
            let mut grown = false;
            for held in own.iter().chain(held) {
                if !known.iter().any(|known| known.same(held)) {
                    known.push(held.clone());
                    grown = true;
                }
            }
            // A source names the rule by what it is held under.
            if grown {
                self.forget_sources();
            }
        } else {
            Arc::make_mut(&mut self.installed).push(rule);
            Arc::make_mut(&mut self.installs).push(installed);
            self.forget_sources();
            if !held.is_empty() {
                *Self::held_at(&mut self.held, self.installed.len() - 1) = held.to_vec();
            }
            self.forget();
        }
    }

    /// This bundle without the installed rules the program analysis
    /// quarantined: each closed a cycle through an absence test or an
    /// election, and evaluation leaves it out.
    pub fn without(mut self, quarantined: &[Quarantine]) -> Self {
        if quarantined.is_empty() {
            return self;
        }
        // A concept of several fields installs none of the rules deriving
        // them, so its covering rule is asked about by its source.
        if let Some(exact) = &self.exact
            && quarantined.iter().any(|aside| {
                let mut under = exact.source.iter();
                under.any(|rule| *rule == aside.rule || aside.held.contains(rule))
            })
        {
            self.exact = None;
        }
        let kept: Vec<bool> = self
            .installed
            .iter()
            .map(|rule| {
                rule.compiled_identity()
                    .is_none_or(|this| !quarantined.iter().any(|set_aside| set_aside.rule == this))
            })
            .collect();
        match kept.contains(&false) {
            true => self.keeping(&kept),
            false => self,
        }
    }

    /// This bundle with each rule reading together the facts of one entity that
    /// one source gives
    /// ([`reading_together`](DeductiveRule::reading_together)), where `source`
    /// gives the source of a fact, if there is one alone. For a concept on no cycle:
    /// the rules of a cycle are followed by the relation each premise reads.
    pub fn reading_together(
        mut self,
        source: &dyn Fn(&ConceptFieldDescriptor) -> Option<Source>,
    ) -> Self {
        let read = |rule: &DeductiveRule| {
            let mut sources: Sources = rule
                .beside()
                .into_iter()
                .map(|field| source(field).map(|source| source.key()))
                .collect();
            if sources.iter().flatten().count() < 2 {
                return None;
            }
            // Two rules may have one head, and what is made of each names the
            // rule it is a head of.
            let head_of = rule.origin().map(|origin| origin.rule.this());
            sources.push(head_of.map(SourceKey::Rule));
            sources.push(Some(SourceKey::Rule(rule.this())));
            (self.plan_cache).get_or_read_together(rule, sources, || rule.reading_together(source))
        };
        let exact = self.exact.as_ref().and_then(|exact| {
            Some(Exact {
                rule: read(&exact.rule)?,
                attributes: exact.attributes.clone(),
                source: exact.source.clone(),
            })
        });
        let rules: Vec<Option<DeductiveRule>> = self.installed.iter().map(read).collect();
        if let Some(exact) = exact {
            self.exact = Some(Arc::new(exact));
        }
        if rules.iter().all(Option::is_none) {
            return self;
        }
        for (at, rule) in rules.into_iter().enumerate() {
            let Some(rule) = rule else { continue };
            let before = self.installed[at].clone();
            // What is reported of it names the rule that is held.
            if rule.this() != before.this() {
                let held = Self::held_at(&mut self.held, at);
                if held.is_empty() {
                    held.push(before);
                }
            }
            Arc::make_mut(&mut self.installed)[at] = rule;
        }
        self.forget();
        self
    }

    /// Whether the concept is one relation read through the keyed collection
    /// it is an entry of, which rules conclude entries of.
    pub fn reads_an_entry(&self) -> bool {
        self.selecting && self.implicit.conclusion().attribute_field().is_some()
    }

    /// Whether a rule derives what the concept reads.
    pub(crate) fn derive(&self) -> bool {
        !self.installed().is_empty()
            || self.reads_an_entry()
            || self.recursion().is_some()
            || self.reducing().next().is_some()
            || self.exact().is_some()
    }

    /// Drop what was made of the installed rules, which changed: the
    /// plans and the index by guard. Each is replaced, not emptied, so a clone
    /// holding the rules as they were keeps what was made of those.
    fn forget(&mut self) {
        self.plans = Plans::default();
        self.guards = Arc::default();
    }

    /// The index of the planned rules by guard, or `None` where no guard
    /// is shared by enough of them (see [`Guards`]).
    pub(crate) fn guards(&self) -> Option<Arc<Guards>> {
        self.guards
            .get_or_init(|| {
                let planned = self
                    .installed
                    .iter()
                    .enumerate()
                    .filter(|(_, rule)| rule.reduce().is_empty());
                Guards::of(planned).map(Arc::new)
            })
            .clone()
    }

    /// The concept's own rule, which reads its fields from stored facts and
    /// from what rules derive for them.
    pub(crate) fn implicit(&self) -> &DeductiveRule {
        &self.implicit
    }

    /// Whether a [plan](Self::plan) holds the implicit rule's conjunction,
    /// first: it does unless the implicit rule folds.
    pub(crate) fn plans_implicit(&self) -> bool {
        self.implicit.reduce().is_empty()
    }

    /// The explicitly installed rules (does not include the implicit rule).
    pub fn installed(&self) -> &[DeductiveRule] {
        &self.installed
    }

    /// When each of [`installed`](Self::installed) was installed, in the
    /// same order.
    pub fn installs(&self) -> &[Installed] {
        &self.installs
    }

    /// Each of [`installed`](Self::installed) as the [`RuleSource`] of what it
    /// gives, in the same order.
    pub fn sources(&self) -> &[RuleSource] {
        self.sources.get_or_init(|| {
            let rules = self.installed.iter().zip(self.installs.iter());
            rules
                .enumerate()
                .map(|(at, (rule, installed))| {
                    let held = self.held().get(at).map_or(&[][..], Vec::as_slice);
                    let under = held_as(&rule.this(), held)
                        .pop()
                        .unwrap_or_else(|| rule.this());
                    RuleSource::new(installed.clone(), under)
                })
                .collect()
        })
    }

    /// The [`Rank`] of each of [`sources`](Self::sources), in the same
    /// order: how what the rule gives compares, where it stands equal, with
    /// what another rule of this bundle gives and with what is stored.
    pub(crate) fn ranks(&self) -> &[Rank] {
        &self.ranked_sources().1
    }

    /// The sources of this bundle's rules with their ranks, to rank a
    /// source by that is not at hand as a place among the rules.
    pub(crate) fn ranked(&self) -> &Ranks {
        &self.ranked_sources().0
    }

    fn ranked_sources(&self) -> &(Ranks, Vec<Rank>) {
        self.ranks.get_or_init(|| {
            let sources = self.sources();
            let ranks = Ranks::of(sources.iter().cloned());
            let each = sources.iter().map(|source| ranks.rank(Some(source)));
            let each = each.collect();
            (ranks, each)
        })
    }

    /// Drop the sources and ranks made of the rules as they were.
    fn forget_sources(&mut self) {
        self.sources = Arc::default();
        self.ranks = Arc::default();
    }

    /// The rules each of [`installed`](Self::installed) was split or
    /// rewritten from, as they are held, in the same order: empty for one
    /// that is the rule held, and left out where every rule after is too.
    pub fn held(&self) -> &[Vec<DeductiveRule>] {
        self.held.as_deref().map_or(&[], Vec::as_slice)
    }

    /// The place in `held` for the installed rule at `position`, made
    /// where there is none yet.
    fn held_at(
        held: &mut Option<Arc<Vec<Vec<DeductiveRule>>>>,
        position: usize,
    ) -> &mut Vec<DeductiveRule> {
        let held = Arc::make_mut(held.get_or_insert_default());
        if held.len() <= position {
            held.resize(position + 1, Vec::new());
        }
        &mut held[position]
    }

    /// The identities the installed rule `rule` is held under, sorted: its
    /// own, unless it is a head split from others.
    pub fn held_as(&self, rule: &Entity) -> Vec<Entity> {
        let position = self
            .installed
            .iter()
            .position(|installed| installed.compiled_identity().as_ref() == Some(rule));
        let held = position.and_then(|position| self.held().get(position));
        held_as(rule, held.map_or(&[], Vec::as_slice))
    }

    /// Every rule for this concept: the implicit rule (derived from
    /// the descriptor) followed by the installed ones. This is the
    /// rule set the program-level dependency analysis walks.
    pub fn rules(&self) -> impl Iterator<Item = &DeductiveRule> {
        iter::once(&self.implicit).chain(self.installed.iter())
    }

    /// The installed *reducing* rules — those carrying a `reduce`
    /// clause. They are excluded from [`plan`](Self::plan)'s
    /// disjunction: a fold reads the rule's whole body relation, so
    /// evaluation computes each reducing rule's folded rows once and
    /// joins caller bindings against them (the fixpoint-table shape),
    /// instead of piping caller bindings into the body.
    ///
    /// The selecting rule is one when a field that reads a derived
    /// relation declares a selective aggregator: it folds the field's
    /// claims with the aggregator.
    pub fn reducing(&self) -> impl Iterator<Item = &DeductiveRule> {
        iter::once(&self.implicit)
            .chain(self.installed.iter())
            .filter(|rule| !rule.reduce().is_empty())
    }

    /// This bundle for a read in `layers`, without the rules that conclude
    /// in none of them: the concept's own rule alone where none does.
    pub(crate) fn concluding_in(self, layers: &LayersRead) -> Self {
        let found = |rule: &DeductiveRule| layers.may_find(&HeadLayer::of(rule));
        if self.installed.iter().all(found) {
            return self;
        }
        let kept: Vec<bool> = self.installed.iter().map(found).collect();
        match kept.contains(&true) {
            true => self.keeping(&kept),
            false => self.stored_alone(),
        }
    }

    /// These rules, of the installed ones those `keep` holds for alone.
    pub(crate) fn only(self, keep: impl Fn(&DeductiveRule) -> bool) -> Self {
        let kept: Vec<bool> = self.installed.iter().map(keep).collect();
        match kept.contains(&false) {
            true => self.keeping(&kept),
            false => self,
        }
    }

    /// The concept's own rule alone, for a read of stored facts.
    pub(crate) fn stored_alone(&self) -> Self {
        Self::with_implicit(
            self.implicit.clone(),
            self.selecting,
            self.plan_cache.clone(),
        )
    }

    /// This bundle with the installed rules `kept` says, one verdict each,
    /// and no covering rule, which may be one that is left out.
    fn keeping(mut self, kept: &[bool]) -> Self {
        fn retain<T>(list: &mut Vec<T>, kept: &[bool]) {
            let mut kept = kept.iter();
            list.retain(|_| *kept.next().expect("one verdict per rule"));
        }
        retain(Arc::make_mut(&mut self.installed), kept);
        retain(Arc::make_mut(&mut self.installs), kept);
        self.forget_sources();
        if let Some(held) = &mut self.held {
            retain(Arc::make_mut(held), kept);
        }
        self.forget();
        self.exact = None;
        self
    }

    /// Install every rule from `other` into this `ConceptRules`.
    ///
    /// Used when combining two rule sources (e.g. a primary registry and an
    /// overlay) so all installed rules contribute to planning. The implicit
    /// rule is the same in both (it is derived from the concept descriptor)
    /// so only the `installed` set is merged.
    pub fn extend(&mut self, other: &ConceptRules) {
        for (at, (rule, installed)) in other
            .installed
            .iter()
            .zip(other.installs.iter())
            .enumerate()
        {
            let held = other.held().get(at).map_or(&[][..], Vec::as_slice);
            self.install_held(rule.clone(), installed.clone(), held);
        }
    }

    /// Get or compute a cached plan for the given binding pattern.
    ///
    /// Each rule is planned through the shared, branch-owned
    /// [`PlanCache`], keyed by `(rule identity,
    /// adornment)`. Planning a rule is a pure function of its body and
    /// the adornment, so this memoizes across *every* query that uses
    /// the rule — including ones that re-assembled this concept's rule
    /// set from scratch (the layered-resolution case, where a
    /// per-instance cache would never be reused). The per-instance
    /// `plans` map below keys the assembled [`Disjunction`] by
    /// adornment, so a repeated identical call on the *same*
    /// `ConceptRules` skips even the (cheap) re-assembly.
    pub fn plan(&self, terms: &Parameters, matched: &Match) -> Arc<Disjunction> {
        asking(self.plan_within(terms, matched, None), terms)
    }

    /// [`plan`](Self::plan), for a call that narrows the fields in `ranged`
    /// by a range. Which fields those are is part of the key of the plan;
    /// the bounds of the call are not, and the caller states them on the
    /// plan with [`Disjunction::bounded`].
    pub fn plan_ranged(
        &self,
        terms: &Parameters,
        matched: &Match,
        ranged: &Environment,
    ) -> Arc<Disjunction> {
        asking(self.plan_within(terms, matched, Some(ranged)), terms)
    }

    /// [`plan`](Self::plan) with the fields in `ranged` narrowed, or none
    /// when it is `None`: a call with no range builds no set of them.
    fn plan_within(
        &self,
        terms: &Parameters,
        matched: &Match,
        ranged: Option<&Environment>,
    ) -> Arc<Disjunction> {
        let operands = self.implicit.conclusion().sorted_operands();
        let derived = Adornment::derive(&operands, terms, matched);
        let adornment = match ranged {
            Some(ranged) => derived.ranged(&operands, ranged),
            None => derived,
        };
        if let Some(plan) = self.plans.read().unwrap().get(&adornment) {
            return plan.clone();
        }

        let scope = adornment.into_environment(&operands);
        let plan_implicit = || match ranged {
            Some(ranged) => self.implicit.plan_ranged(&scope, ranged),
            None => self.implicit.plan(&scope),
        };
        // The implicit rule has no content-addressed identity to key the
        // shared cache by, so its plans are kept on its concept's
        // descriptor, which every query shares. Installed rules -- with
        // concept/formula bodies and a `this()` -- are cached by
        // `(rule, adornment)`. Planning is most of what a warm query over
        // a small branch costs, so neither is planned twice. Reducing
        // rules never join the disjunction: their folded rows are
        // computed separately (see [`Self::reducing`]).
        let implicit = if self.selecting {
            plan_implicit()
        } else {
            self.implicit
                .conclusion()
                .implicit_plan(adornment, plan_implicit)
        };
        // A selecting rule that folds an aggregating field is computed with
        // the reducing rules, so it does not join the disjunction either.
        let implicit = self.implicit.reduce().is_empty().then_some(implicit);
        let plan: Disjunction = implicit
            .into_iter()
            .chain(
                self.installed
                    .iter()
                    .filter(|rule| rule.reduce().is_empty())
                    .map(|rule| match rule.origin() {
                        Some(origin) if origin.shares_body() => self.recall(rule, origin, &scope),
                        _ => self
                            .plan_cache
                            .get_or_plan(rule, adornment, || self.planned(rule, &scope)),
                    }),
            )
            .collect();

        let fork = Arc::new(plan);
        self.plans.write().unwrap().insert(adornment, fork.clone());
        fork
    }

    /// The [plan](Self::plan) of the implicit rule and of the planned
    /// rules at `admitted` alone, ascending places among
    /// the rules that reduce nothing, that `guards`, this rule set's index,
    /// gave: what a read evaluates for an entity whose guard attributes
    /// admit only those rules (see [`Guards`]). Each conjunction is the
    /// one the whole plan holds for its rule, so the read evaluates the
    /// admitted rules as the whole plan would. With each, its
    /// rule's place, `None` for the implicit rule's.
    ///
    /// Made for each entity and not kept: it costs a lookup of each
    /// admitted rule's plan, and the entities of one read seldom admit
    /// the same rules.
    pub(crate) fn plan_admitted(
        &self,
        terms: &Parameters,
        matched: &Match,
        guards: &Guards,
        admitted: &[usize],
    ) -> Vec<(Option<usize>, Conjunction)> {
        let operands = self.implicit.conclusion().sorted_operands();
        let adornment = Adornment::derive(&operands, terms, matched);
        let scope = adornment.into_environment(&operands);
        let implicit = self.implicit.reduce().is_empty().then(|| {
            let plan = || self.implicit.plan(&scope);
            let planned = if self.selecting {
                plan()
            } else {
                self.implicit.conclusion().implicit_plan(adornment, plan)
            };
            (None, planned)
        });
        let named = written_entities(terms);
        let rules = admitted.iter().filter_map(|place| {
            let rule = self.installed.get(guards.installed_at(*place)?)?;
            let plan = match rule.origin() {
                Some(origin) if origin.shares_body() => self.recall(rule, origin, &scope),
                _ => self
                    .plan_cache
                    .get_or_plan(rule, adornment, || self.planned(rule, &scope)),
            };
            let plan = plan.gathering_for(&named).unwrap_or(plan);
            Some((Some(*place), plan))
        });
        implicit.into_iter().chain(rules).collect()
    }
}

/// The entities `terms` write out, each with the operand it is given for: the
/// same one for every row the read is made for.
fn written_entities(terms: &Parameters) -> Vec<(&str, &Value)> {
    let written = terms.iter().filter_map(|(operand, term)| match term {
        Term::Constant(value @ Value::Entity(_)) => Some((operand.as_str(), value)),
        _ => None,
    });
    written.collect()
}

/// `plan` asking what it gathers for the entities `terms` write out alone
/// ([`Conjunction::gathering_for`]). The plan is kept for whichever those are,
/// so they are put into a copy of it.
fn asking(plan: Arc<Disjunction>, terms: &Parameters) -> Arc<Disjunction> {
    let named = written_entities(terms);
    if named.is_empty() {
        return plan;
    }
    plan.gathering_for(&named).map_or(plan, Arc::new)
}

impl ConceptRules {
    /// The plan of the rule `rule` of these in `scope`, made by the rules
    /// it is held as.
    fn planned(&self, rule: &DeductiveRule, scope: &Environment) -> Conjunction {
        rule.plan(scope).made_by(|| self.maker(rule))
    }

    /// Whose the premises of `rule`, one of these, are: the rules it is
    /// held as ([`held_as`](Self::held_as)).
    pub(crate) fn maker(&self, rule: &DeductiveRule) -> Maker {
        match rule.compiled_identity() {
            Some(identity) => {
                Maker::held_as(self.held_as(&identity), rule.analysis()).about("this")
            }
            None => rule.maker(),
        }
    }

    /// The plan for a head split from `origin`: one [`Recall`] step over
    /// the source rule's body, planned with `this` bound iff `scope`
    /// binds it and cached by the source rule, so every head of the
    /// source shares the plan as well as the rows.
    fn recall(&self, head: &DeductiveRule, origin: &Origin, scope: &Environment) -> Conjunction {
        // The source body is planned with the head's entity bound when the
        // scope binds it and the entity is a variable of the body: `this`
        // for a concept's head, any of its variables for a head of writes.
        // A constant entity is matched against each row of the free run.
        let entity = origin.entity.name();
        let bound = scope.contains("this") && entity.is_some();
        let source = &origin.rule;
        let mut source_scope = Environment::new();
        if bound && let Some(entity) = entity {
            source_scope.add(entity);
        }
        let adornment = match source.writes().filter(|_| !source.is_shaped()) {
            Some(writes) => {
                let operands: Vec<String> = writes
                    .assert
                    .iter()
                    .filter_map(|write| write.of.name().map(String::from))
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                Adornment::binding(&operands, &source_scope)
            }
            None => Adornment::binding(&source.conclusion().sorted_operands(), &source_scope),
        };
        let body = self
            .plan_cache
            .get_or_plan(source, adornment, || source.plan(&source_scope));
        let cost = body.cost;
        let mut binds = Environment::new();
        if !scope.contains("this") {
            binds.add("this");
        }
        binds.add(ConceptDescriptor::VALUE);
        if origin.key.is_some() {
            binds.add(The::key_operand(ConceptDescriptor::VALUE));
        }
        let header = Header {
            cost,
            binds: binds.clone(),
            env: scope.clone(),
            ranges: None,
            narrowing: None,
            maker: None,
        };
        let recall = Recall {
            rule: source.memo_key(),
            body: Arc::new(body),
            bound,
            entity: origin.entity.clone(),
            value: origin.value.clone(),
            key: origin.key.clone(),
            attribute: head.conclusion().clone(),
            layer: head.write_layer().cloned().map(Box::new),
        };
        Conjunction {
            steps: vec![Plan::Recall(header, recall)],
            cost,
            binds,
            env: scope.clone(),
            checks: None,
            conclusions: None,
            repeats: false,
            others: None,
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::query::AttributeQuery;
    use crate::attribute::{AttributeDescriptor, Cardinality, Type};
    use crate::the;

    /// The order of sources is total: every pair ranks one way or is the
    /// same source, each way round agrees, and it is the order a sort gives,
    /// so no three can each lose to another. What is stored is over every
    /// rule, a rule installed later over one before, and of two installed
    /// together the one whose entity sorts later.
    #[dialog_common::test]
    fn it_ranks_sources_in_one_order() {
        let rule = |installed: Installed, name: &str| {
            Some(RuleSource::new(installed, name.parse().expect("an entity")))
        };
        // From the last to the first.
        let ranked = [
            rule(Installed::Builtin, "rule:b"),
            rule(Installed::Registered(1), "rule:a"),
            rule(Installed::Registered(1), "rule:b"),
            rule(Installed::Registered(2), "rule:a"),
            rule(Installed::Pending, "rule:a"),
            None,
        ];
        for (at, one) in ranked.iter().enumerate() {
            for (to, other) in ranked.iter().enumerate() {
                let found = by_source(one.as_ref(), other.as_ref());
                assert_eq!(found, at.cmp(&to), "{one:?} against {other:?}");
                let back = by_source(other.as_ref(), one.as_ref());
                assert_eq!(back, found.reverse(), "{other:?} against {one:?}");
            }
        }
    }

    /// A rank fits beside the flags and the layer a candidate of a read
    /// already holds, in the one word they take: a candidate is no larger
    /// for saying where it comes from, and a read that gathers thousands
    /// of them allocates what it did.
    #[dialog_common::test]
    fn it_ranks_in_the_room_a_candidate_has() {
        type Small = (bool, Option<dialog_corpus::LayerId>, bool, Rank);
        assert!(size_of::<Small>() <= size_of::<u64>());
    }

    /// The ranks of sources order as the sources do, what is stored
    /// included, whatever order and however often the sources were given.
    /// One that is not among them never ranks against the order of
    /// sources: it ranks with the last that does not come after it.
    #[dialog_common::test]
    fn it_ranks_as_the_sources_order() {
        let rule = |installed: Installed, name: &str| {
            Some(RuleSource::new(installed, name.parse().expect("an entity")))
        };
        let ranked = [
            rule(Installed::Builtin, "rule:b"),
            rule(Installed::Registered(1), "rule:a"),
            rule(Installed::Registered(1), "rule:b"),
            rule(Installed::Registered(2), "rule:a"),
            rule(Installed::Pending, "rule:a"),
            None,
        ];
        let given = ranked.iter().rev().chain(ranked.iter()).flatten().cloned();
        let ranks = Ranks::of(given);
        for one in &ranked {
            for other in &ranked {
                assert_eq!(
                    ranks.rank(one.as_ref()).cmp(&ranks.rank(other.as_ref())),
                    by_source(one.as_ref(), other.as_ref()),
                    "{one:?} against {other:?}"
                );
            }
        }
        assert_eq!(ranks.rank(None), Rank::STORED);

        // Without the second and the fourth, each ranks with the one before
        // it, and never over one that comes after it.
        let fewer = [&ranked[0], &ranked[2], &ranked[4]];
        let ranks = Ranks::of(fewer.iter().copied().flatten().cloned());
        for one in &ranked {
            for other in &ranked {
                let by_rank = ranks.rank(one.as_ref()).cmp(&ranks.rank(other.as_ref()));
                let by_order = by_source(one.as_ref(), other.as_ref());
                assert!(
                    by_rank == by_order || by_rank == Ordering::Equal,
                    "{one:?} against {other:?}"
                );
            }
        }
        assert_eq!(
            ranks.rank(ranked[1].as_ref()),
            ranks.rank(ranked[0].as_ref())
        );
        assert_eq!(
            ranks.rank(ranked[3].as_ref()),
            ranks.rank(ranked[2].as_ref())
        );

        // More sources than there are ranks: the earliest share the lowest,
        // the latest still rank apart, and none ranks as what is stored.
        let many: Vec<RuleSource> = (0..70_000u64)
            .map(|nth| {
                RuleSource::new(
                    Installed::Registered(nth),
                    "rule:a".parse().expect("an entity"),
                )
            })
            .collect();
        let ranks = Ranks::of(many.iter().cloned());
        let rank = |nth: usize| ranks.rank(Some(&many[nth]));
        assert_eq!(rank(0), rank(1));
        assert!(rank(69_998) < rank(69_999));
        assert!(rank(10_000) < rank(69_000));
        assert!(rank(69_999) < Rank::STORED);
        for pair in many.windows(2) {
            assert!(ranks.rank(Some(&pair[0])) <= ranks.rank(Some(&pair[1])));
        }
    }

    fn person_concept() -> ConceptDescriptor {
        ConceptDescriptor::try_from([(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "person name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap()
    }

    fn aged_person_concept() -> ConceptDescriptor {
        ConceptDescriptor::try_from([
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "person age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "person name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
        ])
        .unwrap()
    }

    fn alt_rule(descriptor: &ConceptDescriptor) -> DeductiveRule {
        // Distinct rule body so install does not dedup against the implicit.
        DeductiveRule::new(
            descriptor.clone(),
            vec![
                AttributeQuery::new(
                    Term::from(the!("person/name")),
                    Term::var("this"),
                    Term::var("name"),
                    Term::blank(),
                    None,
                )
                .into(),
            ],
        )
        .expect("alt rule compiles")
    }

    #[dialog_common::test]
    fn it_returns_empty_installed_list_for_fresh_concept_rules() {
        let rules = ConceptRules::new(&person_concept());
        assert!(rules.installed().is_empty());
    }

    #[dialog_common::test]
    fn it_lists_registered_rules_in_install_order() {
        let descriptor = person_concept();
        let mut rules = ConceptRules::new(&descriptor);
        let a = alt_rule(&descriptor);
        rules.install(a.clone());
        assert_eq!(rules.installed(), &[a]);
    }

    #[dialog_common::test]
    fn it_merges_installed_rules_from_another_registry() {
        let descriptor = person_concept();
        let mut a = ConceptRules::new(&descriptor);
        let mut b = ConceptRules::new(&descriptor);

        let rule = alt_rule(&descriptor);
        b.install(rule.clone());
        a.extend(&b);

        assert_eq!(a.installed().len(), 1);
        assert_eq!(a.installed()[0], rule);
    }

    #[dialog_common::test]
    fn it_dedups_extended_rules_against_existing_installed() {
        let descriptor = person_concept();
        let rule = alt_rule(&descriptor);
        let mut a = ConceptRules::new(&descriptor);
        a.install(rule.clone());
        let mut b = ConceptRules::new(&descriptor);
        b.install(rule.clone());
        a.extend(&b);
        assert_eq!(
            a.installed().len(),
            1,
            "duplicate rule must not be added twice"
        );
    }

    #[dialog_common::test]
    fn it_invalidates_plan_cache_when_extend_adds_rules() {
        let descriptor = person_concept();
        let mut rules = ConceptRules::new(&descriptor);

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("e"));
        terms.insert("name".into(), Term::var("n"));

        let candidate = Match::new();
        let plan_before = rules.plan(&terms, &candidate);

        let mut other = ConceptRules::new(&descriptor);
        other.install(alt_rule(&descriptor));
        rules.extend(&other);

        let plan_after = rules.plan(&terms, &candidate);
        assert!(
            !Arc::ptr_eq(&plan_before, &plan_after),
            "extend that adds a new rule must invalidate the plan cache"
        );
    }

    #[dialog_common::test]
    fn it_keeps_plan_cache_when_extend_adds_nothing() {
        let descriptor = person_concept();
        let rules = ConceptRules::new(&descriptor);

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("e"));
        terms.insert("name".into(), Term::var("n"));

        let candidate = Match::new();
        let plan_before = rules.plan(&terms, &candidate);

        // Extend with an empty other: no new installed rules, cache preserved.
        let empty = ConceptRules::new(&descriptor);
        let mut rules_clone = rules.clone();
        rules_clone.extend(&empty);

        // The clone shares the plan cache Arc with the original; planning the
        // same adornment hits the cache.
        let plan_after = rules_clone.plan(&terms, &candidate);
        assert!(
            Arc::ptr_eq(&plan_before, &plan_after),
            "no-op extend must not clear cached plans"
        );
    }

    /// Soundness probe for a GLOBAL per-(rule, adornment) plan cache:
    /// does `DeductiveRule::plan` depend only on the binding *pattern*
    /// (the adornment), or also on the caller's variable *names*?
    ///
    /// `Adornment::into_environment` names the concept's bound fields,
    /// never the caller's variables, so the two `Conjunction`s below
    /// must be equal and `(rule, adornment)` is a sound cache key.
    #[dialog_common::test]
    fn it_plans_independently_of_caller_variable_names() {
        let descriptor = person_concept();
        let rule = alt_rule(&descriptor);

        // Two term maps: same slots bound (this, name both variables →
        // both "free" in an empty match → same adornment), but different
        // caller variable names.
        let mut terms_a = Parameters::new();
        terms_a.insert("this".into(), Term::var("e1"));
        terms_a.insert("name".into(), Term::var("n1"));

        let mut terms_b = Parameters::new();
        terms_b.insert("this".into(), Term::var("e2"));
        terms_b.insert("name".into(), Term::var("n2"));

        let operands = descriptor.sorted_operands();
        let matched = Match::new();
        let adorn_a = Adornment::derive(&operands, &terms_a, &matched);
        let adorn_b = Adornment::derive(&operands, &terms_b, &matched);
        assert_eq!(adorn_a, adorn_b, "same binding pattern ⇒ same adornment");

        let plan_a = rule.plan(&adorn_a.into_environment(&operands));
        let plan_b = rule.plan(&adorn_b.into_environment(&operands));

        assert_eq!(
            plan_a, plan_b,
            "rule plan must depend only on the adornment, not caller var names — \
             else (rule, adornment) is an unsound global cache key"
        );

        // Now bind `name` (cardinality-one) in one and not the other:
        // different adornment ⇒ plans may legitimately differ. This just
        // confirms the adornment actually distinguishes binding patterns.
        let mut bound = Match::new();
        bound
            .bind(&Term::var("n1"), Value::from("x".to_string()))
            .unwrap();
        let adorn_bound = Adornment::derive(&operands, &terms_a, &bound);
        assert_ne!(
            adorn_a, adorn_bound,
            "binding a slot must change the adornment"
        );
    }

    /// A plan is chosen by which of the concept's fields are bound, so two
    /// calls binding different fields must not share one. Numbering the
    /// fields by the call's own terms made `{name, this}` with `this`
    /// bound and `{age, name, this}` with `name` bound the same pattern,
    /// and the second call ran the plan made for the first.
    #[dialog_common::test]
    fn it_plans_calls_binding_different_fields_apart() {
        let descriptor = aged_person_concept();
        let rules = ConceptRules::new(&descriptor);

        let mut by_entity = Parameters::new();
        by_entity.insert("this".into(), Term::var("e"));
        by_entity.insert("name".into(), Term::var("n"));
        let mut entity_bound = Match::new();
        entity_bound
            .bind(
                &Term::var("e"),
                Value::from("person:alice".parse::<crate::Entity>().unwrap()),
            )
            .unwrap();

        let mut by_name = Parameters::new();
        by_name.insert("this".into(), Term::var("e"));
        by_name.insert("name".into(), Term::var("n"));
        by_name.insert("age".into(), Term::var("a"));
        let mut name_bound = Match::new();
        name_bound
            .bind(&Term::var("n"), Value::from("Alice".to_string()))
            .unwrap();

        let entity_plan = rules.plan(&by_entity, &entity_bound);
        let name_plan = rules.plan(&by_name, &name_bound);
        assert!(
            !Arc::ptr_eq(&entity_plan, &name_plan),
            "a call binding `name` must not reuse the plan for one binding `this`"
        );
    }
}
