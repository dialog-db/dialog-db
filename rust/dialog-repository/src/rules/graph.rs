//! Which relations the rules a layer holds lead from and to, by name:
//! what a commit writing rules is cleared by without the program being
//! analysed.
//!
//! A [`RuleGraph`] keeps, for each rule, the names it concludes and the
//! names it reads ([`RuleNames`]), and no body, value or plan. It is kept
//! under what names the rule facts it was read from ([`RulesAt`]), and
//! carried from one commit to the next by what the commit writes and
//! withdraws.
//!
//! A line's graph holds the part of its rules that commits have asked
//! about, and never says it holds all: it knows which names were looked
//! up in the line's rule indexes ([`RuleGraph::looked`]), and holds every
//! rule found under those. A commit looks up what its own rules lead from
//! and to, what the rules found lead to, and so on
//! (`QueryEnv::rules_around`), so the bodies it reads are those its rules
//! can reach, however many the line holds. Only a rule reading a relation
//! it does not name makes it read every rule, where one is reached.
//!
//! What it guarantees: where a cycle of rules runs through what a written
//! rule concludes, or through what a rule that waited for a relation a
//! written rule derives concludes, [`may_recur`] says so. It draws every
//! read by which the program analysis or an evaluation goes from a rule to
//! another, and may draw more: it counts rules that wait, that are set
//! aside, and that the commit asked about withdraws. So `false` clears a
//! commit of making, joining or changing any cycle, and `true` says only
//! that the program has to be looked at. Both hold of graphs that were
//! asked about the commit's rules first, as `rules_around` does.

use std::mem::take;
use std::sync::{Arc, LazyLock};

use dialog_common::Blake3Hash;
use dialog_corpus::{Cardinality, Change, Changes, Value};
use dialog_query::session::{ProgramAnalysis, RuleNames};
use dialog_query::{DeductiveRule, Entity};
use hashbrown::{HashMap, HashSet};

use super::error::{Hydrated, RuleError, stored};
use super::{Root, RuleCache, builtin_rules, derives_attr, reads_attr, source_attr};

/// Bodies a rule index lists, each under its rule's entity and judged so.
pub(crate) type Found = Vec<(Entity, Result<Hydrated, RuleError>)>;

/// The rule facts a graph is a function of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RulesAt {
    /// Those of the trees with this rules root
    /// ([`RuleCache::rules_root`](super::RuleCache::rules_root)).
    Line(Root),
    /// Those of a memory layer, by their hash.
    Memory(Blake3Hash),
    /// Those of a staged layer, by their hash. Apart from a memory layer
    /// of the same facts, where a body that is no stored rule may be one.
    Staged(Blake3Hash),
}

/// Names kept once each: rules built together share theirs.
#[derive(Default)]
struct Shared(HashSet<Arc<str>>);

impl Shared {
    fn name(&mut self, name: &str) -> Arc<str> {
        if let Some(name) = self.0.get(name) {
            return name.clone();
        }
        let name: Arc<str> = name.into();
        self.0.insert(name.clone());
        name
    }
}

/// What a stored rule body does to a graph.
pub(crate) enum RuleEdit {
    /// It is held, and is the deductive rule of these names.
    Written(Arc<RuleNames>),
    /// It is held, and does not read as a rule here.
    Unread,
    /// It was held, was a deductive rule, and is held no more.
    Withdrawn,
}

impl RuleEdit {
    /// What writing `rule` does.
    fn written(rule: &DeductiveRule, shared: &mut Shared) -> Self {
        let names = ProgramAnalysis::names(rule, &mut |name| shared.name(name));
        Self::Written(Arc::new(names))
    }

    /// What holding a body judged so does: nothing where it is no deductive
    /// rule on any release (an inductive rule, one stored under another's
    /// identity, or one concluding what no rule may).
    fn held(judged: Result<Hydrated, RuleError>, shared: &mut Shared) -> Option<Self> {
        match judged {
            Ok(Hydrated::Deductive(rule)) => Some(Self::written(&rule, shared)),
            Ok(Hydrated::Inductive(_))
            | Err(
                RuleError::Forged
                | RuleError::Reserved { .. }
                | RuleError::ChannelConclusion { .. }
                | RuleError::Placed { .. },
            ) => None,
            Err(_) => Some(Self::Unread),
        }
    }

    /// What `changes`, a settled batch, does to the rules of the line it
    /// lands on. `None` where the batch alone does not say: it withdraws a
    /// body that is no rule here, or writes one in the place of another.
    /// So too where it writes an index of a rule and not the rule.
    /// `own` is the graph of the rules it was asked to write.
    pub(crate) fn of(
        changes: &Changes,
        cache: &RuleCache,
        own: &RuleGraph,
    ) -> Option<Vec<(Entity, Self)>> {
        let source = source_attr();
        let indexes = [derives_attr(), reads_attr()];
        let mut edits = Vec::new();
        let mut indexed = HashSet::new();
        let mut shared = Shared::default();
        for (of, the, change) in changes.iter() {
            if *the != source {
                if indexes.contains(the) {
                    indexed.insert(of);
                }
                continue;
            }
            let Value::Bytes(bytes) = change.value() else {
                continue;
            };
            // One the commit was asked to write was judged a stored rule
            // before it was let in.
            let edit = match own.names(of) {
                Some(names) => Some(Self::Written(names.clone())),
                None => Self::held(stored(cache.judged(of, bytes)), &mut shared),
            };
            let edit = match (change, edit) {
                (_, Some(Self::Unread)) => return None,
                (Change::Assert(_, Cardinality::Many), edit) => edit,
                (Change::Assert(..), _) => return None,
                (Change::Retract(_), edit) => edit.map(|_| Self::Withdrawn),
            };
            indexed.remove(of);
            edits.push((of, edit));
        }
        // A batch lists the facts of an entity in any order.
        if indexed
            .iter()
            .any(|of| !edits.iter().any(|(rule, _)| rule == of))
        {
            return None;
        }
        let edits = edits.into_iter();
        Some(
            edits
                .filter_map(|(of, edit)| Some((of.clone(), edit?)))
                .collect(),
        )
    }
}

/// The deductive rules of one line or layer, or those of them found under
/// the names asked about, by the names they lead from and to.
#[derive(Clone, Debug, Default)]
pub(crate) struct RuleGraph {
    /// The rules as of some commit, shared by the graphs carried from it.
    base: Arc<Names>,
    /// The rules of `base` withdrawn since.
    withdrawn: HashSet<Entity>,
    /// The rules written since.
    written: Names,
    /// The bodies held that do not read as a rule here: what they lead
    /// from and to is not known.
    unread: HashSet<Entity>,
    /// The names asked about, as of some commit.
    asked: Arc<Asked>,
    /// Those asked about since.
    asking: Asked,
    /// Whether every rule there is is held, whatever name it is under.
    whole: bool,
}

/// How many edits a graph holds beside its base before they are folded
/// into a base of its own. Carrying a graph copies these alone.
const EDITS: usize = 32;

/// How many names looked up it holds beside its base, likewise.
const LOOKUPS: usize = 4 * EDITS;

/// An index of rules by name.
type Index = HashMap<Arc<str>, Vec<Entity>>;

/// Rules by the names they lead from and to.
#[derive(Clone, Debug, Default)]
struct Names {
    rules: HashMap<Entity, Arc<RuleNames>>,
    /// The rules that lead from each name.
    from: Index,
    /// The rules that lead to each name.
    to: Index,
    /// The rules needing each relation derived.
    needing: Index,
    /// The rules reading any relation at all.
    anything: Vec<Entity>,
}

/// Names asked about in a line's rule indexes.
#[derive(Clone, Debug, Default)]
struct Asked {
    /// The names whose rules were looked up: every rule concluding one is
    /// held.
    looked: HashSet<Arc<str>>,
    /// The relations whose waiting rules were looked up: every rule reading
    /// one and needing it is held.
    probed: HashSet<Arc<str>>,
}

impl Names {
    fn insert(&mut self, rule: Entity, names: Arc<RuleNames>) {
        if self.rules.contains_key(&rule) {
            return;
        }
        fn list<'n>(index: &mut Index, names: impl Iterator<Item = &'n Arc<str>>, rule: &Entity) {
            for name in names {
                let rules = index.entry(name.clone()).or_default();
                if rules.last() != Some(rule) {
                    rules.push(rule.clone());
                }
            }
        }
        list(&mut self.from, names.from(), &rule);
        list(&mut self.to, names.to(), &rule);
        list(&mut self.needing, names.needs.iter(), &rule);
        if names.anything {
            self.anything.push(rule.clone());
        }
        self.rules.insert(rule, names);
    }

    fn remove(&mut self, rule: &Entity) {
        let Some(names) = self.rules.remove(rule) else {
            return;
        };
        fn drop<'n>(index: &mut Index, names: impl Iterator<Item = &'n Arc<str>>, rule: &Entity) {
            for name in names {
                if let Some(rules) = index.get_mut(name) {
                    rules.retain(|known| known != rule);
                    if rules.is_empty() {
                        index.remove(name);
                    }
                }
            }
        }
        drop(&mut self.from, names.from(), rule);
        drop(&mut self.to, names.to(), rule);
        drop(&mut self.needing, names.needs.iter(), rule);
        self.anything.retain(|known| known != rule);
    }
}

impl RuleGraph {
    /// The graph of `rules`, which a commit writes.
    pub(crate) fn written(rules: &[DeductiveRule]) -> Self {
        let mut shared = Shared::default();
        let written = |rule: &DeductiveRule| (rule.this(), RuleEdit::written(rule, &mut shared));
        let own = Self::default().carried(rules.iter().map(written));
        Self { whole: true, ..own }
    }

    /// The names of `rule`, where it is held.
    fn names(&self, rule: &Entity) -> Option<&Arc<RuleNames>> {
        let written = self.written.rules.get(rule);
        written.or_else(|| {
            let held = self.base.rules.get(rule);
            held.filter(|_| !self.withdrawn.contains(rule))
        })
    }

    /// The graph of the bodies held, each under its rule's entity and
    /// judged so.
    pub(crate) fn of(
        bodies: impl IntoIterator<Item = (Entity, Result<Hydrated, RuleError>)>,
    ) -> Self {
        let mut shared = Shared::default();
        let held = Self::default().carried(bodies.into_iter().filter_map(|(rule, judged)| {
            let edit = RuleEdit::held(judged, &mut shared)?;
            Some((rule, edit))
        }));
        Self {
            whole: true,
            ..held
        }
    }

    /// Whether every rule concluding `name` is held.
    pub(crate) fn looked(&self, name: &str) -> bool {
        self.whole || self.asked.looked.contains(name) || self.asking.looked.contains(name)
    }

    /// Whether every rule reading `name` that waits for it is held.
    pub(crate) fn probed(&self, name: &str) -> bool {
        self.whole || self.asked.probed.contains(name) || self.asking.probed.contains(name)
    }

    /// Hold `found`, every rule the line's index lists as concluding
    /// `name`.
    pub(crate) fn look(&mut self, name: &Arc<str>, found: Found) {
        self.asking.looked.insert(name.clone());
        for (rule, judged) in found {
            self.find(rule, judged, |_| true);
        }
    }

    /// Hold those of `found`, every rule the line's index lists as reading
    /// `name`, that wait for it.
    pub(crate) fn probe(&mut self, name: &Arc<str>, found: Found) {
        self.asking.probed.insert(name.clone());
        for (rule, judged) in found {
            self.find(rule, judged, |names| names.needs.contains(name));
        }
    }

    /// Hold `rule`, found as `judged`, where `held` says so of its names.
    fn find(
        &mut self,
        rule: Entity,
        judged: Result<Hydrated, RuleError>,
        held: impl Fn(&RuleNames) -> bool,
    ) {
        if self.names(&rule).is_some() {
            return;
        }
        match RuleEdit::held(judged, &mut Shared::default()) {
            Some(RuleEdit::Written(names)) if held(&names) => {
                self.edit(rule, RuleEdit::Written(names))
            }
            Some(RuleEdit::Unread) => self.edit(rule, RuleEdit::Unread),
            _ => {}
        }
    }

    /// Whether every rule there is is held.
    pub(crate) fn is_whole(&self) -> bool {
        self.whole
    }

    /// Every name the rules held lead from and to.
    pub(crate) fn every(&self) -> impl Iterator<Item = &Arc<str>> {
        let rules = [&*self.base, &self.written]
            .into_iter()
            .flat_map(|names| names.rules.iter());
        rules
            .filter(|(rule, _)| self.held_here(rule))
            .flat_map(|(_, names)| names.from().chain(names.to()))
    }

    /// Every name the rules held conclude.
    pub(crate) fn concluded(&self) -> impl Iterator<Item = &Arc<str>> {
        let rules = [&*self.base, &self.written]
            .into_iter()
            .flat_map(|names| names.rules.iter());
        rules
            .filter(|(rule, _)| self.held_here(rule))
            .flat_map(|(_, names)| &names.concludes)
    }

    /// Whether some rule held reads a relation it does not name.
    pub(crate) fn reads_anything(&self) -> bool {
        let base = self.base.anything.iter();
        !self.written.anything.is_empty() || base.into_iter().any(|rule| self.held_here(rule))
    }

    /// Whether `rule` is not withdrawn.
    fn held_here(&self, rule: &Entity) -> bool {
        self.withdrawn.is_empty()
            || !self.withdrawn.contains(rule)
            || self.written.rules.contains_key(rule)
    }

    /// The rules held that conclude `name`, with what they lead to.
    pub(crate) fn concluding(&self, name: &str) -> impl Iterator<Item = (&Entity, &RuleNames)> {
        self.listed_rules(move |names| names.from.get(name))
            .filter(move |(_, names)| names.concludes.iter().any(|known| **known == *name))
    }

    /// The rules held that wait for `name`.
    pub(crate) fn awaiting(&self, name: &str) -> impl Iterator<Item = (&Entity, &RuleNames)> {
        self.listed_rules(move |names| names.needing.get(name))
    }

    /// This graph after a commit that did `edits`, asked to write the rules
    /// of `own`: that graph itself where it is all there is. `None` where it
    /// was not asked about a rule written, as by a commit that is not
    /// judged: what is held under the names it was asked about would not
    /// lead on to all it does.
    pub(crate) fn after(&self, edits: Vec<(Entity, RuleEdit)>, own: &Self) -> Option<Self> {
        let asked = |edit: &RuleEdit| match edit {
            RuleEdit::Written(names) => {
                names.from().chain(names.to()).all(|name| self.looked(name))
                    && (self.whole || !names.anything)
            }
            _ => true,
        };
        if !edits.iter().all(|(_, edit)| asked(edit)) {
            return None;
        }
        let none = self.base.rules.is_empty() && self.written.rules.is_empty();
        if none && self.unread.is_empty() {
            let rules = [&*own.base, &own.written]
                .into_iter()
                .flat_map(|names| names.rules.keys());
            let written: HashSet<&Entity> = edits
                .iter()
                .filter(|(_, edit)| matches!(edit, RuleEdit::Written(_)))
                .map(|(rule, _)| rule)
                .collect();
            if written.len() == edits.len() && written == rules.collect() {
                return Some(Self {
                    asked: self.asked.clone(),
                    asking: self.asking.clone(),
                    whole: self.whole,
                    ..own.clone()
                });
            }
        }
        Some(self.carried(edits))
    }

    /// This graph after a commit that did `edits`.
    fn carried(&self, edits: impl IntoIterator<Item = (Entity, RuleEdit)>) -> Self {
        let mut next = self.clone();
        for (rule, edit) in edits {
            next.edit(rule, edit);
        }
        next.fold();
        next
    }

    /// Do `edit` to `rule`.
    fn edit(&mut self, rule: Entity, edit: RuleEdit) {
        match edit {
            // A rule is named by what it is: one held already is the one
            // written.
            RuleEdit::Written(_) if self.base.rules.contains_key(&rule) => {
                self.withdrawn.remove(&rule);
            }
            RuleEdit::Written(names) => self.written.insert(rule, names),
            RuleEdit::Unread => {
                self.unread.insert(rule);
            }
            RuleEdit::Withdrawn => {
                self.written.remove(&rule);
                if self.base.rules.contains_key(&rule) {
                    self.withdrawn.insert(rule);
                }
            }
        }
    }

    /// Fold what is held beside the base into it, where that is more than a
    /// carried graph should copy.
    pub(crate) fn fold(&mut self) {
        if self.asking.looked.len() + self.asking.probed.len() > LOOKUPS {
            let asking = take(&mut self.asking);
            if self.asked.looked.is_empty() {
                self.asked = Arc::new(asking);
            } else {
                let asked = Arc::make_mut(&mut self.asked);
                asked.looked.extend(asking.looked);
                asked.probed.extend(asking.probed);
            }
        }
        if self.written.rules.len() + self.withdrawn.len() <= EDITS {
            return;
        }
        if self.base.rules.is_empty() {
            self.base = Arc::new(take(&mut self.written));
            return;
        }
        let base = Arc::make_mut(&mut self.base);
        for rule in self.withdrawn.drain() {
            base.remove(&rule);
        }
        for (rule, names) in take(&mut self.written).rules {
            base.insert(rule, names);
        }
    }

    /// The rules held, with their names, and the bodies that are none: what
    /// two graphs of the same rule facts agree on, however they were made.
    #[cfg(test)]
    pub(crate) fn held(&self) -> (HashMap<Entity, Arc<RuleNames>>, HashSet<Entity>) {
        let base = self.base.rules.iter();
        let rules = base
            .filter(|(rule, _)| !self.withdrawn.contains(*rule))
            .chain(&self.written.rules)
            .map(|(rule, names)| (rule.clone(), names.clone()))
            .collect();
        (rules, self.unread.clone())
    }

    /// The names looked up here, and those whose waiting rules were.
    /// `None` where every rule is held.
    #[cfg(test)]
    pub(crate) fn asked(&self) -> Option<(HashSet<Arc<str>>, HashSet<Arc<str>>)> {
        let every = |of: fn(&Asked) -> &HashSet<Arc<str>>| {
            let asking = of(&self.asking).iter();
            of(&self.asked).iter().chain(asking).cloned().collect()
        };
        (!self.whole).then(|| (every(|names| &names.looked), every(|names| &names.probed)))
    }

    /// The names of the rules `index` lists.
    fn listed<'g>(
        &'g self,
        index: impl Fn(&'g Names) -> Option<&'g Vec<Entity>>,
    ) -> impl Iterator<Item = &'g RuleNames> {
        self.listed_rules(index).map(|(_, names)| names)
    }

    /// The rules `index` lists, with their names.
    fn listed_rules<'g>(
        &'g self,
        index: impl Fn(&'g Names) -> Option<&'g Vec<Entity>>,
    ) -> impl Iterator<Item = (&'g Entity, &'g RuleNames)> {
        let of = |names: &'g Names| {
            index(names)
                .into_iter()
                .flatten()
                .filter_map(move |rule| Some((rule, &**names.rules.get(rule)?)))
        };
        of(&self.base)
            .filter(|(rule, _)| !self.withdrawn.contains(*rule))
            .chain(of(&self.written))
    }
}

/// The graph of the built-in rules, which every line has. It is only read,
/// so each rule is under its place among them and not its identity, which
/// takes hashing its body.
pub(crate) fn builtin() -> &'static RuleGraph {
    static GRAPH: LazyLock<RuleGraph> = LazyLock::new(|| {
        let mut shared = Shared::default();
        let rules = builtin_rules().iter().zip(0u8..);
        RuleGraph::default().carried(rules.map(|(rule, place)| {
            let place = Entity::from_node(&[place; 32]).expect("a node's entity is one");
            (place, RuleEdit::written(rule, &mut shared))
        }))
    });
    &GRAPH
}

/// Every rule a commit is asked about beside, and the rules it writes.
struct Program<'g>(Vec<&'g RuleGraph>);

impl<'g> Program<'g> {
    fn listed(
        &self,
        index: impl Fn(&'g Names) -> Option<&'g Vec<Entity>> + Copy,
    ) -> impl Iterator<Item = &'g RuleNames> {
        self.0.iter().flat_map(move |graph| graph.listed(index))
    }

    /// Whether a rule may lead to `name`.
    fn leads_to(&self, name: &str) -> bool {
        let names = self
            .0
            .iter()
            .flat_map(|graph| [&*graph.base, &graph.written]);
        names
            .into_iter()
            .any(|names| names.to.contains_key(name) || !names.anything.is_empty())
    }

    /// Leave the names `name` leads to in `to`, alone.
    fn ahead(&self, name: &'g str, to: &mut Vec<&'g str>) {
        to.clear();
        for rule in self.listed(|names| names.from.get(name)) {
            if rule.concludes.iter().any(|known| **known == *name) {
                to.extend(rule.reads.iter().map(|name| &**name));
                if rule.anything {
                    let every = |names: &'g Names| names.from.keys().map(|name| &**name);
                    for graph in &self.0 {
                        to.extend(every(&graph.base).chain(every(&graph.written)));
                    }
                }
            }
            let links = rule.links.iter().filter(|(from, _)| **from == *name);
            to.extend(links.map(|(_, to)| &**to));
        }
    }

    /// Leave the names that lead to `name` in `from`, alone.
    fn behind(&self, name: &'g str, from: &mut Vec<&'g str>) {
        from.clear();
        for rule in self.listed(|names| names.to.get(name)) {
            if rule.reads.iter().any(|known| **known == *name) {
                from.extend(rule.concludes.iter().map(|name| &**name));
            }
            let links = rule.links.iter().filter(|(_, to)| **to == *name);
            from.extend(links.map(|(from, _)| &**from));
        }
        for rule in self.listed(|names| Some(&names.anything)) {
            from.extend(rule.concludes.iter().map(|name| &**name));
        }
    }

    /// The names on a cycle through one of `starts`, or some that hold
    /// them: what is reached from `starts` or what reaches them, whichever
    /// is done first, so the walk is as long as the shorter of the two.
    fn around(&self, starts: &HashSet<&'g str>) -> HashSet<&'g str> {
        let mut ahead: (HashSet<&'g str>, Vec<&'g str>) =
            (starts.clone(), starts.iter().copied().collect());
        let mut behind = ahead.clone();
        let mut next = Vec::new();
        loop {
            let Some(name) = ahead.1.pop() else {
                return ahead.0;
            };
            self.ahead(name, &mut next);
            for to in next.drain(..) {
                if ahead.0.insert(to) {
                    ahead.1.push(to);
                }
            }
            let Some(name) = behind.1.pop() else {
                return behind.0;
            };
            self.behind(name, &mut next);
            for from in next.drain(..) {
                if behind.0.insert(from) {
                    behind.1.push(from);
                }
            }
        }
    }
}

/// Whether a commit writing the rules `own` holds beside those `held` may
/// make a cycle of rules, or write a rule into one: see the module. `true`
/// too where a body held does not read as a rule here, whose names are not
/// known.
pub(crate) fn may_recur(held: &[Arc<RuleGraph>], own: &RuleGraph) -> bool {
    if held.iter().any(|graph| !graph.unread.is_empty()) {
        return true;
    }
    let program = Program(
        held.iter()
            .map(|graph| &**graph)
            .chain([builtin(), own])
            .collect(),
    );
    let mut starts: HashSet<&str> = HashSet::new();
    let mut derived: Vec<&Arc<str>> = Vec::new();
    for names in [&*own.base, &own.written] {
        for rule in names.rules.values() {
            starts.extend(rule.from().map(|name| &**name));
            derived.extend(&rule.concludes);
        }
    }
    // A rule waiting for what one of these concludes may be in force once
    // it is written, and one waiting for what that one concludes.
    let mut met: HashSet<&str> = HashSet::new();
    while let Some(name) = derived.pop() {
        if !met.insert(name) {
            continue;
        }
        for waiting in program.listed(|names| names.needing.get(&**name)) {
            starts.extend(waiting.from().map(|name| &**name));
            derived.extend(&waiting.concludes);
        }
    }
    // Of the names around, those no other leads to and those that lead to
    // no other are on no cycle, and so on until each left is both.
    starts.retain(|name| program.leads_to(name));
    if starts.is_empty() {
        return false;
    }
    let around = program.around(&starts);
    let mut to: HashMap<&str, Vec<&str>> = HashMap::with_capacity(around.len());
    let mut from: HashMap<&str, Vec<&str>> = HashMap::with_capacity(around.len());
    let mut ahead = Vec::new();
    for name in &around {
        program.ahead(name, &mut ahead);
        for next in ahead.drain(..) {
            if around.contains(next) {
                to.entry(name).or_default().push(next);
                from.entry(next).or_default().push(name);
            }
        }
    }
    let mut left = around;
    for (these, others) in [(&to, &from), (&from, &to)] {
        let mut counts: HashMap<&str, usize> = these
            .iter()
            .map(|(name, next)| {
                (
                    *name,
                    next.iter().filter(|name| left.contains(*name)).count(),
                )
            })
            .collect();
        let mut ends: Vec<&str> = left
            .iter()
            .copied()
            .filter(|name| counts.get(name).is_none_or(|count| *count == 0))
            .collect();
        while let Some(end) = ends.pop() {
            left.remove(end);
            for name in others.get(end).into_iter().flatten() {
                if let Some(count) = counts.get_mut(name) {
                    *count -= 1;
                    if *count == 0 && left.contains(name) {
                        ends.push(name);
                    }
                }
            }
        }
    }
    starts.iter().any(|name| left.contains(name))
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use anyhow::{Context as _, Result};
    use dialog_query::rule::{DeduceDescriptor, DeductiveRuleDescriptor};
    use serde_json::{Value as Json, json};
    use std::slice::from_ref;

    fn var(name: &str) -> Json {
        json!({ "?": { "name": name } })
    }

    fn rule(json: Json) -> Result<DeductiveRule> {
        if json["deduce"].is_array() {
            let descriptor: DeduceDescriptor = serde_json::from_value(json)?;
            return Ok(descriptor.compile()?);
        }
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json)?;
        Ok(descriptor.compile()?)
    }

    /// `to` from a premise reading the concept `with`, its `value` copied.
    fn copy(to: &Json, value: &Json) -> Result<DeductiveRule> {
        rule(json!({
            "deduce": { "with": { "v": to } },
            "when": [{
                "assert": { "with": { "value": value } },
                "where": { "this": var("this"), "value": var("v") }
            }]
        }))
    }

    fn relation(the: &str) -> Json {
        json!({ "the": the, "as": "integer:", "cardinality": "many" })
    }

    fn may_recur(held: &[Arc<RuleGraph>], rules: &[DeductiveRule]) -> bool {
        super::may_recur(held, &RuleGraph::written(rules))
    }

    fn graph(rules: &[&DeductiveRule]) -> Arc<RuleGraph> {
        Arc::new(RuleGraph::default().carried(rules.iter().map(|rule| write(rule))))
    }

    fn write(rule: &DeductiveRule) -> (Entity, RuleEdit) {
        (rule.this(), RuleEdit::written(rule, &mut Shared::default()))
    }

    /// The premises a rule may read `k.d/c` by, each beside one binding `v`.
    fn reads() -> Vec<(&'static str, Json)> {
        let deduce = json!({ "with": { "v": relation("y/w") } });
        let when = |premise: Json| {
            json!([{
                "assert": { "with": { "value": relation("x/n") } },
                "where": { "this": var("this"), "value": var("v") }
            }, premise])
        };
        let concept = |field: Json| {
            json!({
                "assert": { "with": { "value": field } },
                "where": { "this": var("this"), "value": var("read") }
            })
        };
        let attribute = |the: Json, is: Json| {
            json!({
                "assert": { "the": the, "cardinality": "many" },
                "where": { "of": var("this"), "is": is }
            })
        };
        let named = json!({ "symbol:": "k.d/c" });
        let mut optional = attribute(named.clone(), var("read"));
        optional["assert"]["optional"] = json!(true);
        let mut keyed = attribute(
            json!({ "domain": "k.d", "keyed": "dictionary" }),
            var("read"),
        );
        keyed["where"]["key"] = var("key");
        let entry = json!({
            "assert": { "with": { "entry": {
                "the": { "domain": "k.d", "keyed": "dictionary" },
                "as": "integer:",
                "cardinality": "many"
            } } },
            "where": {
                "this": var("this"),
                "entry": { "the": var("key"), "is": var("read") }
            }
        });
        let conforms = json!({
            "the": "x/friend",
            "as": "entity:",
            "conforms": { "with": { "value": relation("k.d/c") } }
        });
        let unless = json!({
            "deduce": deduce,
            "when": [{
                "assert": { "with": { "value": relation("x/n") } },
                "where": { "this": var("this"), "value": var("v") }
            }],
            "unless": [attribute(named.clone(), json!({ "?": {} }))]
        });
        let mut fold = concept(relation("k.d/c"));
        fold["assert"]["with"]["value"]["pick"] = json!("max");
        let of = |premise: Json| json!({ "deduce": deduce, "when": when(premise) });
        vec![
            ("a concept", of(concept(relation("k.d/c")))),
            (
                "an optional field",
                // Read into the head: a rule keeps no optional read that
                // nothing uses.
                json!({
                    "deduce": { "with": {
                        "v": relation("y/w"),
                        "read": { "the": "y/r", "optional": true }
                    } },
                    "when": [{
                        "assert": { "with": {
                            "value": relation("x/n"),
                            "read": { "the": "k.d/c", "optional": true }
                        } },
                        "where": { "this": var("this"), "value": var("v"), "read": var("read") }
                    }]
                }),
            ),
            ("a conforming field", of(concept(conforms))),
            ("an attribute", of(attribute(named.clone(), var("read")))),
            ("an optional attribute", of(optional)),
            (
                "a map pattern",
                of(attribute(
                    named,
                    json!({ "match": { "map": [[{ "text:": "a" }, var("read")]] } }),
                )),
            ),
            ("any relation", of(attribute(var("the"), var("read")))),
            ("a collection", of(entry)),
            ("a collection by key", of(keyed)),
            ("absence", unless),
            ("a fold", of(fold)),
        ]
    }

    /// Every read a rule can make of a relation or an entry closes a cycle
    /// through the rule concluding it, from either end, and reads of
    /// nothing concluded close none.
    #[dialog_common::test]
    fn it_draws_every_read_that_can_close_a_cycle() -> Result<()> {
        let own = copy(&relation("k.d/c"), &relation("y/w"))?;
        let entry = rule(json!({
            "deduce": [{
                "attribute": {
                    "the": { "domain": "k.d", "keyed": "dictionary" },
                    "as": "integer:",
                    "cardinality": "many"
                },
                "of": var("this"),
                "key": { "text:": "c" },
                "is": var("v")
            }],
            "when": [{
                "assert": { "with": { "value": relation("y/w") } },
                "where": { "this": var("this"), "value": var("v") }
            }]
        }))?;
        let apart = copy(&relation("z/a"), &relation("y/w"))?;
        for (name, read) in reads() {
            let read = rule(read).with_context(|| name)?;
            // The entry under a name is read by a read of the name; a read
            // of the collection does not reach the relation's own rule.
            let through: &[&DeductiveRule] = match name {
                "a collection" | "a collection by key" => &[&entry],
                _ => &[&own, &entry],
            };
            for concluding in through {
                for (held, written) in [(*concluding, &read), (&read, *concluding)] {
                    assert!(may_recur(&[graph(&[held])], from_ref(written)), "{name}");
                }
                assert!(
                    may_recur(&[graph(&[])], &[(*concluding).clone(), read.clone()]),
                    "{name}: written together"
                );
            }
            // A read of any relation reads what the rule beside concludes.
            assert_eq!(
                may_recur(&[graph(&[&apart])], from_ref(&read)),
                name == "any relation",
                "{name}: beside a rule apart"
            );
        }
        Ok(())
    }

    /// A rule written puts in force one that waits for what it concludes,
    /// through another that waits as well, and a cycle through that one is
    /// asked about.
    #[dialog_common::test]
    fn it_follows_rules_that_wait() -> Result<()> {
        let needs = |rule: DeductiveRule, need: &str| rule.needing(vec![need.to_string()]);
        let turn = copy(&relation("x/v"), &relation("y/w"))?;
        let back = needs(copy(&relation("y/w"), &relation("x/v"))?, "q/e")?;
        let next = needs(copy(&relation("q/e"), &relation("x/n"))?, "q/d")?;
        let first = copy(&relation("q/d"), &relation("x/n"))?;
        let held = graph(&[&turn, &back, &next]);
        assert!(may_recur(&[held], from_ref(&first)));
        let held = graph(&[&turn, &next]);
        assert!(!may_recur(&[held], &[first]));
        Ok(())
    }

    /// A graph asked about some names is carried over a commit of rules it
    /// was asked about, and over no other: what it holds under a name would
    /// not lead on to all that name does.
    #[dialog_common::test]
    fn it_carries_a_graph_over_what_it_was_asked_about() -> Result<()> {
        let rule = copy(&relation("a/b"), &relation("a/c"))?;
        let own = RuleGraph::written(from_ref(&rule));
        let mut asked = RuleGraph::default();
        assert!(asked.after(vec![write(&rule)], &own).is_none());
        for name in own.every() {
            asked.look(name, Vec::new());
        }
        let next = asked
            .after(vec![write(&rule)], &own)
            .context("asked about every name")?;
        assert_eq!(next.held(), own.held());
        assert_eq!(next.asked(), asked.asked());
        let other = copy(&relation("a/c"), &relation("a/d"))?;
        let own = RuleGraph::written(from_ref(&other));
        assert!(next.after(vec![write(&other)], &own).is_none());
        Ok(())
    }

    /// A graph carried over any run of edits, folded or not, holds what one
    /// built of the rules left holds, and answers alike; the graph it was
    /// carried from is as it was.
    #[dialog_common::test]
    fn it_carries_a_graph_as_if_built() -> Result<()> {
        let chain: Vec<DeductiveRule> = (0..3 * EDITS)
            .map(|link| {
                copy(
                    &relation(&format!("c/r{}", link + 1)),
                    &relation(&format!("c/r{link}")),
                )
            })
            .collect::<Result<_>>()?;
        let closing = copy(&relation("c/r0"), &relation(&format!("c/r{}", 3 * EDITS)))?;
        let mut held: Vec<&DeductiveRule> = Vec::new();
        let mut carried = Arc::new(RuleGraph::default());
        for (step, rule) in chain.iter().enumerate() {
            let before = carried.held();
            let mut edits = vec![write(rule)];
            held.push(rule);
            // Every fifth commit withdraws a rule, and the one after
            // writes it again.
            let other = &chain[step / 2];
            if step % 5 == 3 {
                edits.push((other.this(), RuleEdit::Withdrawn));
                held.retain(|known| known.this() != other.this());
            } else if step % 5 == 4 {
                let again = &chain[(step - 1) / 2];
                edits.push(write(again));
                held.retain(|known| known.this() != again.this());
                held.push(again);
            }
            let next = Arc::new(carried.carried(edits));
            assert_eq!(
                carried.held(),
                before,
                "a graph is not changed by carrying it"
            );
            assert_eq!(next.held(), graph(&held).held(), "after {step}");
            let whole = held.len() == step + 1;
            let turn = copy(&relation("c/r0"), &relation(&format!("c/r{}", step + 1)))?;
            assert_eq!(may_recur(from_ref(&next), &[turn]), whole, "after {step}");
            carried = next;
        }
        assert!(may_recur(from_ref(&carried), from_ref(&closing)));
        // Two graphs that differ in one rule answer apart.
        let without = carried.carried([(chain[7].this(), RuleEdit::Withdrawn)]);
        assert!(!may_recur(&[Arc::new(without)], &[closing]));
        Ok(())
    }
}
