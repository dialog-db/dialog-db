//! Which relations the rules a layer holds lead from and to, by name:
//! what a commit writing rules is cleared by without the program being
//! analysed.
//!
//! A [`RuleGraph`] keeps, for each rule, the names it concludes and the
//! names it reads, with the types it gives them ([`RuleNames`]), and no
//! body, value or plan. It is kept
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
//! can reach, however many the line holds. A premise whose relation is a
//! variable leads nowhere: the program analysis draws no edge for one, so
//! no commit is refused for a cycle through it.
//!
//! What it guarantees, where the indexes of the rules held list each under
//! all it concludes and reads, as every commit writes them: where a cycle
//! of rules types a relation twice and runs through what a written rule
//! concludes, or through what a rule that waited for a relation a written
//! rule derives concludes, [`may_be_refused`] says so. So it does of a
//! cycle that makes a value deeper each time round
//! ([`ProgramAnalysis::deepening`]), as one of its rules builds a map or a
//! list, and of one a rule of which asks of it what its rows do not keep
//! ([`RuleNames::asks`]). It draws every read
//! by which the program analysis or an evaluation goes from a rule to
//! another, with every type a rule or a concept it reads gives, and may
//! draw more: it counts rules that wait, that are set aside, and that the
//! commit asked about withdraws. So `false` clears a commit of making,
//! joining or changing any such cycle, and `true` says only that
//! the program has to be looked at. Both hold of graphs that were
//! asked about the commit's rules first, as `rules_around` does.
//!
//! A peer may have written a rule and not all of its index facts. No rule
//! is found under a name it is not listed under, here as in a query, so a
//! commit closing a cycle through that name is let through. It fails
//! nothing: reads find the rule where it is listed, and set aside and
//! report a rule of a relation they see typed twice on a cycle.

use std::mem::take;
use std::slice::from_ref;
use std::sync::{Arc, LazyLock};

use dialog_common::Blake3Hash;
use dialog_corpus::{Cardinality, Change, Changes, Value};
#[cfg(doc)]
use dialog_query::rule::statement::Reach;
use dialog_query::session::{Named, ProgramAnalysis, RuleNames};
use dialog_query::{DeductiveRule, Entity, Type};
use hashbrown::hash_map::EntryRef;
use hashbrown::{HashMap, HashSet};

use super::error::{Hydrated, RuleError, stored};
use super::{Root, RuleCache, builtin_rules, derives_attr, reads_attr, source_attr};

/// What an entity holding rule bodies is, in one line or layer.
pub(crate) struct Body {
    pub(crate) rule: Entity,
    /// The entity's own rule, whatever stands beside it
    /// ([`own_body`](super::own_body)), or why there is none.
    pub(crate) judged: Result<Hydrated, RuleError>,
    /// Whether the entity holds more than one body.
    pub(crate) several: bool,
}

/// What a rule index lists.
pub(crate) type Found = Vec<Body>;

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
struct Shared {
    names: HashSet<Arc<str>>,
    /// Where a name of two parts is spelled before it is shared.
    spelling: String,
    /// Where the names of a rule are gathered.
    list: Vec<Named>,
}

impl Shared {
    /// The names of `rule`.
    fn names(&mut self, rule: &DeductiveRule) -> RuleNames {
        let Self {
            names,
            spelling,
            list,
        } = self;
        ProgramAnalysis::names(rule, list, &mut |name, half| {
            let name = match half {
                None => name,
                Some(half) => {
                    spelling.clear();
                    for part in [name, "/", half] {
                        spelling.push_str(part);
                    }
                    spelling.as_str()
                }
            };
            if let Some(name) = names.get(name) {
                return name.clone();
            }
            let name: Arc<str> = name.into();
            names.insert(name.clone());
            name
        })
    }
}

/// What a stored rule body does to a graph.
pub(crate) enum RuleEdit {
    /// It is held, and is the deductive rule of these names.
    Written(RuleNames),
    /// It is held, and does not read as a rule here.
    Unread,
    /// It was held, was a deductive rule, and is held no more.
    Withdrawn,
}

impl RuleEdit {
    /// What writing `rule` does.
    fn written(rule: &DeductiveRule, shared: &mut Shared) -> Self {
        Self::Written(shared.names(rule))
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
        let mut edits: Vec<(&Entity, Option<Self>)> = Vec::with_capacity(own.size());
        // The rules an index was written of before their body was met.
        let mut indexed: Vec<&Entity> = Vec::new();
        let mut shared = Shared::default();
        for (of, the, change) in changes.iter() {
            if *the != source {
                // A batch lists the facts of an entity together, in any
                // order.
                if edits.last().is_none_or(|(rule, _)| *rule != of)
                    && indexed.last() != Some(&of)
                    && indexes.contains(the)
                {
                    indexed.push(of);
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
                (Change::Assert(..) | Change::AssertThrough(..), _) => return None,
                (Change::Retract(_) | Change::RetractThrough(..), edit) => {
                    edit.map(|_| Self::Withdrawn)
                }
            };
            if indexed.last() == Some(&of) {
                indexed.pop();
            }
            edits.push((of, edit));
        }
        if !indexed.is_empty() {
            return None;
        }
        let mut done = Vec::with_capacity(edits.len());
        let edits = edits.into_iter();
        done.extend(edits.filter_map(|(of, edit)| Some((of.clone(), edit?))));
        Some(done)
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
    /// The entities found to hold more than one body. What one is after a
    /// commit writes or withdraws a body there depends on the others, which
    /// a graph does not keep.
    several: HashSet<Entity>,
    /// The names asked about, as of some commit.
    asked: Arc<Asked>,
    /// Those asked about since.
    asking: Asked,
    /// What the line's rule indexes listed when it was first asked, once
    /// they were asked.
    lists: Option<Arc<Lists>>,
}

/// The names a line's rule indexes list, each index's where it lists few.
/// A graph carried on holds what was written since, so a name not listed
/// here is one no other rule is under.
#[derive(Debug, Default)]
pub(crate) struct Lists {
    /// The names some rule concludes.
    pub(crate) derives: Option<HashSet<Box<str>>>,
    /// The names some rule reads.
    pub(crate) reads: Option<HashSet<Box<str>>>,
}

/// Whether `name` is spelled in an index as it is here, and between the
/// ends a list is read between (`QueryEnv::lists`): what is not is asked
/// about by its key.
fn plain(name: &str) -> bool {
    const PLAIN: [bool; 256] = {
        let mut plain = [false; 256];
        let mut byte = 0u8;
        while byte < 128 {
            plain[byte as usize] =
                byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'.' | b'-' | b'_');
            byte += 1;
        }
        plain
    };
    name.starts_with(|first: char| first.is_ascii_alphanumeric())
        && name.bytes().all(|byte| PLAIN[usize::from(byte)])
}

/// How many edits a graph holds beside its base before they are folded
/// into a base of its own. Carrying a graph copies these alone.
const EDITS: usize = 32;

/// How many names looked up it holds beside its base, likewise.
const LOOKUPS: usize = 4 * EDITS;

/// An index of rules by name.
type Index = HashMap<Arc<str>, Listed>;

/// The rules an index lists under a name: one, for most.
#[derive(Clone, Debug)]
enum Listed {
    One(Entity),
    Many(Vec<Entity>),
}

impl Listed {
    fn rules(&self) -> &[Entity] {
        match self {
            Self::One(rule) => from_ref(rule),
            Self::Many(rules) => rules,
        }
    }

    /// List `rule` too, unless it is the last.
    fn push(&mut self, rule: &Entity) {
        if self.rules().last() == Some(rule) {
            return;
        }
        match self {
            Self::One(first) => *self = Self::Many(vec![first.clone(), rule.clone()]),
            Self::Many(rules) => rules.push(rule.clone()),
        }
    }

    /// List `rule` no more: `false` once none is left.
    fn drop(&mut self, rule: &Entity) -> bool {
        match self {
            Self::One(known) => known != rule,
            Self::Many(rules) => {
                rules.retain(|known| known != rule);
                !rules.is_empty()
            }
        }
    }
}

/// Rules by the names they lead from and to.
#[derive(Clone, Debug, Default)]
struct Names {
    rules: HashMap<Entity, RuleNames>,
    /// The rules concluding each name.
    from: Index,
    /// The rules reading each name.
    to: Index,
    /// The rules needing each relation derived.
    needing: Index,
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
    fn insert(&mut self, rule: Entity, names: RuleNames) {
        if self.rules.contains_key(&rule) {
            return;
        }
        fn list<'n>(index: &mut Index, names: impl Iterator<Item = &'n Arc<str>>, rule: &Entity) {
            for name in names {
                match index.entry_ref(&**name) {
                    EntryRef::Occupied(mut listed) => listed.get_mut().push(rule),
                    EntryRef::Vacant(none) => {
                        none.insert_with_key(name.clone(), Listed::One(rule.clone()));
                    }
                }
            }
        }
        list(&mut self.from, names.concludes(), &rule);
        list(&mut self.to, names.reads(), &rule);
        list(&mut self.needing, names.needs(), &rule);
        self.rules.insert(rule, names);
    }

    fn remove(&mut self, rule: &Entity) {
        let Some(names) = self.rules.remove(rule) else {
            return;
        };
        fn drop<'n>(index: &mut Index, names: impl Iterator<Item = &'n Arc<str>>, rule: &Entity) {
            for name in names {
                if let Some(listed) = index.get_mut(name)
                    && !listed.drop(rule)
                {
                    index.remove(name);
                }
            }
        }
        drop(&mut self.from, names.concludes(), rule);
        drop(&mut self.to, names.reads(), rule);
        drop(&mut self.needing, names.needs(), rule);
    }
}

impl RuleGraph {
    /// The graph of `rules`, which a commit writes.
    pub(crate) fn written(rules: &[DeductiveRule]) -> Self {
        let mut shared = Shared::default();
        let written = |rule: &DeductiveRule| (rule.this(), RuleEdit::written(rule, &mut shared));
        let mut graph = Self::default();
        // Most rules conclude one relation and read one or two.
        graph.written.rules.reserve(rules.len());
        graph.written.from.reserve(rules.len());
        graph.written.to.reserve(2 * rules.len());
        for (rule, edit) in rules.iter().map(written) {
            graph.edit(rule, edit);
        }
        graph.fold();
        graph
    }

    /// The names of `rule`, where it is held.
    fn names(&self, rule: &Entity) -> Option<&RuleNames> {
        let written = self.written.rules.get(rule);
        written.or_else(|| {
            let held = self.base.rules.get(rule);
            held.filter(|_| !self.withdrawn.contains(rule))
        })
    }

    /// The graph of the bodies held in a layer, which is not carried over a
    /// commit.
    pub(crate) fn of(bodies: Found) -> Self {
        let mut shared = Shared::default();
        Self::default().carried(bodies.into_iter().filter_map(|body| {
            let edit = RuleEdit::held(body.judged, &mut shared)?;
            Some((body.rule, edit))
        }))
    }

    /// How many rules are held, those withdrawn of the base among them.
    pub(crate) fn size(&self) -> usize {
        self.base.rules.len() + self.written.rules.len()
    }

    /// Whether every rule concluding `name` is held: it was looked up, or
    /// the line listed none.
    pub(crate) fn looked(&self, name: &str) -> bool {
        self.asked.looked.contains(name)
            || self.asking.looked.contains(name)
            || self.unlisted(name, |lists| lists.derives.as_ref())
    }

    /// Whether every rule reading `name` that waits for it is held,
    /// likewise.
    pub(crate) fn probed(&self, name: &str) -> bool {
        self.asked.probed.contains(name)
            || self.asking.probed.contains(name)
            || self.unlisted(name, |lists| lists.reads.as_ref())
    }

    /// Whether the line's indexes were asked what they list.
    pub(crate) fn is_listed(&self) -> bool {
        self.lists.is_some()
    }

    /// Hold `lists`, what the line's indexes list now.
    pub(crate) fn list(&mut self, lists: Lists) {
        self.lists = Some(Arc::new(lists));
    }

    /// Whether the index `of` names listed no rule under `name` when the
    /// line was first asked: `false` where that is not known.
    fn unlisted(&self, name: &str, of: impl Fn(&Lists) -> Option<&HashSet<Box<str>>>) -> bool {
        let listed = self.lists.as_ref().and_then(|lists| of(lists));
        listed.is_some_and(|listed| !listed.contains(name) && plain(name))
    }

    /// Hold `found`, every rule the line's index lists as concluding
    /// `name`.
    pub(crate) fn look(&mut self, name: &Arc<str>, found: Found) {
        self.asking.looked.insert(name.clone());
        for body in found {
            self.find(body, |_| true);
        }
    }

    /// Hold those of `found`, every rule the line's index lists as reading
    /// `name`, that wait for it.
    pub(crate) fn probe(&mut self, name: &Arc<str>, found: Found) {
        self.asking.probed.insert(name.clone());
        for body in found {
            self.find(body, |names| names.needs().any(|need| need == name));
        }
    }

    /// Hold the rule `body` is, where `held` says so of its names.
    fn find(&mut self, body: Body, held: impl Fn(&RuleNames) -> bool) {
        let Body {
            rule,
            judged,
            several,
        } = body;
        if several {
            self.several.insert(rule.clone());
        }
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

    /// Every name the rules held lead from and to, those of rules withdrawn
    /// since the base among them.
    pub(crate) fn every(&self) -> impl Iterator<Item = &Arc<str>> {
        let names = [&*self.base, &self.written].into_iter();
        names.flat_map(|names| names.from.keys().chain(names.to.keys()))
    }

    /// Every name the rules held conclude, likewise.
    pub(crate) fn concluded(&self) -> impl Iterator<Item = &Arc<str>> {
        let names = [&*self.base, &self.written].into_iter();
        names.flat_map(|names| names.from.keys())
    }

    /// The rules held that conclude `name`, with what they lead to.
    pub(crate) fn concluding(&self, name: &str) -> impl Iterator<Item = (&Entity, &RuleNames)> {
        self.listed_rules(move |names| names.from.get(name))
    }

    /// The relations the rules held conclude that are entries `whole` names
    /// ([`Reach::of_entries`]).
    pub(crate) fn entries<'g>(&'g self, whole: &'g str) -> impl Iterator<Item = &'g Arc<str>> {
        self.concluded().filter(move |name| is_entry(name, whole))
    }

    /// Whether a rule held reads every entry of the collection `half`
    /// names.
    pub(crate) fn reads_whole(&self, half: &str) -> bool {
        let whole = format!("{half}*");
        self.listed(|names| names.to.get(&*whole)).next().is_some()
    }

    /// The rules held that wait for `name`.
    pub(crate) fn awaiting(&self, name: &str) -> impl Iterator<Item = (&Entity, &RuleNames)> {
        self.listed_rules(move |names| names.needing.get(name))
    }

    /// This graph after a commit that did `edits`, asked to write the rules
    /// of `own`: that graph itself where it is all there is. `None` where it
    /// was not asked about a rule written, as by a commit that is not
    /// judged: what is held under the names it was asked about would not
    /// lead on to all it does. `None` too where the commit writes or
    /// withdraws a body of an entity that holds another.
    pub(crate) fn after(&self, edits: Vec<(Entity, RuleEdit)>, own: &Self) -> Option<Self> {
        // The rules of `own` share most of their names, so those are asked
        // about once each.
        let every = own.every().all(|name| self.looked(name));
        let asked = |rule: &Entity, edit: &RuleEdit| match edit {
            RuleEdit::Written(_) if every && own.names(rule).is_some() => true,
            RuleEdit::Written(names) => names.every().all(|name| self.looked(name)),
            _ => true,
        };
        // A batch lists what it does to a rule together.
        let twice = edits
            .array_windows()
            .any(|[(rule, _), (next, _)]| rule == next);
        let beside = |rule: &Entity, edit: &RuleEdit| {
            self.several.contains(rule)
                || self.unread.contains(rule)
                || matches!(edit, RuleEdit::Written(_)) && self.names(rule).is_some()
        };
        let known = |(rule, edit): &(Entity, RuleEdit)| asked(rule, edit) && !beside(rule, edit);
        if twice || !edits.iter().all(known) {
            return None;
        }
        let none = self.base.rules.is_empty() && self.written.rules.is_empty();
        if none && self.unread.is_empty() && self.several.is_empty() {
            let written = edits.iter().all(|(rule, edit)| {
                matches!(edit, RuleEdit::Written(_)) && own.names(rule).is_some()
            });
            if written && edits.len() == own.size() {
                return Some(Self {
                    asked: self.asked.clone(),
                    asking: self.asking.clone(),
                    lists: self.lists.clone(),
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
    pub(crate) fn held(&self) -> (HashMap<Entity, RuleNames>, HashSet<Entity>) {
        let base = self.base.rules.iter();
        let rules = base
            .filter(|(rule, _)| !self.withdrawn.contains(*rule))
            .chain(&self.written.rules)
            .map(|(rule, names)| (rule.clone(), names.clone()))
            .collect();
        (rules, self.unread.clone())
    }

    /// The names looked up here, and those whose waiting rules were. Those
    /// among them that no index lists are not told, unless they are of
    /// `own` or of a rule held here.
    #[cfg(test)]
    pub(crate) fn asked(&self, own: &Self) -> (HashSet<Arc<str>>, HashSet<Arc<str>>) {
        let every = |of: fn(&Asked) -> &HashSet<Arc<str>>, known: fn(&Self, &str) -> bool| {
            let asking = of(&self.asking).iter();
            let names = self.every().chain(own.every());
            let known = names.filter(|name| known(self, name));
            let asked = of(&self.asked).iter().chain(asking);
            asked.chain(known).cloned().collect()
        };
        (
            every(|names| &names.looked, Self::looked),
            every(|names| &names.probed, Self::probed),
        )
    }

    /// The names of the rules `index` lists.
    fn listed<'g>(
        &'g self,
        index: impl Fn(&'g Names) -> Option<&'g Listed>,
    ) -> impl Iterator<Item = &'g RuleNames> {
        self.listed_rules(index).map(|(_, names)| names)
    }

    /// The rules `index` lists, with their names.
    fn listed_rules<'g>(
        &'g self,
        index: impl Fn(&'g Names) -> Option<&'g Listed>,
    ) -> impl Iterator<Item = (&'g Entity, &'g RuleNames)> {
        let of = |names: &'g Names| {
            index(names)
                .into_iter()
                .flat_map(Listed::rules)
                .filter_map(move |rule| Some((rule, names.rules.get(rule)?)))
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
            let place = format!("rule:{place}").parse().expect("an entity");
            (place, RuleEdit::written(rule, &mut shared))
        }))
    });
    &GRAPH
}

/// The name of the keyed collection the relation `name` is an entry of.
pub(crate) fn collection_of(name: &str) -> Option<String> {
    let (domain, entry) = name.split_once('/')?;
    let half = match entry.as_bytes().first()? {
        first if first.is_ascii_lowercase() => "_symbol",
        first if first.is_ascii_uppercase() => "_position",
        _ => return None,
    };
    Some(format!("{domain}/{half}"))
}

/// The name of the keyed collection `name` is, or is an entry of.
pub(crate) fn half_of(name: &str) -> Option<String> {
    match name.ends_with("/_symbol") || name.ends_with("/_position") {
        true => Some(name.to_string()),
        false => collection_of(name),
    }
}

/// Whether the relation `name` is an entry of the collection `half` names,
/// or one of the entries it does (`domain/_symbol`, `domain/_symbol*`).
fn is_entry(name: &str, half: &str) -> bool {
    collection_of(name).is_some_and(|of| of == half.trim_end_matches('*'))
}

/// Every rule a commit is asked about beside, and the rules it writes.
struct Program<'g>(Vec<&'g RuleGraph>);

impl<'g> Program<'g> {
    fn listed(
        &self,
        index: impl Fn(&'g Names) -> Option<&'g Listed> + Copy,
    ) -> impl Iterator<Item = &'g RuleNames> {
        self.0.iter().flat_map(move |graph| graph.listed(index))
    }

    /// The names each graph holds.
    fn held(&self) -> impl Iterator<Item = &'g Names> {
        let graphs = self.0.iter();
        graphs.flat_map(|graph| [&*graph.base, &graph.written])
    }

    /// Whether a rule may lead to `name`.
    fn leads_to(&self, name: &str) -> bool {
        self.held().any(|names| names.to.contains_key(name)) || self.entries(name).is_some()
    }

    /// The name of the entries the relation `name` is one of, where a rule
    /// reads those.
    fn entries(&self, name: &str) -> Option<&'g str> {
        let entries = collection_of(name)? + "*";
        let read = |names: &'g Names| names.to.get_key_value(&*entries);
        self.held().find_map(read).map(|(entries, _)| &**entries)
    }

    /// The name of every entry of the collection `name` is or is an entry
    /// of, where a rule reads those: whatever is concluded under `name`
    /// joins a cycle through it, though `name` be on none.
    fn whole(&self, name: &str) -> Option<&'g str> {
        let entries = half_of(name)? + "*";
        let read = |names: &'g Names| names.to.get_key_value(&*entries);
        self.held().find_map(read).map(|(entries, _)| &**entries)
    }

    /// The name of the collection the relation `name` is an entry of, where
    /// a rule concludes entries of it.
    fn collection(&self, name: &str) -> Option<&'g str> {
        let whole = collection_of(name)?;
        let concluded = |names: &'g Names| names.from.get_key_value(&*whole);
        self.held().find_map(concluded).map(|(whole, _)| &**whole)
    }

    /// The relations a rule may conclude that are entries of the collection
    /// `half` names.
    fn concluded(&self, half: &str) -> impl Iterator<Item = &'g str> {
        let names = self.held().flat_map(|names| names.from.keys());
        names
            .map(|name| &**name)
            .filter(move |name| is_entry(name, half))
    }

    /// Whether the rules concluding one of `names`, which hold every rule of
    /// a cycle through them alone, give one of them two types.
    ///
    /// A relation is one with the entry under its name of the collection it
    /// is an entry of, so where the collection is on the cycle too, what
    /// its rules give is given the relation. Its entries are not told
    /// apart: that may find two types where there is one of each.
    fn types_twice(&self, names: &HashSet<&'g str>) -> bool {
        let halves = names.iter().copied().filter(|name| {
            let half = name.split_once('/').map(|(_, half)| half);
            half.is_some_and(|half| half.starts_with('_'))
        });
        let halves: Vec<&'g str> = halves.collect();
        // A collection a cycle reads every entry of is evaluated as one, so
        // every rule concluding any of them types it.
        let read_whole = halves.iter().filter(|half| half.ends_with('*'));
        let entries = read_whole.flat_map(|entries| {
            let own = |names: &'g Names| names.from.get_key_value(entries.trim_end_matches('*'));
            let own = self.held().filter_map(own).map(|(half, _)| &**half);
            self.concluded(entries).chain(own)
        });
        let every: HashSet<&'g str> = names.iter().copied().chain(entries).collect();
        let mut given: HashMap<&str, Type> = HashMap::with_capacity(names.len());
        let one = |name: &'g str| {
            let is = |half: &&&'g str| {
                name.trim_end_matches('*') == half.trim_end_matches('*') || is_entry(name, half)
            };
            match halves.iter().find(is) {
                Some(half) => half.trim_end_matches('*'),
                None => name,
            }
        };
        every.iter().any(|name| {
            self.listed(|held| held.from.get(*name)).any(|rule| {
                rule.types()
                    .filter(|(name, _)| every.contains(&***name))
                    .any(|(name, kind)| *given.entry(one(name)).or_insert(kind) != kind)
            })
        })
    }

    /// Whether a rule concluding one of `names`, which hold every rule of a
    /// cycle through them alone, puts a value in a map or a list, as one rule
    /// of a cycle that makes one deeper does, or asks what the rows of a cycle
    /// do not keep.
    fn builds_or_asks(&self, names: &HashSet<&'g str>) -> bool {
        let mut names = names.iter();
        names.any(|name| {
            self.listed(|held| held.from.get(*name))
                .any(|rule| rule.builds() || rule.asks())
        })
    }

    /// Leave the names `name` leads to in `to`, alone.
    fn ahead(&self, name: &'g str, to: &mut Vec<&'g str>) {
        to.clear();
        if name.ends_with('*') {
            to.extend(self.concluded(name));
            return;
        }
        for rule in self.listed(|names| names.from.get(name)) {
            to.extend(rule.reads().map(|name| &**name));
        }
        // The collection's rules conclude it as well.
        to.extend(self.collection(name));
    }

    /// Leave the names that lead to `name` in `from`, alone.
    fn behind(&self, name: &'g str, from: &mut Vec<&'g str>) {
        from.clear();
        for rule in self.listed(|names| names.to.get(name)) {
            from.extend(rule.concludes().map(|name| &**name));
        }
        from.extend(self.entries(name));
        if name.ends_with("/_symbol") || name.ends_with("/_position") {
            from.extend(self.concluded(name));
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
/// make a cycle of rules that types a relation twice or makes a value
/// deeper each time round, or write a rule into one: see the module. `true`
/// too where a body held does not read as a rule here, whose names are not
/// known.
pub(crate) fn may_be_refused(held: &[Arc<RuleGraph>], own: &RuleGraph) -> bool {
    match recurring(held, own) {
        Recurring::Unknown => true,
        Recurring::On(program, names) => {
            program.types_twice(&names) || program.builds_or_asks(&names)
        }
    }
}

/// The cycles of rules a commit may make or write a rule into.
enum Recurring<'g> {
    /// Not known: a body held does not read as a rule here.
    Unknown,
    /// Those through these names, none where there are none, and some that
    /// hold them.
    On(Program<'g>, HashSet<&'g str>),
}

/// The cycles a commit writing the rules `own` holds beside those `held`
/// may make, or write a rule into.
fn recurring<'g>(held: &'g [Arc<RuleGraph>], own: &'g RuleGraph) -> Recurring<'g> {
    if held.iter().any(|graph| !graph.unread.is_empty()) {
        return Recurring::Unknown;
    }
    let program = Program(
        held.iter()
            .map(|graph| &**graph)
            .chain([builtin(), own])
            .collect(),
    );
    let mut derived: Vec<&Arc<str>> = own.concluded().collect();
    let mut starts: HashSet<&str> = derived.iter().map(|name| &***name).collect();
    // A rule waiting for what one of these concludes may be in force once
    // it is written, and one waiting for what that one concludes.
    let mut met: HashSet<&str> = HashSet::with_capacity(own.size());
    while let Some(name) = derived.pop() {
        if !met.insert(name) {
            continue;
        }
        for waiting in program.listed(|names| names.needing.get(&**name)) {
            starts.extend(waiting.concludes().map(|name| &**name));
            derived.extend(waiting.concludes());
        }
    }
    // Of the names around, those no other leads to and those that lead to
    // no other are on no cycle, and so on until each left is both.
    let whole: Vec<&str> = starts
        .iter()
        .filter_map(|name| program.whole(name))
        .collect();
    starts.extend(whole);
    starts.retain(|name| program.leads_to(name));
    if starts.is_empty() {
        return Recurring::On(program, starts);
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
    if !starts.iter().any(|name| left.contains(name)) {
        left.clear();
    }
    Recurring::On(program, left)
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
        match recurring(held, &RuleGraph::written(rules)) {
            Recurring::Unknown => true,
            Recurring::On(_, names) => !names.is_empty(),
        }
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
            // The entry under a name and the relation of that name are one,
            // so a read of either reaches a rule of either.
            for concluding in [&own, &entry] {
                for (held, written) in [(concluding, &read), (&read, concluding)] {
                    assert!(may_recur(&[graph(&[held])], from_ref(written)), "{name}");
                }
                assert!(
                    may_recur(&[graph(&[])], &[concluding.clone(), read.clone()]),
                    "{name}: written together"
                );
            }
            assert!(
                !may_recur(&[graph(&[&apart])], from_ref(&read)),
                "{name}: beside a rule apart"
            );
        }
        Ok(())
    }

    /// A premise whose relation is a variable names nothing, as the program
    /// analysis reads no concept through one even where some rule derives
    /// every relation: asserted, optional or under `unless`, of one value or
    /// many.
    #[dialog_common::test]
    fn it_names_nothing_a_variable_relation_reads() -> Result<()> {
        let read = |cardinality: &str, optional: bool| {
            json!({
                "assert": {
                    "the": var("the"), "cardinality": cardinality, "optional": optional
                },
                "where": { "of": var("this"), "is": { "?": {} } }
            })
        };
        let bound = json!({
            "assert": { "with": { "value": relation("x/n") } },
            "where": { "this": var("this"), "value": var("v") }
        });
        let deduce = json!({ "with": { "v": relation("y/w") } });
        // An optional read and one under `unless` take a relation that a
        // read beside them binds.
        let many = read("many", false);
        let bodies = [
            json!({ "deduce": deduce, "when": [bound, many] }),
            json!({ "deduce": deduce, "when": [bound, read("one", false)] }),
            json!({ "deduce": deduce, "when": [bound, many, read("many", true)] }),
            json!({ "deduce": deduce, "when": [bound, many], "unless": [read("one", false)] }),
        ];
        let plain = copy(&relation("y/w"), &relation("x/n"))?;
        let names = |rule: &DeductiveRule| {
            let names = Shared::default().names(rule);
            names.reads().cloned().collect::<HashSet<_>>()
        };
        for body in bodies {
            let rule = rule(body.clone()).with_context(|| body.to_string())?;
            let read = ProgramAnalysis::reads(&rule, &|_| true, &|_| false);
            let nodes: HashSet<Entity> = read.iter().map(ProgramAnalysis::node).collect();
            let known = HashSet::from_iter(["on:x/n".parse::<Entity>()?]);
            assert_eq!(nodes, known, "{body}");
            assert_eq!(names(&rule), names(&plain), "{body}");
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
        assert_eq!(next.asked(&own), asked.asked(&own));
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
