//! A pattern: what a parameter holds.
//!
//! ```text
//! Pattern = Variable | Constant              the leaves: what a Term is
//!         | Map   { key: Pattern ... , rest }
//!         | Tuple [ Pattern ... , run ]
//!         | List  ( Pattern ... , run )
//!         | Set   #{ Pattern ... , runs }
//! ```
//!
//! A pattern stands where a value does. Where the value is bound, the
//! pattern takes it apart and binds the variables inside it
//! ([`Pattern::unify`]). Where every variable inside it is bound, the
//! pattern is the value ([`Pattern::build`]). The value is a
//! [`Composite`] kept in the same canonical representation used by the corpus.
//!
//! One pattern says one thing both ways, so that a rule means the same
//! whichever of its premises runs first:
//!
//! - A map pattern with no rest is the map of exactly its entries, and
//!   matches no map that holds another. With a rest it matches a map
//!   that holds its entries and binds the others to the rest, as a map.
//!   A blank rest takes the others and binds nothing.
//! - A tuple pattern with no run is the tuple of exactly its items. With
//!   a run it matches a tuple that starts with its items and binds the
//!   ones after them to the run, as a tuple.
//! - A list pattern does the same of a list. A tuple and a list of the
//!   same items are two values, so neither pattern matches the other's.
//! - A set pattern is the set of what its parts hold: each part
//!   written alone one member, each run every member that fits it, a
//!   member in one part only ([`SetPattern`]).
//!
//! A pattern that holds a blank cannot be built, since a blank is never
//! bound. It can only take a value apart.

use crate::concept::query::growth::{Room, largest, outgrown, weight};
use crate::unmade::ValueLimit;
use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;
use std::mem::take;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use thiserror::Error;

use crate::Binding;
use crate::Environment;
use crate::Parameters;
use crate::Premise;
use crate::concept::query::ConceptQuery;
use crate::constraint::{Constraint, Equality};
use crate::corpus::{Composite, CompositeError, CompositeKind, Value};
use crate::error::EvaluationError;
use crate::matching::reads_several;
use crate::negation::Negation;
use crate::proposition::{Proposition, shaped};
use crate::selection::{Match, Selection};
use crate::term::{Term, buffer};
use crate::try_stream;
use crate::type_system::Type as Kind;
use crate::types::Any;
use dialog_corpus::{CompositeDraft, CompositePart};

/// What a parameter holds: a variable, a constant, or a map, a tuple or
/// a list of patterns. See the [module](self).
///
/// A pattern is no larger than a [`Term<Any>`], so what holds a
/// pattern where it held a term (an [`Equality`]'s two sides) is the
/// size it was, and is moved at the cost it was. What a map or a list holds
/// is shared by its clones (see [`Shared`]).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Pattern {
    /// A leaf: a variable or a constant, with the descriptor a term has.
    Term(Term<Any>),
    /// A map of patterns by key.
    Map(MapPattern),
    /// A tuple or a list of patterns (see [`ListPattern::is_tuple`]).
    List(ListPattern),
    /// A set parted into the members each of its parts holds.
    Set(SetPattern),
}

const _: () = assert!(size_of::<Pattern>() == size_of::<Term<Any>>());

/// A leaf of a pattern, and how deep in the pattern's value its own stands.
/// A rest or a run is a map or a list itself, as deep as the one it is of,
/// but the one built of it holds more than it does.
pub(crate) struct LeafDepth<'a> {
    pub(crate) term: &'a Term<Any>,
    /// How much deeper the pattern's value is where the leaf builds it.
    pub(crate) builds: usize,
    /// How much shallower the leaf is where it is taken out of the value.
    pub(crate) takes: usize,
}

/// A map pattern: a pattern for the value under each key it names, and
/// what the entries it did not name are bound to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MapPattern(Shared<HeldMap>);

/// What a [`MapPattern`] holds.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct HeldMap {
    /// The named entries, in the order a map of them is written in.
    entries: Vec<(Value, Pattern)>,
    /// What the entries not named are bound to, as a map. `None` when
    /// the map holds no other entry.
    rest: Option<Term<Any>>,
}

/// A tuple's or a list's pattern: a pattern for each of its first items, what the
/// items after them are bound to, and a pattern for each of its last
/// items, after those.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ListPattern(Shared<HeldList>);

/// What a [`ListPattern`] holds.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct HeldList {
    /// Whether it is a tuple's, and matches tuples alone, or a list's, and
    /// matches lists alone.
    tuple: bool,
    /// The first items, in order.
    items: Vec<Pattern>,
    /// What takes the items after them, and the last items after those.
    /// `None` when the list holds no other item.
    run: Option<Run>,
}

/// What takes the items after its first, and the last items,
/// which stand after those.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Run {
    /// What the items between the first and the last are bound to, as a
    /// value of the kind matched.
    taken: Term<Any>,
    /// The pattern each of those items matches, where the run is one:
    /// `taken` is then a blank, and each variable of this pattern holds
    /// a tuple, of what it took of each item in turn.
    each: Option<Pattern>,
    /// Whether `each` is of a shape ([`Pattern::of_any_members`]): its blanks
    /// say the type of what stands in an item, and none holds a tuple.
    of_shape: bool,
    /// The last items, in order: the list ends with them.
    after: Vec<Pattern>,
}

/// Why a map pattern cannot be built.
#[derive(Clone, Debug, PartialEq, Error)]
pub enum MapPatternError {
    /// A pattern names the same key twice.
    #[error("a map pattern names key {0:?} more than once")]
    DuplicateKey(Value),
    /// The composite encoder cannot represent one of the pattern's keys.
    #[error(transparent)]
    Composite(#[from] CompositeError),
}

impl MapPattern {
    /// The pattern of a map that holds exactly `entries`. Refuses a key
    /// given twice, as a map does.
    ///
    /// Which keys are one is the map's to say, not [`Value`]'s equality:
    /// the natural `3`, the integer `3` and the float `3.0` are one key in
    /// a map. The entries are put through one, each key to the place it
    /// was given at, and a key that then holds two places was given
    /// twice.
    pub fn new(
        entries: impl IntoIterator<Item = (Value, Pattern)>,
    ) -> Result<Self, MapPatternError> {
        let entries: Vec<(Value, Pattern)> = entries.into_iter().collect();
        // A map decides which keys are one and in what order they are
        // written, so the entries are put through one.
        let order = Composite::map(
            entries
                .iter()
                .enumerate()
                .map(|(index, (key, _))| (key.clone(), Value::UnsignedInt(index as u128))),
        )?;
        let mut slots: Vec<Option<Pattern>> = entries
            .into_iter()
            .map(|(_, pattern)| Some(pattern))
            .collect();
        let mut named: Vec<(Value, Pattern)> = Vec::with_capacity(slots.len());
        for (key, index) in order.entries() {
            // A map holds a key's values beside each other: a key that
            // lands where the one before it is was given twice.
            if named.last().is_some_and(|(previous, _)| *previous == key) {
                return Err(MapPatternError::DuplicateKey(key));
            }
            let pattern = match index {
                Value::UnsignedInt(index) => usize::try_from(index)
                    .ok()
                    .and_then(|index| slots.get_mut(index)?.take()),
                _ => None,
            };
            // Every place was written as a natural, once: one that reads
            // back as anything else is a bug in the map, not the caller's.
            let Some(pattern) = pattern else {
                return Err(MapPatternError::DuplicateKey(key));
            };
            named.push((key, pattern));
        }
        Ok(Self(Shared::new(HeldMap {
            entries: named,
            rest: None,
        })))
    }

    /// This pattern with the entries it does not name bound to `rest`,
    /// as a map. A blank takes them and binds nothing.
    pub fn with_rest(self, rest: Term<Any>) -> Self {
        let mut held = self.0.into_held();
        held.rest = Some(rest);
        Self(Shared::new(held))
    }

    /// The named entries, in the order a map of them is written in.
    pub fn entries(&self) -> &[(Value, Pattern)] {
        &self.0.entries
    }

    /// What the entries not named are bound to.
    pub fn rest(&self) -> Option<&Term<Any>> {
        self.0.rest.as_ref()
    }
}

impl ListPattern {
    /// The pattern of a list that holds exactly `items`.
    pub fn new(items: impl IntoIterator<Item = Pattern>) -> Self {
        Self::holding(false, items)
    }

    /// The pattern of a tuple that holds exactly `items`.
    pub fn tuple(items: impl IntoIterator<Item = Pattern>) -> Self {
        Self::holding(true, items)
    }

    fn holding(tuple: bool, items: impl IntoIterator<Item = Pattern>) -> Self {
        Self(Shared::new(HeldList {
            tuple,
            items: items.into_iter().collect(),
            run: None,
        }))
    }

    /// Whether this is the pattern of a tuple, and not of a list.
    pub fn is_tuple(&self) -> bool {
        self.0.tuple
    }

    /// The kind of value this pattern matches and builds.
    pub fn kind(&self) -> CompositeKind {
        match self.0.tuple {
            true => CompositeKind::Tuple,
            false => CompositeKind::List,
        }
    }

    /// This pattern with the items after its own bound to `run`, as a value
    /// of its kind. A blank takes them and binds nothing.
    pub fn with_run(self, run: Term<Any>) -> Self {
        let mut held = self.0.into_held();
        let after = held.run.take().map(|run| run.after).unwrap_or_default();
        held.run = Some(Run {
            taken: run,
            each: None,
            of_shape: false,
            after,
        });
        Self(Shared::new(held))
    }

    /// This pattern with each of the items after its own matching
    /// `each`, however many there are: `[?first ...{sku: ?skus}]`. Each
    /// variable of `each` holds a tuple, of what it took of each of
    /// those items in turn, the empty tuple where there are none; a
    /// variable written twice in it takes one value of an item. Built,
    /// the items are `each` written once for every place of the tuples
    /// its variables hold, which have to be of one length, so an `each`
    /// that names no variable, or holds a blank, cannot be built.
    ///
    /// A variable of `each` is typed as the tuple it holds, and what it
    /// takes of one item is matched untyped. An `each` that is one
    /// variable is a run bound to it ([`Self::with_run`]).
    pub fn with_each(self, each: Pattern) -> Self {
        let each = match each {
            Pattern::Term(run @ Term::Variable { .. }) => return self.with_run(run),
            each => each,
        };
        let mut held = self.0.into_held();
        let after = held.run.take().map(|run| run.after).unwrap_or_default();
        held.run = Some(Run {
            taken: Term::blank(),
            each: Some(each),
            of_shape: false,
            after,
        });
        Self(Shared::new(held))
    }

    /// This pattern with `after` for the last items of the list, after
    /// the ones its run takes: `[?first ... ?between ?last]`. The run
    /// takes what stands between the first items and these, however
    /// many, so a list shorter than the first and the last together is
    /// not matched. A pattern given no run takes them under a blank.
    pub fn with_after(self, after: impl IntoIterator<Item = Pattern>) -> Self {
        let mut held = self.0.into_held();
        let (taken, each) = match held.run.take() {
            Some(run) => (run.taken, run.each),
            None => (Term::blank(), None),
        };
        held.run = Some(Run {
            taken,
            each,
            of_shape: false,
            after: after.into_iter().collect(),
        });
        Self(Shared::new(held))
    }

    /// The first items, in order.
    pub fn items(&self) -> &[Pattern] {
        &self.0.items
    }

    /// What the items after the first are bound to: a blank where each
    /// of them matches a pattern ([`Self::each`]).
    pub fn run(&self) -> Option<&Term<Any>> {
        self.0.run.as_ref().map(|run| &run.taken)
    }

    /// The pattern each item after the first matches, where the run is
    /// one ([`Self::with_each`]).
    pub fn each(&self) -> Option<&Pattern> {
        self.0.run.as_ref().and_then(|run| run.each.as_ref())
    }

    /// The last item, where the pattern holds exactly its items and the last
    /// is a variable of a kind that may be absent, `[?name ?note]` of an
    /// optional `?note`: a list may end before it. An item before it stands at
    /// its place, and has to be there.
    pub fn optional_last(&self) -> Option<&Term<Any>> {
        match self.0.run {
            Some(_) => None,
            None => self.0.items.last()?.optional_member(),
        }
    }

    /// The items of a list built where `row` binds the last one absent
    /// ([`Self::optional_last`]) are these: all but that one.
    fn held_items(&self, row: &Match) -> &[Pattern] {
        let absent = |term| matches!(row.lookup(term), Ok(Binding::Absent));
        match self.optional_last().is_some_and(absent) {
            true => &self.0.items[..self.0.items.len() - 1],
            false => &self.0.items,
        }
    }

    /// The last items, in order, which stand after the ones the run
    /// takes. None where the pattern has no run.
    pub fn after(&self) -> &[Pattern] {
        self.0.run.as_ref().map_or(&[], |run| &run.after)
    }
}

/// Why a pattern is no value under a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unmade {
    /// A variable has no value there, or the parts make none.
    NoValue,
    /// The value would be too large, or nest too deep.
    Outgrown(ValueLimit),
}

/// What a pattern is under a row ([`Pattern::make`]).
#[derive(Debug)]
pub(crate) enum Made {
    /// A value.
    Value(Value),
    /// No value, though the row binds every variable of it: it would be
    /// past this limit.
    Outgrown(ValueLimit),
    /// No value.
    Nothing,
}

impl Made {
    /// The value, if it is one.
    fn value(self) -> Option<Value> {
        match self {
            Made::Value(value) => Some(value),
            _ => None,
        }
    }
}

impl From<CompositeError> for Unmade {
    fn from(error: CompositeError) -> Self {
        match error {
            CompositeError::TooDeep => Unmade::Outgrown(ValueLimit::Depth),
            CompositeError::TooLarge => Unmade::Outgrown(ValueLimit::Size),
            _ => Unmade::NoValue,
        }
    }
}

/// A leaf of a pattern, as [`Pattern::placed`] gives it.
pub(crate) struct Placed<'a> {
    /// Its place, which leaves of alike parts of a built set share.
    pub(crate) place: String,
    /// The parts of built sets it is in, the outermost first: what the places
    /// inside each begin with, which alike parts share, and a number no other
    /// part of the pattern has.
    pub(crate) parts: Vec<(String, usize)>,
    pub(crate) term: &'a Term<Any>,
}

impl Pattern {
    /// The pattern of a map that holds exactly `entries`. Refuses a key
    /// given twice. Use [`MapPattern::with_rest`] to take the others.
    pub fn map<K: Into<Value>, P: Into<Pattern>>(
        entries: impl IntoIterator<Item = (K, P)>,
    ) -> Result<Self, MapPatternError> {
        MapPattern::new(
            entries
                .into_iter()
                .map(|(key, pattern)| (key.into(), pattern.into())),
        )
        .map(Pattern::Map)
    }

    /// The pattern of a list that holds exactly `items`. Use
    /// [`ListPattern::with_run`] to take the ones after them.
    pub fn list<P: Into<Pattern>>(items: impl IntoIterator<Item = P>) -> Self {
        Pattern::List(ListPattern::new(items.into_iter().map(Into::into)))
    }

    /// The pattern of a tuple that holds exactly `items`. Use
    /// [`ListPattern::with_run`] to take the ones after them.
    pub fn tuple<P: Into<Pattern>>(items: impl IntoIterator<Item = P>) -> Self {
        Pattern::List(ListPattern::tuple(items.into_iter().map(Into::into)))
    }

    /// The pattern that holds the members of `composite`, each a constant,
    /// and of a set the pattern of any set. `None` for a map no pattern can be
    /// written of.
    pub(crate) fn holding(composite: &Composite) -> Option<Self> {
        match composite.kind() {
            CompositeKind::Map => Self::map(composite.entries()).ok(),
            CompositeKind::Tuple => Some(Self::tuple(composite.items())),
            CompositeKind::List => Some(Self::list(composite.items())),
            CompositeKind::Set => Self::any_set(),
        }
    }

    /// The pattern of every set, `#{... _}`.
    fn any_set() -> Option<Self> {
        Self::set([SetPart::run(Term::<Any>::blank())]).ok()
    }

    /// This pattern as it says which values it could match, whatever a rule
    /// holds of its variables. A variable each item of a run is matched by
    /// holds the tuple of what it took, so its type is none of an item, and an
    /// item is matched without it ([`Self::every`]). A set is any set: which
    /// of its members a part holds is settled among the parts.
    pub(crate) fn of_any_members(&self) -> Pattern {
        match self {
            Pattern::Term(term) => Pattern::Term(term.clone()),
            Pattern::Map(map) => Pattern::Map(MapPattern(Shared::new(HeldMap {
                entries: map
                    .0
                    .entries
                    .iter()
                    .map(|(key, part)| (key.clone(), part.of_any_members()))
                    .collect(),
                rest: map.0.rest.clone(),
            }))),
            Pattern::List(list) => Pattern::List(ListPattern(Shared::new(HeldList {
                tuple: list.0.tuple,
                items: list.0.items.iter().map(Pattern::of_any_members).collect(),
                run: list.0.run.as_ref().map(|run| Run {
                    taken: run.taken.clone(),
                    each: run
                        .each
                        .as_ref()
                        .map(|each| each.untyped().of_any_members()),
                    of_shape: true,
                    after: run.after.iter().map(Pattern::of_any_members).collect(),
                }),
            }))),
            Pattern::Set(_) => Self::any_set().unwrap_or_else(|| self.clone()),
        }
    }

    /// The leaf this pattern is, when it is one.
    pub fn as_term(&self) -> Option<&Term<Any>> {
        match self {
            Pattern::Term(term) => Some(term),
            _ => None,
        }
    }

    /// The variable's name, when this pattern is a named variable.
    pub fn name(&self) -> Option<&str> {
        self.as_term().and_then(Term::name)
    }

    /// An equality between this pattern and `other`: where one side is
    /// bound the other is inferred from it, a map or a list by
    /// taking the value apart.
    ///
    /// ```no_run
    /// # use dialog_query::{Pattern, Term, types::Any};
    /// # fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// // ?note is the map of ?title under "title" and ?body under "body".
    /// let premise = Pattern::map([
    ///     ("title".to_string(), Term::<Any>::var("title")),
    ///     ("body".to_string(), Term::<Any>::var("body")),
    /// ])?
    /// .is(Term::<Any>::var("note"));
    /// # let _ = premise;
    /// # Ok(())
    /// # }
    /// ```
    pub fn is(self, other: impl Into<Pattern>) -> Premise {
        Premise::from(Constraint::Equality(Equality::between(self, other)))
    }

    /// The pattern of a set parted into `parts`: each written alone one
    /// member ([`SetPart::one`]), each run every member that fits it
    /// ([`SetPart::run`]). Refuses two parts that can hold one member
    /// with neither the more specific.
    pub fn set(parts: impl IntoIterator<Item = SetPart>) -> Result<Self, SetPatternError> {
        SetPattern::new(parts).map(Pattern::Set)
    }

    /// Whether this pattern is a map, a tuple, a list or a set.
    pub fn is_composite(&self) -> bool {
        !matches!(self, Pattern::Term(_))
    }

    /// Every leaf of this pattern, a rest and a run among them, in the
    /// order they are written in.
    pub fn terms(&self) -> Vec<&Term<Any>> {
        let mut terms = Vec::new();
        self.collect(&mut terms);
        terms
    }

    /// Every leaf of this pattern with how deep in it the leaf stands.
    pub(crate) fn depths(&self) -> Vec<LeafDepth<'_>> {
        let mut leaves = Vec::new();
        self.collect_depths(0, &mut leaves);
        leaves
    }

    fn collect_depths<'a>(&'a self, depth: usize, leaves: &mut Vec<LeafDepth<'a>>) {
        // Each part of the pattern, and whether it matches every member of a
        // run: each variable of it then holds a tuple of what it took, which
        // is one deeper than what it took of a member.
        let mut inner: Vec<(&Pattern, bool)> = Vec::new();
        let mut rests: Vec<&Term<Any>> = Vec::new();
        match self {
            Pattern::Term(term) => {
                leaves.push(LeafDepth {
                    term,
                    builds: depth,
                    takes: depth,
                });
                return;
            }
            Pattern::Map(map) => {
                inner.extend(map.0.entries.iter().map(|(_, pattern)| (pattern, false)));
                rests.extend(map.0.rest.as_ref());
            }
            Pattern::List(list) => {
                inner.extend(list.0.items.iter().map(|pattern| (pattern, false)));
                match list.each() {
                    Some(each) => inner.push((each, true)),
                    None => rests.extend(list.run()),
                }
                inner.extend(list.after().iter().map(|pattern| (pattern, false)));
            }
            Pattern::Set(set) => {
                for part in set.parts() {
                    match (part.is_run(), part.pattern()) {
                        // What a run takes of a set is a set itself.
                        (true, Pattern::Term(term)) => rests.push(term),
                        (run, pattern) => inner.push((pattern, run)),
                    }
                }
            }
        }
        for (pattern, every) in inner {
            let first = leaves.len();
            pattern.collect_depths(depth + 1, leaves);
            if every {
                for leaf in &mut leaves[first..] {
                    leaf.takes -= 1;
                }
            }
        }
        leaves.extend(rests.into_iter().map(|term| LeafDepth {
            term,
            builds: depth + 1,
            takes: depth,
        }));
    }

    fn collect<'a>(&'a self, terms: &mut Vec<&'a Term<Any>>) {
        match self {
            Pattern::Term(term) => terms.push(term),
            Pattern::Map(map) => {
                for (_, pattern) in &map.0.entries {
                    pattern.collect(terms);
                }
                terms.extend(map.0.rest.as_ref());
            }
            Pattern::List(list) => {
                for pattern in &list.0.items {
                    pattern.collect(terms);
                }
                match list.each() {
                    Some(each) => each.collect(terms),
                    None => terms.extend(list.run()),
                }
                for pattern in list.after() {
                    pattern.collect(terms);
                }
            }
            Pattern::Set(set) => {
                for part in set.parts() {
                    part.pattern().collect(terms);
                }
            }
        }
    }

    /// The variables that stand after `...` in a tuple of this pattern, each
    /// of which is one tuple where the pattern takes a value apart.
    pub(crate) fn tuple_runs<'a>(&'a self, runs: &mut Vec<&'a str>) {
        match self {
            Pattern::Map(map) => {
                for (_, pattern) in &map.0.entries {
                    pattern.tuple_runs(runs);
                }
            }
            Pattern::List(list) => {
                for pattern in list.0.items.iter().chain(list.after()) {
                    pattern.tuple_runs(runs);
                }
                if list.is_tuple() && list.each().is_none() {
                    runs.extend(list.run().and_then(Term::name));
                }
            }
            Pattern::Term(_) | Pattern::Set(_) => {}
        }
    }

    /// Whether this pattern holds a set that takes members after `...` into a
    /// variable ([`SetPattern::gathered`]).
    pub(crate) fn gathers_sets(&self) -> bool {
        match self {
            Pattern::Term(_) => false,
            Pattern::Map(map) => (map.0.entries.iter()).any(|(_, part)| part.gathers_sets()),
            Pattern::List(list) => {
                let mut parts = list.0.items.iter().chain(list.after());
                parts.any(Pattern::gathers_sets)
            }
            Pattern::Set(set) => set.gathered().is_some(),
        }
    }

    /// Add to `runs` the variables after `...` in each set of this pattern
    /// that takes members into one.
    pub(crate) fn set_runs<'a>(&'a self, runs: &mut Vec<&'a str>) {
        self.replaced_sets(&mut |set| {
            runs.extend(set.gathered().into_iter().flatten());
            None
        });
    }

    /// This pattern with each set that takes members into variables, all of
    /// them among `known`, the set of what its parts are ([`SetPattern::of`]):
    /// the value it builds, which a tuple after `...` gives its items to as a
    /// set gives its members. The variables of those sets are added to `waits`.
    pub(crate) fn of_known_parts(
        &self,
        known: &HashSet<String>,
        waits: &mut Vec<String>,
    ) -> Pattern {
        self.replaced_sets(&mut |set| {
            let runs = set.gathered()?;
            let mut names = runs;
            names.extend(
                set.parts()
                    .iter()
                    .flat_map(|part| part.pattern().variables()),
            );
            names.sort_unstable();
            names.dedup();
            if !names.iter().all(|name| known.contains(*name)) {
                return None;
            }
            waits.extend(names.into_iter().map(String::from));
            Some(Pattern::set_of(set.parts().iter().cloned()))
        })
    }

    /// This pattern with each set that takes members into `run` taking them
    /// into a variable of its own, which `named` gives for the one written. A
    /// set that takes members into another is any value.
    pub(crate) fn leaving(
        &self,
        run: &str,
        named: &mut impl FnMut(&Term<Any>) -> Term<Any>,
    ) -> Pattern {
        self.replaced_sets(&mut |set| {
            let runs = set.gathered()?;
            if !runs.contains(&run) {
                return Some(Pattern::Term(Term::blank()));
            }
            let own = set.parts().iter().map(|part| match part.pattern() {
                Pattern::Term(term) if part.is_run() && term.name() == Some(run) => {
                    SetPart::run(named(term))
                }
                _ => part.clone(),
            });
            // Another name for a run leaves the parts as distinct as they were.
            Pattern::set(own).ok()
        })
    }

    /// The constants written beside `run` in the one set of this pattern that
    /// takes members into it and nothing else. `None` where there is no such
    /// set or a second one, and where one of its members is no constant.
    pub(crate) fn beside_run(&self, run: &str) -> Option<Vec<Value>> {
        let mut found: Vec<Option<Vec<Value>>> = Vec::new();
        self.replaced_sets(&mut |set| {
            let runs = set.gathered()?;
            if runs.contains(&run) {
                let ones = set.ones().map(Pattern::as_value);
                found.push((runs.len() == 1).then(|| ones.collect()).flatten());
            }
            None
        });
        match found.as_mut_slice() {
            [beside] => beside.take(),
            _ => None,
        }
    }

    /// This pattern with what `named` gives in the place of each set that is
    /// only built ([`SetPattern::is_built`]) and holds a variable.
    pub(crate) fn naming_built_sets(
        &self,
        named: &mut impl FnMut(Pattern) -> Term<Any>,
    ) -> Pattern {
        self.replaced_sets(&mut |set| {
            let whole = Pattern::Set(set.clone());
            let built = set.is_built() && !whole.is_constant();
            built.then(|| Pattern::Term(named(whole)))
        })
    }

    /// This pattern with each set that takes members into variables any value.
    pub(crate) fn without_gathered_sets(&self) -> Pattern {
        self.replaced_sets(&mut |set| set.gathered().map(|_| Pattern::Term(Term::blank())))
    }

    /// This pattern with what `replaced` gives for a set in the place of it.
    /// The pattern each item of a run is taken by stays as it is: its
    /// variables hold the tuples of what it takes.
    fn replaced_sets<'a>(
        &'a self,
        replaced: &mut impl FnMut(&'a SetPattern) -> Option<Pattern>,
    ) -> Pattern {
        match self {
            Pattern::Term(_) => self.clone(),
            Pattern::Map(map) => {
                let mut entries = Vec::with_capacity(map.0.entries.len());
                for (key, part) in &map.0.entries {
                    entries.push((key.clone(), part.replaced_sets(replaced)));
                }
                Pattern::Map(MapPattern(Shared::new(HeldMap {
                    entries,
                    rest: map.0.rest.clone(),
                })))
            }
            Pattern::List(list) => {
                let mut items = Vec::with_capacity(list.0.items.len());
                for part in &list.0.items {
                    items.push(part.replaced_sets(replaced));
                }
                let run = list.0.run.as_ref().map(|run| {
                    let mut after = Vec::with_capacity(run.after.len());
                    for part in &run.after {
                        after.push(part.replaced_sets(replaced));
                    }
                    Run {
                        after,
                        ..run.clone()
                    }
                });
                Pattern::List(ListPattern(Shared::new(HeldList {
                    tuple: list.0.tuple,
                    items,
                    run,
                })))
            }
            Pattern::Set(set) => replaced(set).unwrap_or_else(|| self.clone()),
        }
    }

    /// Every leaf of this pattern beside its place: what tells one place
    /// of the pattern from another, whatever its variables are called.
    ///
    /// A leaf's place is its number among the leaves ([`Self::terms`]),
    /// but inside the set of what its parts are ([`SetPattern::of`]).
    /// Such a set keeps its parts by how each is written, names among it,
    /// so another naming puts `#{?a ?b}` in another order. Its parts are
    /// told apart by what they are with no variable named, and those that
    /// are then alike share their places.
    pub(crate) fn places(&self) -> Vec<(String, &Term<Any>)> {
        let placed = self.placed().into_iter();
        placed.map(|leaf| (leaf.place, leaf.term)).collect()
    }

    /// Every leaf beside its place ([`Self::places`]) and the parts of built
    /// sets it is in, which say what leaves of one place belong together.
    pub(crate) fn placed(&self) -> Vec<Placed<'_>> {
        let mut placed = Vec::new();
        self.place("", &[], &mut 0, &mut placed);
        placed
    }

    fn place<'a>(
        &'a self,
        within: &str,
        parts: &[(String, usize)],
        next: &mut usize,
        placed: &mut Vec<Placed<'a>>,
    ) {
        let leaf = |term: &'a Term<Any>, next: &mut usize, placed: &mut Vec<Placed<'a>>| {
            placed.push(Placed {
                place: format!("{within}{next}"),
                parts: parts.to_vec(),
                term,
            });
            *next += 1;
        };
        match self {
            Pattern::Term(term) => leaf(term, next, placed),
            Pattern::Map(map) => {
                for (_, pattern) in &map.0.entries {
                    pattern.place(within, parts, next, placed);
                }
                if let Some(rest) = map.rest() {
                    leaf(rest, next, placed);
                }
            }
            Pattern::List(list) => {
                for pattern in &list.0.items {
                    pattern.place(within, parts, next, placed);
                }
                match (list.each(), list.run()) {
                    (Some(each), _) => each.place(within, parts, next, placed),
                    (None, Some(run)) => leaf(run, next, placed),
                    (None, None) => {}
                }
                for pattern in list.after() {
                    pattern.place(within, parts, next, placed);
                }
            }
            Pattern::Set(set) if set.is_built() => {
                let at = *next;
                *next += 1;
                for (kind, part) in set.kinds() {
                    let within = format!("{within}{at}/{kind}.");
                    // A part is told from every other of the pattern by the
                    // first leaf that can be in it.
                    let mut parts = parts.to_vec();
                    parts.push((within.clone(), placed.len()));
                    part.pattern().place(&within, &parts, &mut 0, placed);
                }
            }
            Pattern::Set(set) => {
                for part in set.parts() {
                    part.pattern().place(within, parts, next, placed);
                }
            }
        }
    }

    /// The names of the variables inside this pattern, each once, in
    /// the order they are first written in.
    pub fn variables(&self) -> Vec<&str> {
        let mut names: Vec<&str> = Vec::new();
        for term in self.terms() {
            if let Some(name) = term.name()
                && !names.contains(&name)
            {
                names.push(name);
            }
        }
        names
    }

    /// Whether this pattern holds a blank: a place that matches any
    /// value and binds nothing, so the pattern cannot be built.
    pub fn has_blank(&self) -> bool {
        match self {
            Pattern::Term(term) => term.is_blank(),
            _ => self.terms().into_iter().any(Term::is_blank) || self.unsized_run(),
        }
    }

    /// Whether a run inside this pattern is a pattern that names no
    /// variable: no row says how many items it is, so, like a blank, it
    /// matches and is never built.
    fn unsized_run(&self) -> bool {
        match self {
            Pattern::Term(_) => false,
            Pattern::Map(map) => map.0.entries.iter().any(|(_, part)| part.unsized_run()),
            Pattern::List(list) => {
                list.0.items.iter().any(Pattern::unsized_run)
                    || list.after().iter().any(Pattern::unsized_run)
                    || list
                        .each()
                        .is_some_and(|each| each.unsized_run() || each.variables().is_empty())
            }
            Pattern::Set(set) => set.unsized_run(),
        }
    }

    /// Whether this pattern holds no variable, and so is one value.
    pub fn is_constant(&self) -> bool {
        match self {
            Pattern::Term(term) => term.is_constant(),
            _ => self.terms().into_iter().all(Term::is_constant) && !self.unsized_run(),
        }
    }

    /// Whether every variable inside this pattern is bound in `env`, so
    /// the pattern is a value there. A pattern that holds a blank never
    /// is.
    pub fn is_bound(&self, env: &Environment) -> bool {
        match self {
            Pattern::Term(term) => term.is_bound(env),
            _ => self.terms().into_iter().all(|term| term.is_bound(env)) && !self.unsized_run(),
        }
    }

    /// Adds the names of the variables inside this pattern to `env`.
    pub fn bind(&self, env: &mut Environment) {
        match self {
            Pattern::Term(term) => term.bind(env),
            _ => {
                for term in self.terms() {
                    term.bind(env);
                }
            }
        }
    }

    /// This pattern with every leaf, rest and run replaced by what `f`
    /// gives for it.
    pub fn map_terms(&self, f: &impl Fn(&Term<Any>) -> Term<Any>) -> Pattern {
        match self {
            Pattern::Term(term) => Pattern::Term(f(term)),
            Pattern::Map(map) => Pattern::Map(MapPattern(Shared::new(HeldMap {
                entries: map
                    .0
                    .entries
                    .iter()
                    .map(|(key, pattern)| (key.clone(), pattern.map_terms(f)))
                    .collect(),
                rest: map.0.rest.as_ref().map(f),
            }))),
            Pattern::List(list) => Pattern::List(ListPattern(Shared::new(HeldList {
                tuple: list.0.tuple,
                items: list.0.items.iter().map(|item| item.map_terms(f)).collect(),
                run: list.0.run.as_ref().map(|run| Run {
                    taken: match run.each {
                        Some(_) => run.taken.clone(),
                        None => f(&run.taken),
                    },
                    each: run.each.as_ref().map(|each| each.map_terms(f)),
                    of_shape: run.of_shape,
                    after: run.after.iter().map(|item| item.map_terms(f)).collect(),
                }),
            }))),
            Pattern::Set(set) => Pattern::Set(set.map_terms(f)),
        }
    }

    /// Whether this pattern, a member of a map, is a variable or a blank of
    /// a kind that may be absent: a member the map may not hold. A rule that
    /// uses the variable once holds a blank in its place.
    fn optional_member(&self) -> Option<&Term<Any>> {
        match self {
            Pattern::Term(term @ Term::Variable { .. }) if term.is_optional() => Some(term),
            _ => None,
        }
    }

    /// Collect into `found` the variable of every optional member of a
    /// map in this pattern, and of a list's last item that may be absent, at
    /// any depth.
    pub(crate) fn optional_members(&self, found: &mut HashSet<String>) {
        match self {
            Pattern::Term(_) => {}
            Pattern::Map(map) => {
                for (_, part) in &map.0.entries {
                    match part.optional_member().and_then(Term::name) {
                        Some(name) => {
                            found.insert(name.to_string());
                        }
                        None => part.optional_members(found),
                    }
                }
            }
            Pattern::List(list) => {
                // A variable of a pattern each item of a run matches holds
                // what it took of all of them, and so is never absent.
                for part in list.0.items.iter().chain(list.after()) {
                    part.optional_members(found);
                }
                found.extend(
                    list.optional_last()
                        .and_then(Term::name)
                        .map(str::to_string),
                );
            }
            // Nor is a variable of a pattern of a run of members.
            Pattern::Set(set) => {
                for part in set.ones() {
                    part.optional_members(found);
                }
            }
        }
    }

    /// Whether this pattern, a member of a map, is an optional member
    /// that `row` binds absent.
    fn absent_member(&self, row: &Match) -> bool {
        self.optional_member()
            .is_some_and(|term| matches!(row.lookup(term), Ok(Binding::Absent)))
    }

    /// The value this pattern is under `row`: `None` while a variable
    /// inside it has no value there, where it holds a blank, and where
    /// its parts make no value (a rest that is not a map, or one that
    /// holds a key the pattern names). A member of a map whose variable
    /// is absent in `row`, and of a kind that may be (an optional
    /// member), is left out of the map, and so is the last item of a list
    /// ([`ListPattern::optional_last`]); absent anywhere else, a variable
    /// makes no value.
    ///
    /// A variable of a refined type that reads some numbers as others
    /// ([`reads_several`]), a member of a `natural:8`
    /// field, is built as its value read through the type: the whole
    /// number below. The record holds
    /// what the member's type reads, however the variable was bound.
    pub fn build(&self, row: &Match) -> Option<Value> {
        self.build_to(row, largest(false)).ok()
    }

    /// [`build`](Self::build), for a row of a rule on a cycle that makes
    /// values: `Err` where the value is too large or nests too deep, which
    /// ends the recursion. For any other row it makes no value there
    /// either, and says which limit it met.
    pub(crate) fn make(&self, row: &Match) -> Result<Made, EvaluationError> {
        match self.build_to(row, largest(row.is_bounded())) {
            Ok(value) => Ok(Made::Value(value)),
            Err(Unmade::Outgrown(_)) if row.is_bounded() => Err(outgrown()),
            Err(Unmade::Outgrown(limit)) => Ok(Made::Outgrown(limit)),
            Err(Unmade::NoValue) => Ok(Made::Nothing),
        }
    }

    /// The limit this pattern is past whatever its variables are bound to:
    /// by the maps, lists and sets written in it, and the constants in
    /// them. Such a pattern is a value of no row.
    pub(crate) fn never_made(&self) -> Option<ValueLimit> {
        match self.outline(&mut largest(false)) {
            Err(Unmade::Outgrown(limit)) => Some(limit),
            _ => None,
        }
    }

    /// The least value this pattern is of: each variable a value that nests
    /// nothing, and each run empty.
    fn outline(&self, room: &mut usize) -> Result<CompositePart, Unmade> {
        let parts = |patterns: &[Pattern], room: &mut usize| {
            patterns
                .iter()
                .map(|pattern| pattern.outline(room))
                .collect::<Result<Vec<_>, _>>()
        };
        match self {
            Pattern::Term(Term::Constant(value)) => {
                *room = room
                    .checked_sub(weight(value))
                    .ok_or(Unmade::Outgrown(ValueLimit::Size))?;
                Ok(CompositePart::Value(value.clone()))
            }
            Pattern::Term(Term::Variable { .. }) => Ok(CompositePart::Value(Value::Boolean(true))),
            Pattern::Map(map) => {
                let entries = map
                    .0
                    .entries
                    .iter()
                    .map(|(key, pattern)| Ok((Cow::Borrowed(key), pattern.outline(room)?)))
                    .collect::<Result<Vec<(Cow<'_, Value>, _)>, Unmade>>()?;
                Ok(CompositePart::Draft(CompositeDraft::map(entries)?))
            }
            Pattern::List(list) => {
                let mut items = parts(&list.0.items, room)?;
                items.extend(parts(list.after(), room)?);
                Ok(CompositePart::Draft(CompositeDraft::tuple(items)?))
            }
            Pattern::Set(set) => {
                let members = set.parts().iter().filter(|part| !part.is_run());
                let members = members
                    .map(|part| part.pattern().outline(room))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(CompositePart::Draft(CompositeDraft::tuple(members)?))
            }
        }
    }

    /// [`build`](Self::build), of parts that weigh no more than `limit`.
    ///
    /// What a nested composite weighs is only known by writing it, so the
    /// parts are weighed only where the buffers they are in are more than
    /// `limit`.
    fn build_to(&self, row: &Match, limit: usize) -> Result<Value, Unmade> {
        match self.build_within(row, &mut Room::roughly(limit)) {
            Err(Unmade::Outgrown(_)) => self.build_within(row, &mut Room::exactly(limit)),
            built => built,
        }
    }

    /// [`build`](Self::build), of parts that there is `room` for.
    fn build_within(&self, row: &Match, room: &mut Room) -> Result<Value, Unmade> {
        // A pattern a variable of which has no value yet is no value,
        // and is asked for one each time its premise is tried: said
        // here before any part of it is put together.
        if !self.built_by(row) {
            return Err(Unmade::NoValue);
        }
        let value = match self.draft(row, room)? {
            CompositePart::Value(value) => value,
            // Written once, whatever nests in it: a map built of built
            // maps would read each back and write it again at every
            // level above it.
            CompositePart::Draft(draft) => Value::Composite(draft.build()?),
        };
        // A set pattern says which members each of its parts holds. A
        // set put together from what a row binds may part another way,
        // a run holding a member that is another part's: it is then no
        // value of the pattern, which would not bind the row taking it
        // apart.
        if self.holds_set() && !matches!(self.take_apart(&value, &mut row.clone()), Ok(true)) {
            return Err(Unmade::NoValue);
        }
        Ok(value)
    }

    /// Whether this pattern is, or holds, a set pattern that is not one
    /// value.
    fn holds_set(&self) -> bool {
        match self {
            Pattern::Term(_) => false,
            Pattern::Map(map) => map.0.entries.iter().any(|(_, part)| part.holds_set()),
            Pattern::List(list) => {
                list.0.items.iter().any(Pattern::holds_set)
                    || list.after().iter().any(Pattern::holds_set)
                    || list.each().is_some_and(Pattern::holds_set)
            }
            // The set of what its parts are parts nothing.
            Pattern::Set(set) if set.is_built() => {
                set.parts().iter().any(|part| part.pattern().holds_set())
            }
            Pattern::Set(_) => !self.is_constant(),
        }
    }

    /// Whether this pattern is, or holds, the set of what its parts are
    /// ([`SetPattern::of`]) with a variable in it: a value is built of
    /// it, and no value is taken apart by it.
    pub fn builds_only(&self) -> bool {
        match self {
            Pattern::Term(_) => false,
            Pattern::Map(map) => map.0.entries.iter().any(|(_, part)| part.builds_only()),
            Pattern::List(list) => {
                list.0.items.iter().any(Pattern::builds_only)
                    || list.after().iter().any(Pattern::builds_only)
                    || list.each().is_some_and(Pattern::builds_only)
            }
            Pattern::Set(set) => {
                (set.is_built() && !self.is_constant())
                    || set.parts().iter().any(|part| part.pattern().builds_only())
            }
        }
    }

    /// The set of what `parts` are ([`SetPattern::of`]): what a rule
    /// concludes or writes. No part is checked against another.
    pub fn set_of(parts: impl IntoIterator<Item = SetPart>) -> Self {
        Pattern::Set(SetPattern::of(parts))
    }

    /// The value the leaf `term` is under `row`.
    fn leaf(term: &Term<Any>, row: &Match) -> Option<Value> {
        match term {
            Term::Constant(value) => Some(value.clone()),
            Term::Variable {
                name: Some(name), ..
            } => {
                let value = row.value_of(name).cloned()?;
                match reading_apart(term) {
                    Some(kind) => kind.view(value),
                    None => Some(value),
                }
            }
            Term::Variable { name: None, .. } => None,
        }
    }

    /// [`Self::leaf`], taking what the value weighs from `room`.
    fn leaf_within(term: &Term<Any>, row: &Match, room: &mut Room) -> Result<Value, Unmade> {
        let value = Self::leaf(term, row).ok_or(Unmade::NoValue)?;
        match room.take(&value) {
            true => Ok(value),
            false => Err(Unmade::Outgrown(ValueLimit::Size)),
        }
    }

    /// Whether every leaf of this pattern has a value under `row`: a
    /// constant, or a variable bound to one. A member of a map, or the last
    /// item of a list, that is absent, and may be, needs none. What [`Self::build`] cannot make
    /// a value of for another reason (a rest that is not a map) passes
    /// here and is refused there.
    fn built_by(&self, row: &Match) -> bool {
        let bound = |term: &Term<Any>| match term {
            Term::Constant(_) => true,
            Term::Variable {
                name: Some(name), ..
            } => row.value_of(name).is_some(),
            Term::Variable { name: None, .. } => false,
        };
        match self {
            Pattern::Term(term) => bound(term),
            Pattern::Map(map) => {
                map.0
                    .entries
                    .iter()
                    .all(|(_, pattern)| pattern.absent_member(row) || pattern.built_by(row))
                    && map.0.rest.as_ref().is_none_or(bound)
            }
            Pattern::List(list) => {
                (list.held_items(row).iter()).all(|pattern| pattern.built_by(row))
                    && match list.each() {
                        Some(each) => {
                            let terms = each.terms();
                            terms.iter().any(|term| term.name().is_some())
                                && terms.into_iter().all(bound)
                        }
                        None => list.run().is_none_or(bound),
                    }
                    && list.after().iter().all(|pattern| pattern.built_by(row))
            }
            Pattern::Set(set) => set.built_by(row),
        }
    }

    /// What this pattern is under `row`, a map or a list not yet
    /// written: [`Self::build`] writes the whole of it once. There is
    /// `room` for its parts.
    fn draft(&self, row: &Match, room: &mut Room) -> Result<CompositePart, Unmade> {
        match self {
            Pattern::Term(term) => Self::leaf_within(term, row, room).map(CompositePart::Value),
            Pattern::Map(map) => {
                let mut entries: Vec<(Cow<'_, Value>, CompositePart)> =
                    Vec::with_capacity(map.0.entries.len());
                for (key, pattern) in &map.0.entries {
                    // A member whose variable is absent, and may be, is
                    // left out: the record does not hold it.
                    if pattern.absent_member(row) {
                        continue;
                    }
                    entries.push((Cow::Borrowed(key), pattern.draft(row, room)?));
                }
                if let Some(rest) = map.0.rest.as_ref() {
                    let Value::Composite(others) = Self::leaf_within(rest, row, room)? else {
                        return Err(Unmade::NoValue);
                    };
                    if !others.is_map() || entries.iter().any(|(key, _)| others.has(key)) {
                        return Err(Unmade::NoValue);
                    }
                    let own = CompositeDraft::map(entries)?;
                    return Ok(CompositePart::Draft(own.followed_by(&others)?));
                }
                Ok(CompositePart::Draft(CompositeDraft::map(entries)?))
            }
            Pattern::List(list) => {
                let drafted = |items: Vec<CompositePart>| match list.0.tuple {
                    true => CompositeDraft::tuple(items),
                    false => CompositeDraft::list(items),
                };
                let mut items = Vec::with_capacity(list.0.items.len() + list.after().len());
                for pattern in list.held_items(row) {
                    items.push(pattern.draft(row, room)?);
                }
                let mut run = None;
                if let Some(each) = list.each() {
                    items.extend(each.repeated(row, room)?);
                } else if let Some(term) = list.run() {
                    let Value::Composite(others) = Self::leaf_within(term, row, room)? else {
                        return Err(Unmade::NoValue);
                    };
                    // A tuple takes the members of a set in the order the
                    // set keeps them.
                    if others.is_set() && list.is_tuple() {
                        items.extend(others.items().map(CompositePart::Value));
                    } else if others.kind() != list.kind() {
                        return Err(Unmade::NoValue);
                    } else {
                        run = Some(drafted(take(&mut items))?.followed_by(&others)?);
                    }
                }
                for pattern in list.after() {
                    items.push(pattern.draft(row, room)?);
                }
                let last = drafted(items)?;
                Ok(CompositePart::Draft(match run {
                    Some(run) => run.followed_by(last)?,
                    None => last,
                }))
            }
            Pattern::Set(set) => Ok(CompositePart::Draft(CompositeDraft::set(
                set.members(row, room)?,
            )?)),
        }
    }

    /// This pattern with no leaf typed: what one item of a run is
    /// matched and built by, where the types its variables carry are
    /// those of the tuples they hold.
    fn untyped(&self) -> Pattern {
        self.map_terms(&|term| match term {
            Term::Variable {
                name: Some(name), ..
            } => Term::var(name.to_string()),
            Term::Variable { name: None, .. } => Term::blank(),
            constant => constant.clone(),
        })
    }

    /// The items this pattern, each item of a run, is under `row`: the
    /// pattern built once for every place of the tuples its variables
    /// hold. No value where it names no variable, one of them holds no
    /// tuple, or two hold tuples of different lengths.
    fn repeated(&self, row: &Match, room: &mut Room) -> Result<Vec<CompositePart>, Unmade> {
        let names = self.variables();
        let mut held = Vec::with_capacity(names.len());
        for name in &names {
            let Value::Composite(list) = row.value_of(name).ok_or(Unmade::NoValue)? else {
                return Err(Unmade::NoValue);
            };
            if list.kind() != CompositeKind::Tuple {
                return Err(Unmade::NoValue);
            }
            held.push(list.items());
        }
        let count = match names.first().and_then(|name| row.value_of(name)) {
            Some(Value::Composite(list)) => list.len(),
            _ => return Err(Unmade::NoValue),
        };
        let each = self.untyped();
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            let mut one = Match::new();
            for (name, values) in names.iter().zip(held.iter_mut()) {
                let value = values.next().ok_or(Unmade::NoValue)?;
                one.bind(&Term::var(name.to_string()), value)
                    .map_err(|_| Unmade::NoValue)?;
            }
            items.push(each.draft(&one, room)?);
        }
        // A list longer than the first is of another length.
        if held.iter_mut().any(|values| values.next().is_some()) {
            return Err(Unmade::NoValue);
        }
        Ok(items)
    }

    /// Match every one of `items` against this pattern, each item of a
    /// run, and bind each of its variables in `row` to the tuple of what
    /// it took of each. `Ok(false)` where an item does not match, a
    /// variable took nothing of one, or a variable is bound to another
    /// value already.
    fn every(
        &self,
        items: impl Iterator<Item = Value>,
        row: &mut Match,
    ) -> Result<bool, EvaluationError> {
        let names = self.variables();
        let each = self.untyped();
        let mut taken: Vec<Vec<Value>> = names.iter().map(|_| Vec::new()).collect();
        for item in items {
            let mut one = Match::new();
            if !each.take_apart(&item, &mut one)? {
                return Ok(false);
            }
            for (name, values) in names.iter().zip(taken.iter_mut()) {
                match one.value_of(name) {
                    Some(value) => values.push(value.clone()),
                    None => return Ok(false),
                }
            }
        }
        for (name, values) in names.iter().zip(taken) {
            let Ok(list) = Composite::tuple(values) else {
                return Ok(false);
            };
            if !unify_leaf(&Term::var(name.to_string()), &Value::Composite(list), row) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The value this pattern is, when it holds no variable.
    pub fn as_value(&self) -> Option<Value> {
        self.is_constant()
            .then(|| self.build(&Match::new()))
            .flatten()
    }

    /// Take `value` apart by this pattern, binding the variables inside
    /// it in `row`. `Ok(false)` when the value does not match: it is not
    /// of this shape, a constant differs, or a variable is already
    /// bound to something else. `row` may then hold some of the
    /// bindings, so match into a copy.
    ///
    /// Matching refuses nothing today: every composite this release
    /// reads it can take apart, and the `Err` is kept for a part that a
    /// later one cannot.
    pub fn unify(&self, value: &Value, row: &mut Match) -> Result<bool, EvaluationError> {
        match self {
            Pattern::Term(term) => Ok(unify_leaf(term, value, row)),
            _ => self.take_apart(value, row),
        }
    }

    /// `value` as this pattern reads it, or `None` where it is no value of
    /// the pattern: each leaf the value its type reads there
    /// ([`Kind::view`]), so `{n: _}` of a natural reads a record of 4.3 as
    /// one of 4, as a scan of a field of that type does. What a rest or a
    /// run takes, and a set, stays as it is.
    ///
    /// [`Kind::view`]: crate::Type::view
    pub(crate) fn reading(&self, value: &Value) -> Result<Option<Value>, EvaluationError> {
        if !self.unify(value, &mut Match::new())? {
            return Ok(None);
        }
        Ok(self.viewed(value))
    }

    /// `value` with each part read by the type the pattern has there, whether
    /// or not the pattern matches it. `None` where a type reads nothing of its
    /// part.
    pub(crate) fn viewed(&self, value: &Value) -> Option<Value> {
        let part = |pattern: Option<&Pattern>, held: Value| match pattern {
            Some(pattern) => pattern.viewed(&held),
            None => Some(held),
        };
        let read = match (self, value) {
            (Pattern::Term(term), _) => {
                return match term.kind() {
                    Some(kind) => kind.view(value.clone()),
                    None => Some(value.clone()),
                };
            }
            (Pattern::Map(map), Value::Composite(composite)) => {
                let entries = composite.entries().map(|(key, held)| {
                    let named = map.0.entries.iter().find(|(name, _)| *name == key);
                    let read = part(named.map(|(_, pattern)| pattern), held)?;
                    Some((key, read))
                });
                Composite::map(entries.collect::<Option<Vec<_>>>()?)
            }
            (Pattern::List(list), Value::Composite(composite)) => {
                let last = composite.len().checked_sub(list.after().len())?;
                let items = composite.items().enumerate().map(|(at, held)| {
                    let named = match at {
                        at if at < list.0.items.len() => list.0.items.get(at),
                        at if at >= last => list.after().get(at - last),
                        _ => list.each(),
                    };
                    part(named, held)
                });
                let items = items.collect::<Option<Vec<_>>>()?;
                match list.0.tuple {
                    true => Composite::tuple(items),
                    false => Composite::list(items),
                }
            }
            _ => return Some(value.clone()),
        };
        // Its parts are no larger than those of the value read, which is one.
        read.ok().map(Value::Composite)
    }

    /// [`Self::unify`] for a pattern inside a map or a list, and for a
    /// map or a list itself. A leaf there matches a part only where it
    /// is the part: a number by the number it is, whatever type it was
    /// given under, since that is the value the pattern builds.
    ///
    /// A scan reads a value through a type: the natural 4, and a
    /// variable typed a natural, read a stored 4.3 as 4. Matched that
    /// way here, `{n: 4}` would match a record that holds 4.3 and build
    /// one that holds 4, and a rule would hold or not by which of its
    /// premises ran first: the one that binds the pattern's variables,
    /// after which the record is built and looked for, or the one that
    /// reads the record, after which it is taken apart.
    ///
    /// A leaf of a refined type that reads some numbers as others
    /// ([`reading_apart`]) matches by the number the type reads, as a scan
    /// of such a field does: the pattern builds that number of what it
    /// binds ([`Self::build`]), and a pin (a blank) is never built.
    fn take_apart(&self, value: &Value, row: &mut Match) -> Result<bool, EvaluationError> {
        let composite = match self {
            Pattern::Term(Term::Constant(constant)) => return Ok(value.same_number(constant)),
            Pattern::Term(term) => {
                let read = reading_apart(term).and_then(|kind| kind.view(value.clone()));
                let read = read.as_ref().unwrap_or(value);
                return Ok(unify_leaf(term, value, row)
                    && term
                        .name()
                        .and_then(|name| row.value_of(name))
                        .is_none_or(|bound| bound.same_number(read)));
            }
            _ => match value {
                Value::Composite(composite) => composite.clone(),
                _ => return Ok(false),
            },
        };
        // The composite is read in place: its length from its head, so a
        // value of another size costs nothing, and a part only where the
        // pattern names it or a variable takes it.
        match (self, composite.kind()) {
            (Pattern::Map(pattern), CompositeKind::Map) => {
                // A map without a rest holds exactly its members, an
                // optional member it may not hold among them.
                let required = pattern
                    .0
                    .entries
                    .iter()
                    .filter(|(_, part)| part.optional_member().is_none())
                    .count();
                if pattern.0.rest.is_none()
                    && !(required..=pattern.0.entries.len()).contains(&composite.len())
                {
                    return Ok(false);
                }
                let mut held = 0;
                for (key, part) in &pattern.0.entries {
                    let values = composite.get(key);
                    let value = match (values.as_slice(), part.optional_member()) {
                        ([value], _) => value,
                        // An optional member the map does not hold.
                        ([], Some(term)) => match absent(term, row)? {
                            true => continue,
                            false => return Ok(false),
                        },
                        _ => return Ok(false),
                    };
                    held += 1;
                    if !part.take_apart(value, row)? {
                        return Ok(false);
                    }
                }
                if pattern.0.rest.is_none() && held != composite.len() {
                    return Ok(false);
                }
                match pattern.0.rest.as_ref() {
                    None | Some(Term::Variable { name: None, .. }) => Ok(true),
                    Some(rest) => {
                        let named = pattern.0.entries.iter().map(|(key, _)| key);
                        // Entries read out of a map make a map: what is
                        // refused here is a map past the encoder's
                        // limits, which the one read already is not.
                        let Some(others) = composite.without(named) else {
                            return Ok(false);
                        };
                        Ok(unify_leaf(rest, &Value::Composite(others), row))
                    }
                }
            }
            (Pattern::List(pattern), kind) if kind == pattern.kind() => {
                let named = pattern.0.items.len();
                let last = pattern.after();
                let held = composite.len();
                // A list that ends before a last item that may be absent.
                if let Some(term) = pattern.optional_last()
                    && held + 1 == named
                {
                    for (part, item) in pattern.0.items.iter().zip(composite.items()) {
                        if !part.take_apart(&item, row)? {
                            return Ok(false);
                        }
                    }
                    return absent(term, row);
                }
                if held < named + last.len() || (pattern.0.run.is_none() && held != named) {
                    return Ok(false);
                }
                // Items are decoded as they are reached, so only the ones
                // the pattern names, and the run only when it is bound.
                let mut items = composite.items();
                for part in &pattern.0.items {
                    let Some(item) = items.next() else {
                        return Ok(false);
                    };
                    if !part.take_apart(&item, row)? {
                        return Ok(false);
                    }
                }
                // The run takes what stands between the first items and
                // the last, which the list ends with.
                let between = held - named - last.len();
                if let Some(each) = pattern.each() {
                    let taken = items.by_ref().take(between);
                    if pattern.0.run.as_ref().is_some_and(|run| run.of_shape) {
                        // A shape binds nothing: each item is asked alone.
                        for item in taken {
                            if !each.take_apart(&item, &mut Match::new())? {
                                return Ok(false);
                            }
                        }
                    } else if !each.every(taken, row)? {
                        return Ok(false);
                    }
                }
                match pattern.run() {
                    _ if pattern.each().is_some() => {}
                    None => return Ok(true),
                    Some(Term::Variable { name: None, .. }) if last.is_empty() => {
                        return Ok(true);
                    }
                    Some(Term::Variable { name: None, .. }) => {
                        if between > 0 {
                            items.nth(between - 1);
                        }
                    }
                    Some(run) => {
                        // Items read out of a tuple make a tuple, and of a
                        // list a list, as above.
                        let Some(others) = composite.between(named, last.len()) else {
                            return Ok(false);
                        };
                        if !unify_leaf(run, &Value::Composite(others), row) {
                            return Ok(false);
                        }
                        if between > 0 && !last.is_empty() {
                            items.nth(between - 1);
                        }
                    }
                }
                for part in last {
                    let Some(item) = items.next() else {
                        return Ok(false);
                    };
                    if !part.take_apart(&item, row)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            (Pattern::Set(pattern), CompositeKind::Set) => pattern.take(&composite, row),
            _ => Ok(false),
        }
    }
}

/// Bind `term`, which a value a pattern takes apart does not hold, absent in
/// `row`: `false` where `row` binds it to a value. One that names nothing, a
/// variable the rule reads nowhere else, binds nothing.
fn absent(term: &Term<Any>, row: &mut Match) -> Result<bool, EvaluationError> {
    if term.is_blank() {
        return Ok(true);
    }
    match row.lookup(term) {
        Ok(Binding::Absent) => {}
        Ok(Binding::Present(_)) => return Ok(false),
        Err(_) => row.bind_absent(term)?,
    }
    Ok(true)
}

/// The type of `term` where it is refined and reads some numbers as
/// others ([`reads_several`]), a member of a `natural:8`
/// field: `None` for every other term, which a pattern builds
/// and matches as the value it is. Borrowed from the term, so a leaf of
/// no type, or of a type with no refinement, costs one match and no
/// call.
#[inline]
fn reading_apart(term: &Term<Any>) -> Option<&Kind> {
    match term {
        Term::Variable {
            descriptor: Any(Some(kind @ Kind::Refined(..))),
            ..
        } if reads_several(kind) => Some(kind),
        _ => None,
    }
}

/// Match a pattern that is a term against a value: a constant by the
/// value it reads as, as a scan matches one, and a variable by binding
/// it, which a variable bound to another value, or typed for another,
/// refuses. A blank binds nothing, and takes only a value its type, where
/// it has one, reads, as a variable of that type does. Inside a map or a
/// list a leaf is matched more narrowly (`Pattern::take_apart`).
fn unify_leaf(term: &Term<Any>, value: &Value, row: &mut Match) -> bool {
    match term {
        Term::Constant(constant) => value == constant || value.reads_as(constant),
        Term::Variable { name: None, .. } => term
            .kind()
            // Only a number is read as another value. What is no number is
            // asked of the type once: a type may hold a shape whose own
            // leaves hold others, and twice at each would double with depth.
            .is_none_or(|kind| {
                kind.admits(value)
                    || (value.data_type().is_number() && kind.view(value.clone()).is_some())
            }),
        variable => row.bind(variable, value.clone()).is_ok(),
    }
}

/// A leaf is the term it holds.
impl PartialEq<Term<Any>> for Pattern {
    fn eq(&self, other: &Term<Any>) -> bool {
        self.as_term() == Some(other)
    }
}

impl From<Term<Any>> for Pattern {
    fn from(term: Term<Any>) -> Self {
        Pattern::Term(term)
    }
}

impl From<&Term<Any>> for Pattern {
    fn from(term: &Term<Any>) -> Self {
        Pattern::Term(term.clone())
    }
}

impl From<Value> for Pattern {
    fn from(value: Value) -> Self {
        Pattern::Term(Term::Constant(value))
    }
}

impl From<MapPattern> for Pattern {
    fn from(map: MapPattern) -> Self {
        Pattern::Map(map)
    }
}

impl From<ListPattern> for Pattern {
    fn from(list: ListPattern) -> Self {
        Pattern::List(list)
    }
}

/// How a pattern is written: `?name` for a variable, `_` for a blank, a
/// constant as its value, `{key: pattern, ...rest}` for a map, `[item,
/// ...run]` for a tuple and `(item, ...run)` for a list. Two patterns
/// written alike are one pattern but for the types their variables
/// declare.
impl fmt::Display for Pattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fn leaf(term: &Term<Any>, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match term {
                Term::Constant(value) => write!(f, "{value:?}"),
                Term::Variable {
                    name: Some(name), ..
                } => write!(f, "?{name}"),
                Term::Variable { name: None, .. } => write!(f, "_"),
            }
        }
        fn rest(first: bool, term: Option<&Term<Any>>, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            let Some(term) = term else {
                return Ok(());
            };
            if !first {
                write!(f, ", ")?;
            }
            write!(f, "...")?;
            leaf(term, f)
        }
        match self {
            Pattern::Term(term) => leaf(term, f),
            Pattern::Map(map) => {
                write!(f, "{{")?;
                for (index, (key, pattern)) in map.0.entries.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{key:?}: {pattern}")?;
                }
                rest(map.0.entries.is_empty(), map.0.rest.as_ref(), f)?;
                write!(f, "}}")
            }
            Pattern::List(list) => {
                let (open, close) = match list.0.tuple {
                    true => ('[', ']'),
                    false => ('(', ')'),
                };
                write!(f, "{open}")?;
                for (index, pattern) in list.0.items.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{pattern}")?;
                }
                match list.each() {
                    Some(each) => {
                        if !list.0.items.is_empty() {
                            write!(f, ", ")?;
                        }
                        write!(f, "...each {each}")?;
                    }
                    None => rest(list.0.items.is_empty(), list.run(), f)?,
                }
                for pattern in list.after() {
                    write!(f, ", {pattern}")?;
                }
                write!(f, "{close}")
            }
            Pattern::Set(set) => {
                write!(f, "#{{")?;
                for (index, part) in set.parts().iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{part}")?;
                }
                write!(f, "}}")
            }
        }
    }
}

/// A pattern as it is written where a parameter stands, in a stored rule
/// body (format 5, see [`body`](crate::rule::body)) and wherever a rule
/// or a query is printed.
///
/// A leaf is written as a [`Term`] is: a variable under `?`, a constant
/// as its value. A map or a list is written under the one key `match`,
/// as a composite value is written for a human reader (see
/// [`Composite`]): a map as its entries, each a pair of a key and a
/// pattern, and a tuple or a list as its items. What takes the entries or the items
/// a pattern does not name stands beside them under `...`:
///
/// ```text
/// {"author": ?who, "pinned": true, ...?others}
///
/// { "match": { "map": [
///     [ { "text:": "author" }, { "?": { "name": "who" } } ],
///     [ { "text:": "pinned" }, { "boolean:": true } ]
///   ], "...": { "?": { "name": "others" } } } }
///
/// [?first, "math", ...?more]
///
/// { "match": { "tuple": [
///     { "?": { "name": "first" } },
///     { "text:": "math" }
///   ], "...": { "?": { "name": "more" } } } }
/// ```
///
/// A list is written as a tuple is, under `list`. Inside a pattern each is
/// `{ "map": .. }`, `{ "tuple": .. }` or `{ "list": .. }` again, with no
/// `match`. A key is any value a map
/// holds as a key, text, a symbol or a number alike, and a constant is
/// written under the name of its type wherever it stands in a pattern.
/// Every pattern is written one way: the entries in the order the map
/// holds them, so one rule is always one body.
impl serde::Serialize for Pattern {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        match self {
            Pattern::Term(term) => term.serialize(serializer),
            composite => {
                let mut written = serializer.serialize_map(Some(1))?;
                written.serialize_entry(MATCH, &Within(composite))?;
                written.end()
            }
        }
    }
}

/// The key a map or a list of patterns is written under where a
/// parameter stands.
const MATCH: &str = "match";
/// The key a map pattern's entries are written under, as a map's are.
const MAP: &str = "map";
/// The key a tuple pattern's items are written under, as a tuple's are.
const TUPLE: &str = "tuple";
/// The key a list pattern's items are written under, as a list's are.
const LIST: &str = "list";
/// The key what takes the rest of a map or of a list is written under.
const REST: &str = "...";
/// The key the last items of a list pattern, which stand after what
/// takes the rest, are written under. A pattern with none is written
/// without it, as it was before a list pattern had any.
const AFTER: &str = "after";

/// The key the pattern each item of a list's run matches is written
/// under, where the run is one: it stands in place of `...`.
const EACH: &str = "each";

/// The key the parts of a set pattern written alone, each one member,
/// are written under, as a set's members are.
const SET: &str = "set";

/// The key the runs of a set pattern, each every member that fits it,
/// are written under: a list of patterns. A pattern with none is
/// written without it.
const RUNS: &str = "runs";

/// The key the parts written alone of the set of what its parts are
/// ([`SetPattern::of`]) are written under, in place of [`SET`]: what a
/// rule concludes, which parts nothing.
const MEMBERS: &str = "members";

/// A pattern as it is written under `match`.
struct Within<'a>(&'a Pattern);

/// A term as it is written under `match`: a constant under the name of
/// its type whoever reads it, where [`Value`] is written bare for a
/// reader that can tell what it is.
struct Leaf<'a>(&'a Term<Any>);

/// A map pattern's entries, each a pair of a key and a pattern.
struct Entries<'a>(&'a MapPattern);

/// Items of a list pattern, its first or its last.
struct Items<'a>(&'a [Pattern]);

impl serde::Serialize for Within<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let rest = match self.0 {
            Pattern::Term(term) => return Leaf(term).serialize(serializer),
            Pattern::Map(map) => map.rest(),
            Pattern::List(list) => list.run(),
            // The parts in the pattern's own order, the ones written
            // alone and then the runs: one pattern is one spelling.
            Pattern::Set(set) => {
                let ones: Vec<Within<'_>> = set.ones().map(Within).collect();
                let runs: Vec<Within<'_>> = set.runs().map(Within).collect();
                let mut written =
                    serializer.serialize_map(Some(1 + usize::from(!runs.is_empty())))?;
                written.serialize_entry(
                    match set.is_built() {
                        true => MEMBERS,
                        false => SET,
                    },
                    &ones,
                )?;
                if !runs.is_empty() {
                    written.serialize_entry(RUNS, &runs)?;
                }
                return written.end();
            }
        };
        let (each, after) = match self.0 {
            Pattern::List(list) => (list.each(), list.after()),
            _ => (None, &[][..]),
        };
        // A run that is a pattern is written under `each`, in place of
        // the blank that stands for what it takes.
        let rest = rest.filter(|_| each.is_none());
        let mut written = serializer.serialize_map(Some(
            1 + usize::from(rest.is_some())
                + usize::from(each.is_some())
                + usize::from(!after.is_empty()),
        ))?;
        match self.0 {
            Pattern::Map(map) => written.serialize_entry(MAP, &Entries(map))?,
            Pattern::List(list) => {
                let key = match list.0.tuple {
                    true => TUPLE,
                    false => LIST,
                };
                written.serialize_entry(key, &Items(list.items()))?
            }
            Pattern::Term(_) | Pattern::Set(_) => {}
        }
        if let Some(rest) = rest {
            written.serialize_entry(REST, &Leaf(rest))?;
        }
        if let Some(each) = each {
            written.serialize_entry(EACH, &Within(each))?;
        }
        if !after.is_empty() {
            written.serialize_entry(AFTER, &Items(after))?;
        }
        written.end()
    }
}

impl serde::Serialize for Entries<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let mut written = serializer.serialize_seq(Some(self.0.entries().len()))?;
        for (key, pattern) in self.0.entries() {
            written.serialize_element(&(Tagged(key), Within(pattern)))?;
        }
        written.end()
    }
}

impl serde::Serialize for Items<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let mut written = serializer.serialize_seq(Some(self.0.len()))?;
        for pattern in self.0 {
            written.serialize_element(&Within(pattern))?;
        }
        written.end()
    }
}

/// A value under the name of its type.
struct Tagged<'a>(&'a Value);

impl serde::Serialize for Tagged<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut written = serializer.serialize_map(Some(1))?;
        written.serialize_entry(&self.0.data_type().uri(), &self.0.untagged())?;
        written.end()
    }
}

impl serde::Serialize for Leaf<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Term::Constant(value) => Tagged(value).serialize(serializer),
            variable => variable.serialize(serializer),
        }
    }
}

/// Reads a pattern as it is written: what is under `match` as a map or
/// a list of patterns, and anything else as a [`Term`] is read.
impl<'de> serde::Deserialize<'de> for Pattern {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        // Read through a value that can be looked into before it is
        // known which of the two it is, as a term is read.
        let raw = buffer(deserializer)?;
        Pattern::read(raw).map_err(D::Error::custom)
    }
}

impl Pattern {
    /// What stands where a parameter does.
    fn read(raw: serde_json::Value) -> Result<Pattern, String> {
        match raw {
            serde_json::Value::Object(mut shape) if shape.contains_key(MATCH) => {
                let within = shape.remove(MATCH).unwrap_or_default();
                if let Some(other) = shape.keys().next() {
                    return Err(format!(
                        "`{other}` stands beside `{MATCH}`, which stands alone"
                    ));
                }
                match Pattern::within(within)? {
                    Pattern::Term(term) => Err(format!(
                        "under `{MATCH}` stands a map, a list or a set of patterns, not the term {}",
                        Pattern::Term(term)
                    )),
                    composite => Ok(composite),
                }
            }
            term => Pattern::term(term).map(Pattern::Term),
        }
    }

    fn term(raw: serde_json::Value) -> Result<Term<Any>, String> {
        Term::from_json(raw).map_err(|error| error.to_string())
    }

    /// What takes the rest of a map or of a list: a term.
    fn rest(raw: serde_json::Value) -> Result<Term<Any>, String> {
        Pattern::term(raw)
    }

    /// A set pattern as it is written, `{ "set": [..], "runs": [..] }`:
    /// the parts written alone and the runs. One whose parts no pattern
    /// can hold together is refused, as it is where a rule is written.
    fn parted(mut shape: serde_json::Map<String, serde_json::Value>) -> Result<Pattern, String> {
        let mut parts = Vec::new();
        let built = shape.contains_key(MEMBERS);
        if built && shape.contains_key(SET) {
            return Err(format!("`{SET}` and `{MEMBERS}` stand together"));
        }
        let ones = match built {
            true => MEMBERS,
            false => SET,
        };
        for (key, run) in [(ones, false), (RUNS, true)] {
            let written = match shape.remove(key) {
                Some(serde_json::Value::Array(written)) => written,
                None if run => continue,
                Some(other) => return Err(format!("under `{key}` stands a list, not {other}")),
                None => return Err(format!("a set pattern says its parts under `{ones}`")),
            };
            if run && written.is_empty() {
                return Err(format!(
                    "under `{RUNS}` stands a list of at least one pattern"
                ));
            }
            for part in written {
                let pattern = Pattern::within(part)?;
                parts.push(match run {
                    true => SetPart::run(pattern),
                    false => SetPart::one(pattern),
                });
            }
        }
        if let Some(other) = shape.keys().next() {
            return Err(format!("`{other}` stands beside `{ones}`"));
        }
        match built {
            true => Ok(Pattern::set_of(parts)),
            false => Pattern::set(parts).map_err(|error| error.to_string()),
        }
    }

    /// What stands under `match`, at any depth: `{ "map": .. }`,
    /// `{ "tuple": .. }`, `{ "list": .. }` or `{ "set": .. }`, each with what takes the
    /// rest beside it, or a term.
    fn within(raw: serde_json::Value) -> Result<Pattern, String> {
        let serde_json::Value::Object(mut shape) = raw else {
            return Pattern::term(raw).map(Pattern::Term);
        };
        if shape.contains_key(SET) || shape.contains_key(MEMBERS) {
            return Pattern::parted(shape);
        }
        let mut kinds = [MAP, TUPLE, LIST]
            .into_iter()
            .filter(|kind| shape.contains_key(*kind));
        let kind = match (kinds.next(), kinds.next()) {
            (Some(kind), None) => kind,
            (Some(one), Some(other)) => {
                return Err(format!("`{one}` and `{other}` stand together"));
            }
            (None, _) => {
                return Pattern::term(serde_json::Value::Object(shape)).map(Pattern::Term);
            }
        };
        let parts = shape.remove(kind).unwrap_or_default();
        let rest = shape.remove(REST).map(Pattern::rest).transpose()?;
        // The pattern each item of a list's run matches stands in place
        // of what takes the run.
        let each = match shape.remove(EACH) {
            None => None,
            Some(_) if kind == MAP => {
                return Err(format!("`{EACH}` stands beside `{kind}`"));
            }
            Some(_) if rest.is_some() => {
                return Err(format!("`{EACH}` and `{REST}` stand together"));
            }
            Some(each) => match Pattern::within(each)? {
                Pattern::Term(Term::Variable { .. }) => {
                    return Err(format!(
                        "under `{EACH}` stands a pattern, and a variable takes a run under `{REST}`"
                    ));
                }
                each => Some(each),
            },
        };
        // The last items of a list stand after what takes its rest, so
        // only beside a list that says what does.
        let after = match shape.remove(AFTER) {
            None => None,
            Some(_) if kind == MAP => {
                return Err(format!("`{AFTER}` stands beside `{kind}`"));
            }
            Some(_) if rest.is_none() && each.is_none() => {
                return Err(format!("`{AFTER}` stands beside `{kind}` without `{REST}`"));
            }
            Some(serde_json::Value::Array(after)) if !after.is_empty() => Some(
                after
                    .into_iter()
                    .map(Pattern::within)
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            Some(after) => {
                return Err(format!(
                    "under `{AFTER}` stands a list of at least one pattern, not {after}"
                ));
            }
        };
        if let Some(other) = shape.keys().next() {
            return Err(format!("`{other}` stands beside `{kind}`"));
        }
        let serde_json::Value::Array(parts) = parts else {
            return Err(format!("under `{kind}` stands a list, not {parts}"));
        };
        if kind != MAP {
            let items = parts
                .into_iter()
                .map(Pattern::within)
                .collect::<Result<Vec<_>, _>>()?;
            let list = match kind == TUPLE {
                true => ListPattern::tuple(items),
                false => ListPattern::new(items),
            };
            let list = match (rest, each) {
                (Some(run), _) => list.with_run(run),
                (None, Some(each)) => list.with_each(each),
                (None, None) => list,
            };
            return Ok(match after {
                Some(after) => list.with_after(after),
                None => list,
            }
            .into());
        }
        let entries = parts
            .into_iter()
            .map(|entry| {
                let serde_json::Value::Array(pair) = entry else {
                    return Err(format!("an entry is a key and a pattern, not {entry}"));
                };
                let [key, part]: [serde_json::Value; 2] =
                    pair.try_into().map_err(|pair: Vec<_>| {
                        format!("an entry is a key and a pattern, not {} parts", pair.len())
                    })?;
                let key = match Pattern::term(key)? {
                    Term::Constant(key) => key,
                    variable => {
                        return Err(format!(
                            "a key is a value, not the variable {}",
                            Pattern::Term(variable)
                        ));
                    }
                };
                Ok((key, Pattern::within(part)?))
            })
            .collect::<Result<Vec<_>, String>>()?;
        let map = MapPattern::new(entries).map_err(|error| error.to_string())?;
        Ok(match rest {
            Some(rest) => map.with_rest(rest),
            None => map,
        }
        .into())
    }
}

static WHOLE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// A composite pattern as a premise is run with it: the variable that
/// stands for the whole value in the premise's own slot, and the
/// pattern that value is built from or taken apart by.
///
/// A premise reads a variable or a constant in each slot. So a premise
/// one of whose parameters is a map or a list runs with a
/// variable there, the whole, and the pattern is applied around it:
/// [`build`] binds the whole from the pattern where the pattern's
/// variables are bound before the premise runs, and `take_apart`
/// matches what the premise bound the whole to against the pattern
/// after it.
#[derive(Debug, Clone, PartialEq)]
pub struct Shape {
    /// The variable standing for the whole value.
    pub whole: Term<Any>,
    /// The pattern of that value.
    pub pattern: Arc<Pattern>,
}

impl Shape {
    /// The variable that stands for the whole of `pattern` wherever it
    /// is written. It is named by how the pattern is written, so two
    /// premises holding one pattern share it: with its variables bound
    /// it is one value in both.
    pub fn whole_of(pattern: &Pattern) -> Term<Any> {
        let named = || Term::var(format!("{pattern}"));
        match pattern {
            Pattern::Map(map) => map.0.whole(named).clone(),
            Pattern::List(list) => list.0.whole(named).clone(),
            Pattern::Term(_) | Pattern::Set(_) => named(),
        }
    }

    /// The shape of `pattern` for one run of a premise. A pattern that
    /// holds a blank is not one value, so each run of each premise
    /// holding it gets a whole of its own, where two premises would
    /// otherwise be joined on it.
    pub fn of(pattern: Arc<Pattern>) -> Self {
        Self::numbered(pattern, || WHOLE_COUNTER.fetch_add(1, Ordering::Relaxed))
    }

    /// The shape of `pattern`, its whole told apart by what `number`
    /// gives where the pattern holds a blank and so is not one value.
    pub(crate) fn numbered(pattern: Arc<Pattern>, number: impl FnOnce() -> u64) -> Self {
        let whole = if pattern.has_blank() {
            Term::var(format!("{pattern}#{}", number()))
        } else {
            Self::whole_of(&pattern)
        };
        Self { whole, pattern }
    }
}

/// Whether `proposition` holds a map or a list of terms. Only
/// a concept application and an equality can: every other premise is a
/// struct of terms. Asked of every premise a rule is spelled from, so
/// it builds no parameters to answer.
pub(crate) fn holds_shape(proposition: &Proposition) -> bool {
    match proposition {
        Proposition::Concept(query) => query.terms.has_shapes(),
        Proposition::Constraint(Constraint::Equality(equality)) => {
            equality.this.is_composite() || equality.is.is_composite()
        }
        Proposition::Shaped(_) => true,
        _ => false,
    }
}

/// The first map or list of terms `premises` hold, as it is
/// written, when they hold one.
pub(crate) fn held<'a>(premises: impl IntoIterator<Item = &'a Premise>) -> Option<String> {
    premises.into_iter().find_map(|premise| {
        premise
            .parameters()
            .shapes()
            .next()
            .map(|(_, pattern)| pattern.to_string())
    })
}

/// The premises of a conjunction with every map and list a
/// positive concept premise holds moved out of it: the premise is left
/// reading the variable that stands for the whole value, and an
/// equality between that variable and the pattern follows it.
///
/// ```text
///  note/payload { this: ?note, is: {title: ?title, ...?rest} }
///
///  note/payload { this: ?note, is: ?whole }
///  ?whole == {title: ?title, ...?rest}
/// ```
///
/// The two are planned like any premises. Where the pattern's variables
/// are bound first the equality builds the whole and the concept is
/// read by it. Where the concept runs first the equality takes what it
/// read apart and drops a row that does not match. Everything that
/// evaluates a rule's body then meets terms only, and one premise that
/// knows patterns.
///
/// A negated premise is left whole: it asks whether any fact matches,
/// which two premises cannot say, and its concept takes its own
/// parameters apart when it runs (see
/// [`ConceptQuery`](crate::ConceptQuery)).
///
/// A shaped premise (see [`shaped`](crate::proposition::shaped)) is
/// lowered alike: an attribute read or a formula reads the whole in its
/// cell, the equality with the pattern beside it, and a read by key
/// reads its collection's domain with the key split off it.
pub(crate) fn lower(premises: Vec<Premise>) -> Vec<Premise> {
    lower_with(premises, Lowering::Every, &mut 0)
}

/// Which premises [`lower_with`] lowers.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lowering {
    /// Concept premises holding a pattern, and shaped premises.
    Every,
    /// Concept premises holding a pattern alone: a rule keeps its shaped
    /// premises as written for its identity and its body.
    Concepts,
}

/// [`lower`] of the premises `which` names, each whole of a pattern
/// that holds a blank numbered on from `number`, so two passes over one
/// body number them apart.
pub(crate) fn lower_with(
    premises: Vec<Premise>,
    which: Lowering,
    number: &mut u64,
) -> Vec<Premise> {
    if !premises.iter().any(|premise| {
        matches!(premise, Premise::Assert(Proposition::Concept(query)) if query.terms.has_shapes())
            || (which == Lowering::Every && shaped::lowers(premise))
    }) {
        return premises;
    }
    let mut lowered = Vec::with_capacity(premises.len() + 1);
    for premise in premises {
        match premise {
            Premise::Assert(Proposition::Concept(query)) if query.terms.has_shapes() => {
                let (terms, shapes) = query.terms.lowered_by(|| {
                    *number += 1;
                    *number
                });
                lowered.push(Premise::Assert(Proposition::Concept(ConceptQuery {
                    predicate: query.predicate,
                    terms,
                })));
                for shape in shapes {
                    lowered.push(Premise::from(Constraint::Equality(Equality::between(
                        shape.whole,
                        shape.pattern.as_ref().clone(),
                    ))));
                }
            }
            Premise::Assert(Proposition::Shaped(shaped)) if which == Lowering::Every => {
                shaped.lower(
                    &mut || {
                        *number += 1;
                        *number
                    },
                    &mut lowered,
                );
            }
            Premise::Unless(Negation(Proposition::Shaped(shaped))) if which == Lowering::Every => {
                // One that is several is refused before (`shaped::negated`).
                lowered.push(Premise::Unless(Negation(
                    shaped.alone().unwrap_or(Proposition::Shaped(shaped)),
                )));
            }
            other => lowered.push(other),
        }
    }
    lowered
}

/// Before a premise runs: bind each whole from its pattern, in every
/// row where the pattern is a value and the whole is not yet bound. A
/// row where it is not a value passes as it is, and the premise binds
/// the whole. One past a limit is among those: the premise reads what is
/// held or derived, no value of which is past it, so none is left out.
pub fn build<'a, M: Selection + 'a>(shapes: Arc<[Shape]>, selection: M) -> impl Selection + 'a {
    try_stream! {
        for await row in selection {
            let mut row: Match = row?;
            for shape in shapes.iter() {
                if row.contains(&shape.whole) {
                    continue;
                }
                if let Some(value) = shape.pattern.make(&row)?.value() {
                    row.bind(&shape.whole, value)?;
                }
            }
            yield row;
        }
    }
}

/// After a premise ran with `terms`: match what the whole of each map
/// and list they hold is bound to in `row` against its pattern,
/// binding the variables inside it. `None` for a row that does not
/// match, which is dropped. A whole bound to nothing (an optional field
/// with no value) matches no pattern. A whole the premise left unbound
/// leaves the pattern's variables unbound, as it would a variable in
/// its place. A row that is an error passes as it is.
pub(crate) fn take_apart(
    terms: &Parameters,
    row: Result<Match, EvaluationError>,
) -> Option<Result<Match, EvaluationError>> {
    let row = match row {
        Ok(row) => row,
        Err(error) => return Some(Err(error)),
    };
    let mut matched = row.clone();
    for (name, pattern) in terms.shapes() {
        let whole = terms.get(name).and_then(Term::name).unwrap_or_default();
        let Some(binding) = row.get(whole) else {
            continue;
        };
        let value = binding.as_value()?;
        match pattern.unify(value, &mut matched) {
            Ok(true) => {}
            Ok(false) => return None,
            Err(error) => return Some(Err(error)),
        }
    }
    Some(Ok(matched))
}

mod set;
mod shared;
pub use set::{SetPart, SetPattern, SetPatternError, Specificity, Unordered, Why};
pub(crate) use set::{parted, telling};
use shared::Shared;

#[cfg(test)]
mod property_tests;
#[cfg(test)]
mod set_tests;
#[cfg(test)]
mod tests;
