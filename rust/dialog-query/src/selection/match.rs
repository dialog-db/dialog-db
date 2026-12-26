use crate::concept::query::growth::weight;
use futures_util::stream::once;
use std::sync::Arc;
use std::sync::{LazyLock, OnceLock};
use std::{iter, mem, ptr};

use crate::Claim;
use crate::corpus::Value;
use crate::error::EvaluationError;
use crate::matching::Asked;
use crate::term::{Term, VariableName};
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::types::Record;

use super::Selection;

#[cfg(feature = "trace-hydration")]
pub mod hydration;
mod layers;
pub use layers::Layers;
mod places;
#[cfg(feature = "count-rows")]
pub use places::rows_built;
pub(crate) use places::{Run, one_a_place};
mod slot;
pub use slot::JoinKey;
pub(crate) use slot::Part;
pub(crate) use slot::Scanned;
use slot::{Cited, Slot};

/// A row-level binding for a variable.
///
/// Distinguishes [`Binding::Present`] (the variable resolved to a
/// concrete [`Value`]) from [`Binding::Absent`] (an optional
/// lookup examined the entity's attribute and found no fact).
/// `Absent` is structurally distinct from "no binding at all":
/// variables that no premise has touched aren't in the bindings map
/// and produce [`EvaluationError::UnboundVariable`] from
/// [`Match::lookup`]; variables that have been touched by an
/// optional lookup are *always* in the map, with either a `Present`
/// or an `Absent` entry.
///
/// This three-state distinction (unbound / Present / Absent) is
/// what makes set-widening optionality work without persisting any
/// `None` value at the storage layer.
///
/// # Why a dedicated type rather than `Option<Value>`
///
/// `Option` already has a job in this API: `Option<T>` on a concept
/// field declares *type-level* optionality ("this field may be
/// absent", the `Nothing` atom in the field's kind). `Binding::Absent`
/// is the *value-level* outcome ("this field is absent, for this
/// entity"), the value inhabiting that `Nothing`. If bindings were
/// `Option<Value>` too, every use of `Option` would need contextual
/// qualification to say which of the two it means; the separate type
/// keeps the declaration and the outcome from blurring.
///
/// `Binding` is also a propagator cell, not a plain container:
/// [`Match::bind`] merges (equal `Present` values are idempotent,
/// `Present` vs `Absent` is a conflict, and
/// [`Match::bind_absent`] over `Present` errors). Absence is a
/// *claim* about the store, and the merge rules are what hold that
/// claim consistent across premises; a contract `Option` does not
/// carry.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Binding {
    /// The variable resolved to a concrete value.
    Present(Value),
    /// An optional lookup examined the variable's attribute for
    /// this entity and found no fact. Distinct from "not yet
    /// bound."
    Absent,
}

impl Binding {
    /// Extract the contained [`Value`], returning
    /// [`EvaluationError::Absent`] if this binding is `Absent`.
    /// Use this when the caller cannot tolerate absence, e.g.
    /// realization paths for required fields, formula inputs.
    /// Callers that handle optionality (Coalesce, optional
    /// realize) should pattern-match on `Binding` directly.
    pub fn content(self) -> Result<Value, EvaluationError> {
        self.content_for(None)
    }

    /// Like [`Self::content`] but attaches a variable name to the
    /// resulting [`EvaluationError::Absent`] so callers can report
    /// which slot was Absent.
    pub fn content_for(self, variable_name: Option<&str>) -> Result<Value, EvaluationError> {
        match self {
            Binding::Present(value) => Ok(value),
            Binding::Absent => Err(EvaluationError::Absent {
                variable_name: variable_name.unwrap_or("_").into(),
            }),
        }
    }

    /// Returns the contained [`Value`] reference if `Present`,
    /// `None` otherwise.
    pub fn as_value(&self) -> Option<&Value> {
        match self {
            Binding::Present(value) => Some(value),
            Binding::Absent => None,
        }
    }

    /// Returns `true` iff this binding is [`Binding::Absent`].
    pub fn is_absent(&self) -> bool {
        matches!(self, Binding::Absent)
    }

    /// Returns `true` iff this binding is [`Binding::Present`].
    pub fn is_present(&self) -> bool {
        matches!(self, Binding::Present(_))
    }
}

/// A single result row produced during query evaluation.
///
/// A `Match` accumulates variable bindings as premises are
/// evaluated in sequence. Each binding maps a variable name to a
/// [`Binding`], which is either `Present(value)` (the variable
/// resolved to a concrete value) or `Absent` (an optional lookup
/// found no fact for the entity).
///
/// Matches flow through the evaluation pipeline as a stream
/// ([`Selection`](super::Selection)): each premise receives the
/// stream, potentially expands each match into zero or more new
/// matches, and passes them to the next premise.
///
/// A row is its own bindings plus a shared, immutable [`Frame`] of the
/// bindings of the row it extends. A premise that extends one row into
/// many ([`Self::share`] it first) gives every extension the same frame
/// rather than a copy of every binding and claim: a row's ancestry is
/// shared, not copied, however many rows descend from it.
#[derive(Clone, Debug, Default)]
pub struct Match {
    /// Named variable bindings made on this row since its frame was
    /// taken: maps variable names to their row-level binding (Present
    /// or Absent). A name absent from these and from the frame means
    /// "no premise has touched this variable": distinct from
    /// [`Binding::Absent`].
    ///
    /// Held as a small vec probed linearly, not a hash map: a query
    /// binds a handful of variables, and every probe of a map paid a
    /// SipHash of the name before comparing anything.
    bindings: Vec<(Arc<str>, Slot)>,
    // TODO: Once Value::Record supports the RecordFormat trait proposed in
    // https://github.com/dialog-db/dialog-db/pull/221 claims can be stored
    // directly as Value::Record in bindings, eliminating this separate list.
    claims: Vec<(Arc<str>, Cited)>,
    /// The standing of the fact that bound each cited variable, and with it
    /// the layer the fact lies in. A layer the row was read from that no
    /// citation says stands under no variable ([`READ`]).
    standings: Vec<(Arc<str>, Standing)>,
    /// The bindings and claims this row extends, shared with every other
    /// row extending the same ones.
    frame: Option<Arc<Frame>>,
    /// The row this one is evaluated on behalf of, when it belongs to a
    /// nested scope (a concept's rule body). The scope's own names do not
    /// see the caller's: this is never consulted by lookups. It is how a
    /// concept evaluates every incoming row through one pipeline and still
    /// merges each result back into the row it came from. The caller is
    /// shared, not copied, by every row derived in the scope.
    caller: Option<Arc<Match>>,
}

/// The name a row's standings hold what no variable of it cites under: the
/// newest fact a nested scope's row was derived from, since that scope's
/// variables are its own and two of them can share a name, and a layer read
/// that no citation says, as a standing of no version. Held there and not
/// on the row, which nearly every row, read from the primary alone, would
/// grow by.
static READ: LazyLock<Arc<str>> = LazyLock::new(|| Arc::from(""));

/// The bindings and claims a row extends: frozen by [`Match::share`],
/// and shared by every row derived from it after.
#[derive(Debug, Default)]
struct Frame {
    bindings: Vec<(Arc<str>, Slot)>,
    claims: Vec<(Arc<str>, Cited)>,
    standings: Vec<(Arc<str>, Standing)>,
    parent: Option<Arc<Frame>>,
    /// Whether whatever consumes the rows extending this frame reads every
    /// value they bind (a recursive rule's fixpoint, which keeps its rows
    /// as owned values): a scan extending such a row binds eagerly, as
    /// binding in place would only add to the hydration the consumer does
    /// anyway. Held on the frame, which every row derived from the seed
    /// shares, so that no row grows to carry it; a frame inherits it from
    /// the frame it extends.
    eager: bool,
    /// Whether the rows extending this frame are those of a rule on a cycle
    /// that makes values, which may never end: a value too large or nested
    /// too deep then ends its recursion ([`growth::outgrown`]), where
    /// elsewhere the row that would hold one is no row. Held as `eager` is.
    ///
    /// [`growth::outgrown`]: crate::concept::query::growth::outgrown
    bounded: bool,
    /// Whether this frame's bindings are numbers written out where a row
    /// was seeded ([`Match::bind_written`]). Held on the frame, as `eager`
    /// is, so that no binding grows to carry it.
    written: bool,
    /// Whether this frame or one it extends is [`written`](Self::written),
    /// so a row of none asks nothing more.
    writes: bool,
}

use dialog_corpus::LayerId;
/// What a row brings to a cardinality-one election: the standing of
/// the fact it cites, as [`FactView::elect`] compares it and as a
/// succession orders stored claims. A row derived by a rule stands as
/// the fact that bound its value does.
///
/// [`FactView::elect`]: dialog_corpus::FactView::elect
pub use dialog_corpus::Standing;

/// Binding order is premise-evaluation order, a fact of the plan;
/// two rows are the same result when they bind the same names to the
/// same values, in any order, however their frames are split.
impl PartialEq for Match {
    fn eq(&self, other: &Self) -> bool {
        fn same<T: PartialEq>(left: Vec<(&Arc<str>, &T)>, right: Vec<(&Arc<str>, &T)>) -> bool {
            left.len() == right.len()
                && left.iter().all(|(name, value)| {
                    right
                        .iter()
                        .any(|(other_name, other_value)| name == other_name && value == other_value)
                })
        }
        fn bindings(row: &Match) -> Vec<(&Arc<str>, &Binding)> {
            row.all_bindings()
                .map(|(name, slot)| (name, slot.binding()))
                .collect()
        }
        fn claims(row: &Match) -> Vec<(&Arc<str>, &Arc<Claim>)> {
            row.all_claims()
                .into_iter()
                .map(|(name, cited)| (name, cited.claim()))
                .collect()
        }
        same(bindings(self), bindings(other)) && same(claims(self), claims(other))
    }
}

impl Eq for Match {}

/// Probes a name list, the small-vec analogue of `HashMap::get`.
fn probe<'a, T>(entries: &'a [(Arc<str>, T)], key: &str) -> Option<&'a T> {
    entries
        .iter()
        .find(|(name, _)| name.as_ref() == key)
        .map(|(_, value)| value)
}

/// The standing of a variable several facts bound, by two a row holds: the
/// newest, and the one drawn from the newest claim, mostly the same.
#[derive(Clone, Copy)]
pub(crate) struct Held<'a> {
    pub(crate) newest: &'a Standing,
    drawn: &'a Standing,
}

impl<'a> Held<'a> {
    fn of(standing: &'a Standing) -> Self {
        Held {
            newest: standing,
            drawn: standing,
        }
    }

    /// The two of these and `other`.
    fn or(self, other: &'a Standing) -> Self {
        Held {
            newest: if *other > *self.newest {
                other
            } else {
                self.newest
            },
            drawn: if other.is_drawn_later(self.drawn) {
                other
            } else {
                self.drawn
            },
        }
    }

    /// The one standing the two say.
    fn standing(self) -> Standing {
        let mut standing = self.newest.clone();
        if !ptr::eq(self.newest, self.drawn) {
            standing.raise(self.drawn);
        }
        standing
    }
}

impl Match {
    /// Create new empty match.
    pub fn new() -> Self {
        Self::default()
    }

    /// A row whose consumer reads every value it binds; see
    /// `Frame::eager`.
    pub(crate) fn eager() -> Self {
        // Every eager seed shares one empty frame: a seed per row would
        // otherwise allocate a frame per row to say so.
        static EAGER: OnceLock<Arc<Frame>> = OnceLock::new();
        let frame = EAGER.get_or_init(|| {
            Arc::new(Frame {
                eager: true,
                ..Frame::default()
            })
        });
        Self {
            frame: Some(Arc::clone(frame)),
            ..Self::default()
        }
    }

    /// [`eager`](Self::eager), for a rule whose values are bounded; see
    /// `Frame::bounded`.
    pub(crate) fn bounded() -> Self {
        static BOUNDED: OnceLock<Arc<Frame>> = OnceLock::new();
        let frame = BOUNDED.get_or_init(|| {
            Arc::new(Frame {
                eager: true,
                bounded: true,
                ..Frame::default()
            })
        });
        Self {
            frame: Some(Arc::clone(frame)),
            ..Self::default()
        }
    }

    /// Whether the values made on this row are bounded.
    #[inline]
    pub(crate) fn is_bounded(&self) -> bool {
        self.frame.as_ref().is_some_and(|frame| frame.bounded)
    }

    /// The bytes of text and composites the row holds.
    pub(crate) fn weight(&self) -> usize {
        let held = self.all_bindings();
        held.filter_map(|(_, slot)| slot.binding().as_value())
            .map(weight)
            .sum()
    }

    /// An empty row for a scope evaluated on behalf of `caller`: it reads
    /// what `caller`'s consumer reads.
    pub(crate) fn for_scope_of(caller: &Match) -> Self {
        if caller.binds_eagerly() {
            Self::eager()
        } else {
            Self::default()
        }
    }

    /// Whether this row's consumer reads every value it binds.
    #[inline]
    pub(crate) fn binds_eagerly(&self) -> bool {
        self.frame.as_ref().is_some_and(|frame| frame.eager)
    }

    /// Make room for `additional` more bindings on this row, so a premise
    /// that binds several slots at once grows the row's own bindings once.
    pub(crate) fn reserve(&mut self, additional: usize) {
        self.bindings.reserve(additional);
    }

    /// Freeze this row's own bindings and claims into its shared frame,
    /// so clones of it (every row a premise extends it into) share them
    /// instead of each copying them.
    pub fn share(&mut self) {
        if self.bindings.is_empty() && self.claims.is_empty() && self.standings.is_empty() {
            return;
        }
        let eager = self.binds_eagerly();
        let bounded = self.is_bounded();
        let writes = self.writes();
        let frame = Frame {
            bindings: mem::take(&mut self.bindings),
            claims: mem::take(&mut self.claims),
            standings: mem::take(&mut self.standings),
            parent: self.frame.take(),
            eager,
            bounded,
            written: false,
            writes,
        };
        self.frame = Some(Arc::new(frame));
    }

    /// The frames this row extends, innermost first.
    fn frames(&self) -> impl Iterator<Item = &Frame> {
        iter::successors(self.frame.as_deref(), |frame| frame.parent.as_deref())
    }

    /// Every claim this row cites, its own first, then its frames'
    /// innermost first; a name cited twice along the ancestry appears
    /// twice, the first occurrence being the one the row sees.
    fn claims(&self) -> impl Iterator<Item = &(Arc<str>, Cited)> {
        self.claims
            .iter()
            .chain(self.frames().flat_map(|frame| frame.claims.iter()))
    }

    /// Every standing this row cites, its own first, then its frames'
    /// innermost first. A name the row and a frame both cite stands as the
    /// newest of them ([`standing_of`](Self::standing_of)).
    fn standings(&self) -> impl Iterator<Item = &(Arc<str>, Standing)> {
        self.standings
            .iter()
            .chain(self.frames().flat_map(|frame| frame.standings.iter()))
    }

    /// [`standings`](Self::standings) handed to `each` one by one: a plain
    /// loop, for what is asked of every row a nested scope answers, where
    /// the iterator's own state costs more than the few standings do.
    #[inline]
    fn each_standing<'a>(&'a self, mut each: impl FnMut(&'a Arc<str>, &'a Standing)) {
        for (name, standing) in &self.standings {
            each(name, standing);
        }
        let mut next = self.frame.as_deref();
        while let Some(frame) = next {
            for (name, standing) in &frame.standings {
                each(name, standing);
            }
            next = frame.parent.as_deref();
        }
    }

    /// Every binding of this row, its own and its frames'. A name is
    /// bound at most once along a row's ancestry, so nothing repeats.
    fn all_bindings(&self) -> impl Iterator<Item = &(Arc<str>, Slot)> {
        self.bindings
            .iter()
            .chain(self.frames().flat_map(|frame| frame.bindings.iter()))
    }

    /// Every claim this row cites, innermost first. A name cited again
    /// replaces the earlier citation, so only a name's first occurrence
    /// counts.
    fn all_claims(&self) -> Vec<&(Arc<str>, Cited)> {
        let mut claims: Vec<&(Arc<str>, Cited)> = Vec::new();
        for entry in self
            .claims
            .iter()
            .chain(self.frames().flat_map(|frame| frame.claims.iter()))
        {
            if !claims.iter().any(|(name, _)| *name == entry.0) {
                claims.push(entry);
            }
        }
        claims
    }

    /// The row's standing: the newest among the facts it cites. A row
    /// derived by a rule stands as recent as the latest fact its body
    /// consumed, which is how it competes in an attribute's election
    /// against stored rows. `None` for a row citing nothing.
    pub fn standing(&self) -> Option<Standing> {
        self.newest().cloned()
    }

    /// [`standing`](Self::standing), as the row holds it.
    pub(crate) fn newest(&self) -> Option<&Standing> {
        self.newest_among().map(|(newest, _)| newest)
    }

    /// [`newest`](Self::newest), and whether the row holds other standings.
    #[inline]
    fn newest_among(&self) -> Option<(&Standing, bool)> {
        let mut newest: Option<&Standing> = None;
        let mut held = 0;
        self.each_standing(|name, standing| {
            held += 1;
            // One held under no variable for its layer alone is no fact's.
            if (!name.is_empty() || standing.is_versioned())
                && newest.is_none_or(|held| held <= standing)
            {
                newest = Some(standing);
            }
        });
        newest.map(|newest| (newest, held > 1))
    }

    /// The layers this row was read from but the primary, each once, itself
    /// or through the rows it was deduced from: what a conclusion drawn from
    /// the row is visible where.
    pub(crate) fn layers(&self) -> Layers {
        let mut layers = Layers::default();
        self.each_standing(|_, standing| layers.add(standing.layer));
        layers
    }

    /// Record that this row was read from every layer of `layers`.
    pub(crate) fn read_from_each(&mut self, layers: &Layers) {
        for layer in layers.as_slice() {
            self.read_from(Some(*layer));
        }
    }

    /// Record that this row was read from `layer`, `None` for the primary
    /// or a read with no layer said.
    #[inline]
    pub(crate) fn read_from(&mut self, layer: Option<LayerId>) {
        if let Some(layer) = layer.filter(|layer| !layer.is_primary()) {
            self.hold_layer(layer);
        }
    }

    /// Hold `layer` under no variable, unless a standing says it.
    fn hold_layer(&mut self, layer: LayerId) {
        if !self
            .standings()
            .any(|(_, standing)| standing.layer == Some(layer))
        {
            let mut read = Standing::new(None);
            read.layer = Some(layer);
            self.standings.push((READ.clone(), read));
        }
    }

    /// The standing of a value the row derives from `variable`: as new as
    /// the newest fact the row cites, since each contributed to it, and
    /// drawn from the fact that bound the variable, where one did.
    #[inline]
    pub(crate) fn derived_standing(&self, variable: &str) -> Option<Standing> {
        let (newest, others) = self.newest_among()?;
        // Of a row citing one fact, as most do, that is the one that bound
        // the variable too, where one did.
        if !others {
            return Some(newest.clone());
        }
        Some(match self.held_standing(variable) {
            Some(own) if *own.newest < *newest => own.drawn.beside(newest),
            Some(own) => own.standing(),
            None => newest.clone(),
        })
    }

    /// Stand `variable`, which holds a value the row derives, as
    /// [`derived_standing`](Self::derived_standing) says, and say it.
    pub(crate) fn stand_derived(&mut self, variable: &Arc<str>) -> Option<Standing> {
        let newest = self.newest()?;
        match self.held_standing(variable) {
            Some(own) if *own.newest < *newest => {
                let standing = own.drawn.beside(newest);
                self.cite_ranked(variable, &standing);
                Some(standing)
            }
            // It stands so already.
            Some(own) => Some(own.standing()),
            // None is held under the name, so there is none to rank it by.
            None => {
                let standing = newest.clone();
                self.standings.push((variable.clone(), standing.clone()));
                Some(standing)
            }
        }
    }

    /// Adopt what `other`, a result leaving a nested scope, was derived
    /// from: every claim it cites that this row does not, every layer, and
    /// the newest standing, so the row it merges into stands as it does. It
    /// is held under no variable, as the scope's are not this row's.
    /// `cited` is a standing of `other` this row cites already.
    pub(crate) fn adopt_citations(&mut self, other: &Match, cited: Option<&Standing>) {
        for (name, claim) in other.claims() {
            if !self.cites(name) {
                self.claims.push((name.clone(), claim.clone()));
            }
        }
        // The row's own are asked alone: one its frame holds as new costs
        // an entry here, and what is asked of a row is the newest of all.
        if let Some(newest) = other.newest()
            && !cited.is_some_and(|cited| ptr::eq(cited, newest))
        {
            self.stand_as_new(newest);
        }
        other.each_standing(|_, standing| {
            if standing.layer.is_some() {
                self.read_from(standing.layer);
            }
        });
    }

    /// Stand at least as new as `standing`, held under no variable where
    /// none the row itself cites is as new.
    #[inline]
    pub(crate) fn stand_as_new(&mut self, standing: &Standing) {
        if !self.standings.iter().any(|(_, held)| held >= standing) {
            self.standings.push((READ.clone(), standing.clone()));
        }
    }

    /// Record the standing of the fact cited for `term`.
    pub(crate) fn cite_standing(&mut self, term: &Term<Record>, standing: Standing) {
        if let Term::Variable {
            name: Some(name), ..
        } = term
        {
            self.cite_variable_standing(name, standing);
        }
    }

    /// Record that a premise bound `variable` from a fact of `standing`, so
    /// a value derived from it stands as that fact does, and that the row
    /// was read from the layer the fact lies in. A variable several premises
    /// bind stands as the newest of their facts, so its standing does not
    /// depend on the order they are joined in.
    #[inline(always)]
    pub(crate) fn cite_variable_standing(&mut self, variable: &Arc<str>, standing: Standing) {
        // A row that cites nothing yet, as each of a plain scan's: nothing
        // to rank against, so nothing is looked up.
        if self.standings.is_empty() && self.frame.is_none() {
            self.standings.push((variable.clone(), standing));
        } else {
            self.cite_ranked(variable, &standing);
        }
    }

    /// [`cite_variable_standing`](Self::cite_variable_standing) of what
    /// another row holds.
    #[inline]
    pub(crate) fn cite_held_standing(&mut self, variable: &Arc<str>, held: Held<'_>) {
        if self.standings.is_empty() && self.frame.is_none() {
            self.standings.push((variable.clone(), held.standing()));
        } else if ptr::eq(held.newest, held.drawn) {
            self.cite_ranked(variable, held.newest);
        } else {
            self.cite_ranked(variable, &held.standing());
        }
    }

    /// [`cite_variable_standing`](Self::cite_variable_standing) on a row
    /// that cites something already. Ranked against what the row itself
    /// holds: what a frame holds, which other rows share, stays there and is
    /// ranked where the standing is asked for
    /// ([`standing_of`](Self::standing_of)), which few rows are.
    fn cite_ranked(&mut self, variable: &Arc<str>, standing: &Standing) {
        let own = self.standings.iter_mut().find(|(name, _)| name == variable);
        let Some((_, held)) = own else {
            self.standings.push((variable.clone(), standing.clone()));
            return;
        };
        let older = match *held < *standing {
            true => held.layer,
            false => standing.layer,
        };
        held.raise(standing);
        self.read_from(older);
    }

    /// The standing of the fact that bound `variable`, when a scan did:
    /// what a value derived from it stands as. `None` when nothing
    /// cited a fact for it, as for a value a formula computed.
    pub fn standing_of(&self, variable: &str) -> Option<Standing> {
        self.held_standing(variable).map(Held::standing)
    }

    /// [`standing_of`](Self::standing_of), as the row and its frames hold it.
    #[inline]
    pub(crate) fn held_standing(&self, variable: &str) -> Option<Held<'_>> {
        // A list holds a name once.
        let mut found = probe(&self.standings, variable).map(Held::of);
        let mut next = self.frame.as_deref();
        while let Some(frame) = next {
            if let Some(held) = probe(&frame.standings, variable) {
                found = Some(match found {
                    Some(found) => found.or(held),
                    None => Held::of(held),
                });
            }
            next = frame.parent.as_deref();
        }
        found
    }

    /// The binding for `name` along this row's ancestry.
    #[cfg_attr(feature = "trace-hydration", track_caller)]
    #[inline]
    fn find(&self, name: &str) -> Option<&Binding> {
        // Called, not mapped: the hydration trace follows the caller.
        match self.find_slot(name) {
            Some(slot) => Some(slot.binding()),
            None => None,
        }
    }

    /// The slot for `name` along this row's ancestry, as stored.
    #[inline]
    fn find_slot(&self, name: &str) -> Option<&Slot> {
        probe(&self.bindings, name)
            .or_else(|| self.frames().find_map(|frame| probe(&frame.bindings, name)))
    }

    /// The claim cited for `name` along this row's ancestry.
    #[cfg_attr(feature = "trace-hydration", track_caller)]
    fn find_claim(&self, name: &str) -> Option<&Arc<Claim>> {
        match probe(&self.claims, name)
            .or_else(|| self.frames().find_map(|frame| probe(&frame.claims, name)))
        {
            Some(cited) => Some(cited.claim()),
            None => None,
        }
    }

    /// Whether this row cites a claim for `name`, without making it.
    fn cites(&self, name: &str) -> bool {
        probe(&self.claims, name).is_some()
            || self
                .frames()
                .any(|frame| probe(&frame.claims, name).is_some())
    }

    /// Place this row in a scope nested in `caller`'s: the row is
    /// evaluated on the caller's behalf, and [`Self::take_caller`] hands
    /// the caller back when a result comes out of the scope.
    pub(crate) fn within(mut self, caller: Arc<Match>) -> Self {
        self.caller = Some(caller);
        self
    }

    /// Take the row this one was evaluated on behalf of (see
    /// [`Self::within`]).
    pub(crate) fn take_caller(&mut self) -> Option<Arc<Match>> {
        self.caller.take()
    }

    /// Wrap this match into a single-element `Selection` stream.
    pub fn seed(self) -> impl Selection {
        once(async { Ok(self) })
    }

    /// Provide evidence for the given term: look up the claim it cites.
    #[cfg_attr(feature = "trace-hydration", track_caller)]
    pub fn prove(&self, term: &Term<Record>) -> Result<Claim, EvaluationError> {
        let key = match term {
            Term::Variable {
                name: Some(name), ..
            } => name,
            _ => {
                return Err(EvaluationError::Store(
                    "Cannot look up claim with a non-variable term".to_string(),
                ));
            }
        };

        if let Some(claim) = self.find_claim(key) {
            Ok(claim.as_ref().clone())
        } else {
            Err(EvaluationError::Store(format!(
                "No claim found for term {:?}",
                key
            )))
        }
    }

    /// Cite a claim as evidence for the given term.
    pub fn cite(&mut self, term: &Term<Record>, claim: &Claim) -> Result<(), EvaluationError> {
        self.cite_owned(term, claim.to_owned());
        Ok(())
    }

    /// Cite a claim the caller owns, moving it in rather than copying
    /// it: a scan builds the claim for the row it yields and has no
    /// further use for it.
    pub(crate) fn cite_owned(&mut self, term: &Term<Record>, claim: Claim) {
        if let Term::Variable {
            name: Some(name), ..
        } = term
        {
            self.cite_as(name, Cited::Claim(Arc::new(claim)));
        }
    }

    /// Cite the scanned `row` as evidence for `term`, made into a
    /// [`Claim`] only when something proves it.
    pub(crate) fn cite_scanned(&mut self, term: &Term<Record>, row: &Arc<Scanned>) {
        if let Term::Variable {
            name: Some(name), ..
        } = term
        {
            self.cite_as(name, Cited::scanned(row));
        }
    }

    fn cite_as(&mut self, name: &Arc<str>, cited: Cited) {
        match self.claims.iter_mut().find(|(held, _)| **held == **name) {
            Some((_, slot)) => *slot = cited,
            None => self.claims.push((name.clone(), cited)),
        }
    }

    /// Merge every binding and claim from `other` into this match,
    /// returning `None` if the two disagree on any shared variable.
    ///
    /// This is the row-combining step of a set-at-a-time join: two rows
    /// produced independently (rather than one fed into the other) are
    /// joined by unifying their bindings. A shared variable bound to the
    /// same `Present` value in both, or `Absent` in both, unifies, and so
    /// does one number held as two number types (the natural 3 and the
    /// integer 3), which keeps the narrower, as [`Self::bind_variable`]
    /// does when one row feeds the other; a `Present`/`Absent` clash or
    /// two different `Present` values is a
    /// non-match, which yields `None` rather than an error, since a
    /// failed unification is ordinary data-dependent filtering, not a
    /// contract violation.
    ///
    /// Bindings only in `other` are added; bindings only in `self` are
    /// kept. Claims from `other` fill in only where `self` has none, so a
    /// row's own provenance is never overwritten by the row it joins with.
    pub fn combine(mut self, other: &Match) -> Option<Match> {
        // A row joined with one whose consumer reads every value is read
        // as that one is.
        if other.binds_eagerly() && !self.binds_eagerly() {
            let writes = self.writes();
            self.frame = Some(Arc::new(Frame {
                parent: self.frame.take(),
                eager: true,
                writes,
                ..Frame::default()
            }));
        }
        self.bindings.reserve(other.bindings.len());
        // A number written out where `other` was seeded is still one here.
        if other.writes() {
            let written: Vec<_> = other
                .all_bindings()
                .filter(|(name, _)| other.written(name) && self.find_slot(name).is_none())
                .filter_map(|(name, slot)| Some((name.clone(), slot.binding().as_value()?.clone())))
                .collect();
            self.bind_written(written);
        }
        for (name, slot) in other.all_bindings() {
            let narrower = match self.find_slot(name) {
                None => {
                    self.bindings.push((name.clone(), slot.clone()));
                    continue;
                }
                Some(existing)
                    if existing
                        .agrees(slot)
                        .unwrap_or_else(|| existing.binding() == slot.binding()) =>
                {
                    continue;
                }
                Some(existing) => one_number(existing.binding(), slot.binding())?,
            };
            if let Some(value) = narrower
                && !self.written(name)
            {
                self.rebind_narrower(name.clone(), value);
            }
        }
        for (name, claim) in other.claims() {
            if !self.cites(name) {
                self.claims.push((name.clone(), claim.clone()));
            }
        }
        // Two rows of one scope: a variable both bind stands as the newer.
        other.each_standing(|name, standing| self.cite_ranked(name, standing));
        if self.caller.is_none() {
            self.caller = other.caller.clone();
        }
        Some(self)
    }

    /// The binding for the variable `name`, if a premise has touched
    /// it. The borrowing counterpart of [`Self::lookup`], for callers
    /// that hold a variable's name rather than a [`Term`] and need not
    /// copy the value out.
    #[cfg_attr(feature = "trace-hydration", track_caller)]
    pub fn get(&self, name: &str) -> Option<&Binding> {
        self.find(name)
    }

    /// The scanned row and component the variable `name` is bound to in
    /// place, if it is.
    pub(crate) fn scanned(&self, name: &str) -> Option<(&Arc<Scanned>, Part)> {
        match self.find_slot(name) {
            Some(Slot::Scanned { row, part }) => Some((row, *part)),
            _ => None,
        }
    }

    /// Whether the variable `name` is bound to [`Binding::Absent`]: read
    /// from the slot, so a value bound in place is not hydrated to say
    /// it is not absent.
    pub fn absent(&self, name: &str) -> bool {
        matches!(self.find_slot(name), Some(Slot::Bound(Binding::Absent)))
    }

    /// Whether the variable `name` is bound to a `Present` value, or
    /// `None` where it is not bound: read from the slot, as
    /// [`Self::absent`] reads it.
    pub(crate) fn presence(&self, name: &str) -> Option<bool> {
        self.find_slot(name).map(Slot::is_present)
    }

    /// The `Present` value bound to `name`, if any. Used by the merge
    /// join to read the join key out of a row without going through a
    /// [`Term`].
    #[cfg_attr(feature = "trace-hydration", track_caller)]
    pub fn value_of(&self, name: &str) -> Option<&Value> {
        match self.find(name) {
            Some(Binding::Present(value)) => Some(value),
            _ => None,
        }
    }

    /// The join value bound to `name`, ordered as the index orders it,
    /// read in place for a scanned binding: what a merge join compares
    /// rows by. `None` when `name` is unbound or absent.
    pub fn join_key(&self, name: &str) -> Option<JoinKey> {
        JoinKey::of(self.find_slot(name)?)
    }

    /// The environment of variables this match binds to a `Present`
    /// value.
    ///
    /// Used to estimate a scan's cost against the bindings a row
    /// actually carries: a scan whose value variable is present here
    /// scans a narrow band rather than a full range, which is what the
    /// merge-versus-nested-loop choice turns on.
    pub fn environment(&self) -> crate::Environment {
        let mut env = crate::Environment::new();
        for (name, slot) in self.all_bindings() {
            if slot.is_present() {
                env.add(name.as_ref());
            }
        }
        env
    }

    /// Bind a term to a [`Binding::Present`] value. For named
    /// variables, stores the value in the bindings map; checks
    /// consistency if already bound:
    ///
    /// - existing `Present` with the same value is OK (idempotent).
    /// - existing `Present` with a different value conflicts.
    /// - existing `Absent` conflicts with an incoming `Present`.
    ///
    /// Constants and blanks are no-ops.
    // Always inlined: a scan binds every row through it, and it stopped
    // being inlined once the decimal reads (#1050) grew what it calls.
    #[inline(always)]
    pub fn bind(&mut self, term: &Term<Any>, value: Value) -> Result<(), EvaluationError> {
        match term {
            Term::Variable {
                name: Some(name), ..
            } => self.bind_variable(name, term.kind(), value),
            Term::Variable { name: None, .. } | Term::Constant(_) => Ok(()),
        }
    }

    /// Bind `name` to `value` in place of what this row holds for it: a
    /// read that views the value through a type (a number read as
    /// another number type) replaces the value it was given. A binding
    /// an ancestor holds is shadowed, not changed.
    pub(crate) fn rebind(&mut self, name: &str, value: Value) {
        let slot = Slot::Bound(Binding::Present(value));
        match self
            .bindings
            .iter_mut()
            .find(|(bound, _)| bound.as_ref() == name)
        {
            Some((_, existing)) => *existing = slot,
            None => self.bindings.push((Arc::from(name), slot)),
        }
    }

    /// [`Self::bind`] for a variable given by name and kind, so a
    /// caller holding a typed term need not widen it to a
    /// `Term<Any>` (a copy of its name) for every value it binds.
    pub(crate) fn bind_variable<N: AsRef<str> + VariableName>(
        &mut self,
        name: N,
        kind: Option<Kind>,
        value: Value,
    ) -> Result<(), EvaluationError> {
        let key = name.as_ref();
        // A number written out is met by the number stored, whatever type
        // the variable reads through, and stays as it was written.
        if self.written(key)
            && let Some(Binding::Present(written)) = self.find(key)
        {
            return if Asked::Written(written).met_by(&value) {
                Ok(())
            } else {
                Err(already(key, &value, written))
            };
        }
        // A typed variable reads the value through its kind, as a scan
        // reads a stored fact (`Type::view`): a natural 40 binds an
        // integer variable as the integer 40, whatever path brought it
        // here (a scan, a formula result, a commit's seed row). Only a
        // value the kind does not read at all (a string into a number,
        // a negative into a natural) is a mismatch, and callers that
        // filter rows treat it as a non-match.
        //
        // A value that already inhabits a primitive kind is what its
        // view reads, so it binds as it is: that is every row a scan
        // yields, and the clone the view's failure message needs is
        // paid only by a value the kind has to read through the band.
        let value = match kind {
            Some(kind) if matches!(kind, Kind::Primitive(_)) && kind.admits(&value) => value,
            Some(kind) => {
                kind.view(value.clone())
                    .ok_or_else(|| EvaluationError::KindMismatch {
                        variable: key.to_string(),
                        kind: kind.to_string(),
                        value: format!("{value:?}"),
                        value_type: format!("{:?}", value.data_type()),
                    })?
            }
            None => value,
        };
        if let Some(existing) = self.find(key) {
            match existing {
                // `value` is the number the variable's type reads, met by
                // the one another read bound where they are one number, in
                // whatever types (#1145). The first binding is kept, unless
                // the second is the same number in a narrower type: then
                // the variable holds the narrowest, whichever premise bound
                // it first.
                Binding::Present(existing) => {
                    if !Asked::Bound(existing, None).met_by(&value) {
                        return Err(already(key, &value, existing));
                    }
                    if value.narrower(existing) {
                        self.rebind_narrower(name.into_name(), value);
                    }
                    Ok(())
                }
                Binding::Absent => Err(EvaluationError::Assignment {
                    reason: format!(
                        "Can not set {:?} to {:?} because it is already bound to Absent.",
                        key, value
                    ),
                }),
            }
        } else {
            self.bindings
                .push((name.into_name(), Slot::Bound(Binding::Present(value))));
            Ok(())
        }
    }

    /// Hold `value` for `name`, a narrower representation of the number
    /// it is bound to: in place when this row bound it, or over the
    /// binding a frame it extends holds, which the row's own binding
    /// shadows.
    fn rebind_narrower(&mut self, name: Arc<str>, value: Value) {
        let own = self
            .bindings
            .iter_mut()
            .find(|(held, _)| held.as_ref() == name.as_ref());
        match own {
            Some((_, slot)) => *slot = Slot::Bound(Binding::Present(value)),
            None => self
                .bindings
                .push((name, Slot::Bound(Binding::Present(value)))),
        }
    }

    /// Bind a term to [`Binding::Absent`]. Used by optional
    /// resolution premises that looked up an attribute and found
    /// no fact. Errors if the variable is already bound to a
    /// `Present` value. Constants and blanks are no-ops.
    pub fn bind_absent(&mut self, term: &Term<Any>) -> Result<(), EvaluationError> {
        match term {
            Term::Variable {
                name: Some(name), ..
            } => self.bind_absent_variable(name),
            Term::Variable { name: None, .. } | Term::Constant(_) => Ok(()),
        }
    }

    /// [`Self::bind_absent`] for a variable given by name.
    pub(crate) fn bind_absent_variable<N: AsRef<str> + VariableName>(
        &mut self,
        name: N,
    ) -> Result<(), EvaluationError> {
        let key = name.as_ref();
        // Presence is read from the slot: a scanned value is made only to
        // report the conflict.
        if let Some(existing) = self.find_slot(key) {
            if !existing.is_present() {
                return Ok(());
            }
            match existing.binding() {
                Binding::Absent => Ok(()),
                Binding::Present(value) => Err(EvaluationError::Assignment {
                    reason: format!(
                        "Can not set {:?} to Absent because it is already set to {:?}.",
                        key, value
                    ),
                }),
            }
        } else {
            self.bindings
                .push((name.into_name(), Slot::Bound(Binding::Absent)));
            Ok(())
        }
    }

    /// Returns `true` iff the term is bound (Present *or* Absent)
    /// in this match. Use [`Self::is_present`] to check for
    /// `Present`-only.
    #[cfg_attr(feature = "trace-hydration", track_caller)]
    pub fn contains(&self, term: &Term<Any>) -> bool {
        match term {
            Term::Variable {
                name: Some(key), ..
            } => self.find_slot(key).is_some(),
            Term::Variable { name: None, .. } => false,
            Term::Constant(_) => true,
        }
    }

    /// Returns `true` iff the term is bound to a `Present` value
    /// (excluding `Absent`). Constants always count as Present.
    #[cfg_attr(feature = "trace-hydration", track_caller)]
    pub fn is_present(&self, term: &Term<Any>) -> bool {
        match term {
            Term::Variable {
                name: Some(key), ..
            } => self.find_slot(key).is_some_and(Slot::is_present),
            Term::Variable { name: None, .. } => false,
            Term::Constant(_) => true,
        }
    }

    /// Bind `part` of the scanned `row` to the variable `name`, in place:
    /// nothing is materialized until something reads the binding as a
    /// value. Takes the eager path ([`Self::bind_variable`]) whenever the
    /// bytes cannot settle it: a kind that reads the value through a view,
    /// or a variable already bound to a value that has to be compared as a
    /// value.
    pub(crate) fn bind_scanned<N: AsRef<str> + VariableName>(
        &mut self,
        name: N,
        kind: Option<&Kind>,
        row: &Arc<Scanned>,
        part: Part,
        admitted: bool,
    ) -> Result<(), EvaluationError> {
        let incoming = Slot::scanned(row, part);
        let in_place = admitted
            || match kind {
                None => true,
                Some(Kind::Primitive(primitive)) => incoming
                    .view()
                    .is_some_and(|view| primitive.contains(view.data_type())),
                Some(_) => false,
            };
        let settled = in_place
            && match self.find_slot(name.as_ref()) {
                None => {
                    self.bindings.push((name.into_name(), incoming));
                    return Ok(());
                }
                Some(existing) => existing.agrees(&incoming) == Some(true),
            };
        if settled {
            return Ok(());
        }
        let value = incoming.binding().clone().content()?;
        self.bind_variable(name, kind.cloned(), value)
    }

    /// Bind `term` to what `slot` holds, moving a scanned slot over as it
    /// is rather than materializing it.
    pub(crate) fn bind_slot_of(
        &mut self,
        term: &Term<Any>,
        from: &Match,
        name: &str,
    ) -> Result<Option<bool>, EvaluationError> {
        match from.find_slot(name) {
            Some(slot) => self.bind_held(term, slot).map(Some),
            None => Ok(None),
        }
    }

    /// [`Self::bind_slot_of`] to the variable `param`, which is named only
    /// where `from` binds `name`: most parameters of a scope are ones its
    /// caller asks for and binds nothing to.
    pub(crate) fn bind_param(
        &mut self,
        param: &str,
        from: &Match,
        name: &str,
    ) -> Result<(), EvaluationError> {
        if let Some(slot) = from.find_slot(name) {
            self.bind_held(&Term::var(param), slot)?;
        }
        Ok(())
    }

    /// Bind `term` to what `slot` holds: whether that is a value.
    #[inline]
    fn bind_held(&mut self, term: &Term<Any>, slot: &Slot) -> Result<bool, EvaluationError> {
        Ok(match slot {
            Slot::Scanned { row, part } => match term {
                Term::Variable {
                    name: Some(variable),
                    ..
                } => self
                    .bind_scanned(variable, term.kind().as_ref(), row, *part, false)
                    .map(|_| true)?,
                _ => true,
            },
            Slot::Bound(Binding::Present(value)) => {
                self.bind(term, value.clone())?;
                true
            }
            Slot::Bound(Binding::Absent) => {
                self.bind_absent(term)?;
                false
            }
        })
    }

    /// Bind each of `numbers`, numbers written out where this row is
    /// seeded (a caller's constants for a concept's parameters, each
    /// name once and none the row binds), and hold them in a frame of
    /// their own marked written ([`Frame::written`]), beneath the row's
    /// own bindings: each is compared by the number it is wherever a read
    /// meets it, never through the read's type (#1145).
    pub(crate) fn bind_written(&mut self, numbers: impl IntoIterator<Item = (Arc<str>, Value)>) {
        let bindings: Vec<_> = numbers
            .into_iter()
            .map(|(name, value)| (name, Slot::Bound(Binding::Present(value))))
            .collect();
        if bindings.is_empty() {
            return;
        }
        let eager = self.binds_eagerly();
        let bounded = self.is_bounded();
        self.frame = Some(Arc::new(Frame {
            bindings,
            parent: self.frame.take(),
            eager,
            bounded,
            written: true,
            writes: true,
            ..Frame::default()
        }));
    }

    /// Whether a frame this row extends holds a written number
    /// ([`Frame::writes`]).
    #[inline]
    pub(crate) fn writes(&self) -> bool {
        self.frame.as_ref().is_some_and(|frame| frame.writes)
    }

    /// Whether `name` is bound to a number written out
    /// ([`Self::bind_written`]). A row with no written number along its
    /// frames answers without looking `name` up.
    #[inline]
    pub(crate) fn written(&self, name: &str) -> bool {
        self.writes() && self.holds_written(name)
    }

    /// [`Self::written`] of a row some frame of which holds a written number.
    #[inline(never)]
    fn holds_written(&self, name: &str) -> bool {
        if probe(&self.bindings, name).is_some() {
            return false;
        }
        self.frames()
            .find(|frame| probe(&frame.bindings, name).is_some())
            .is_some_and(|frame| frame.written)
    }

    /// The value bound to the variable `name`, read in place: `None` when
    /// no premise touched it, `Some(None)` when it is
    /// [`Binding::Absent`]. The reading counterpart of [`Self::get`] for
    /// a caller that hands values on (an answer's encoder) and has no use
    /// for an owned [`Value`].
    pub fn view(&self, name: &str) -> Option<Option<dialog_corpus::ValueView<'_>>> {
        self.find_slot(name).map(Slot::view)
    }

    /// Look up the binding for a term.
    ///
    /// For named variables, returns the binding (Present or
    /// Absent). For constants, returns `Present(value)`. Returns
    /// [`EvaluationError::UnboundVariable`] for blank variables
    /// or for named variables that no premise has touched.
    ///
    /// Callers that want a `Value` should chain
    /// `.lookup(&term)?.content()` to convert `Absent` into an
    /// error. Callers that handle optionality (Coalesce, optional
    /// realize) pattern-match on `Binding` directly.
    #[cfg_attr(feature = "trace-hydration", track_caller)]
    pub fn lookup(&self, term: &Term<Any>) -> Result<Binding, EvaluationError> {
        match term {
            Term::Variable {
                name: Some(key), ..
            } => {
                if let Some(binding) = self.find(key) {
                    Ok(binding.clone())
                } else {
                    Err(EvaluationError::UnboundVariable {
                        variable_name: key.to_string(),
                    })
                }
            }
            Term::Variable { name: None, .. } => Err(EvaluationError::UnboundVariable {
                variable_name: "_".into(),
            }),
            Term::Constant(value) => Ok(Binding::Present(value.clone())),
        }
    }
}

/// The error of binding `value` to the variable `name`, which holds
/// `existing`, another value.
#[cold]
fn already(name: &str, value: &Value, existing: &Value) -> EvaluationError {
    EvaluationError::Assignment {
        reason: format!(
            "Can not set {name:?} to {value:?} because it is already set to {existing:?}."
        ),
    }
}

/// Whether `held` and `incoming`, two bindings of one variable that are
/// not the same value, are one number held as two number types (the
/// natural 3 and the integer 3, `0` and `-0.0`): `None` when they are
/// not, else whether `incoming` is the narrower, which the variable then
/// holds ([`Match::combine`], as [`Match::bind_variable`] keeps it).
fn one_number(held: &Binding, incoming: &Binding) -> Option<Option<Value>> {
    match (held, incoming) {
        (Binding::Present(held), Binding::Present(incoming))
            if held.data_type().is_number()
                && incoming.data_type().is_number()
                && incoming.same_number(held) =>
        {
            Some(incoming.narrower(held).then(|| incoming.clone()))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::corpus::{Entity, Value};
    use dialog_corpus::history::Edition;

    /// Two rows joined set-at-a-time (a merge join's) agree on a variable
    /// bound to one number in two types, as a row fed into the next
    /// premise does, and the joined row holds the narrower; two numbers
    /// that are not one do not join.
    #[dialog_common::test]
    fn a_combine_of_one_number_in_two_types_joins_on_the_narrowest() {
        let term: Term<Any> = Term::var("n");
        let row = |value: Value| {
            let mut row = Match::new();
            row.bind(&term, value).expect("binds");
            row
        };
        for (first, second, joined) in [
            (
                Value::SignedInt(3),
                Value::UnsignedInt(3),
                Value::UnsignedInt(3),
            ),
            (
                Value::UnsignedInt(3),
                Value::SignedInt(3),
                Value::UnsignedInt(3),
            ),
            (Value::Float(3.0), Value::SignedInt(3), Value::SignedInt(3)),
            (Value::SignedInt(0), Value::Float(-0.0), Value::SignedInt(0)),
        ] {
            let combined = row(first.clone())
                .combine(&row(second.clone()))
                .unwrap_or_else(|| panic!("{first:?} joins {second:?}"));
            assert_eq!(
                combined
                    .lookup(&term)
                    .expect("bound")
                    .content()
                    .expect("present"),
                joined,
                "{first:?} with {second:?}"
            );
        }
        for (first, second) in [
            (Value::SignedInt(-5), Value::UnsignedInt(5)),
            (Value::SignedInt(3), Value::Float(3.5)),
            (Value::SignedInt(i128::MAX), Value::UnsignedInt(1 << 127)),
            (Value::UnsignedInt(3), Value::String("3".into())),
        ] {
            assert!(
                row(first.clone()).combine(&row(second.clone())).is_none(),
                "{first:?} does not join {second:?}"
            );
        }
    }

    /// A variable two premises bind stands as the newer of their facts,
    /// whichever is joined last, one row at a time or two rows at once, on
    /// the row or on a frame it shares, and the row was read from the layers
    /// of both. A nested scope's variable of the name is not one of them,
    /// though the row stands as new as what the scope read.
    #[dialog_common::test]
    fn a_variable_two_premises_bind_stands_as_the_newer() {
        let name: Arc<str> = Arc::from("x");
        let layer: Entity = "memory:b".parse().expect("an entity");
        let old = Standing::new(Some((Edition::from(1), [1; 32]))).within(Some(&layer));
        let new = Standing::new(Some((Edition::from(2), [0; 32])));
        let citing = |standing: &Standing| {
            let mut row = Match::new();
            row.cite_variable_standing(&name, standing.clone());
            row
        };
        for (first, second) in [(&old, &new), (&new, &old)] {
            let mut row = citing(first);
            row.cite_variable_standing(&name, second.clone());
            let mut framed = citing(first);
            framed.share();
            framed.cite_variable_standing(&name, second.clone());
            let combined = citing(first).combine(&citing(second)).expect("joins");
            for row in [row, framed, combined] {
                assert_eq!(row.standing_of(&name).as_ref(), Some(&new));
                assert_eq!(row.layers().as_slice(), [LayerId::of(&layer)]);
            }
        }

        let mut caller = citing(&old);
        caller.adopt_citations(&citing(&new), None);
        assert_eq!(caller.standing_of(&name).as_ref(), Some(&old));
        assert_eq!(caller.standing().as_ref(), Some(&new));

        let mut unversioned = Match::new();
        unversioned.read_from(Some(LayerId::of(&layer)));
        assert_eq!(unversioned.standing(), None);
    }

    /// A variable bound to one number in two types, in either order,
    /// holds the narrowest of them, so a join answers one
    /// representation whichever premise binds it first.
    #[dialog_common::test]
    fn a_rebind_of_one_number_keeps_the_narrowest_type() {
        let term: Term<Any> = Term::var("n");
        for (first, second) in [
            (Value::Float(3.0), Value::UnsignedInt(3)),
            (Value::UnsignedInt(3), Value::Float(3.0)),
            (Value::SignedInt(-3), Value::Float(-3.0)),
        ] {
            let mut row = Match::new();
            row.bind(&term, first.clone()).expect("binds");
            row.bind(&term, second.clone()).expect("agrees");
            let narrow = if matches!(first, Value::Float(_)) {
                second.clone()
            } else {
                first.clone()
            };
            assert_eq!(
                row.lookup(&term)
                    .expect("bound")
                    .content()
                    .expect("present"),
                narrow,
                "{first:?} then {second:?}"
            );
        }
        // A rebind to another number does not agree, whatever types hold
        // the two (#1145), and keeps the first binding.
        let mut row = Match::new();
        row.bind(&term, Value::SignedInt(4)).expect("binds");
        assert!(matches!(
            row.bind(&term, Value::Float(4.3)),
            Err(EvaluationError::Assignment { .. })
        ));
        assert_eq!(
            row.lookup(&term)
                .expect("bound")
                .content()
                .expect("present"),
            Value::SignedInt(4)
        );
    }

    /// A typed variable only accepts values inhabiting its kind:
    /// the contract check behind every merge and propagation.
    #[dialog_common::test]
    fn bind_rejects_value_outside_the_terms_kind() {
        let mut row = Match::new();
        let typed: Term<Any> = Term::<String>::var("name").into();

        let err = row.bind(&typed, Value::UnsignedInt(7));
        assert!(
            matches!(err, Err(EvaluationError::KindMismatch { .. })),
            "a u32 value cannot inhabit a String-typed variable, got {err:?}"
        );

        row.bind(&typed, Value::String("Alice".into()))
            .expect("a String value inhabits the kind");
    }

    /// A typed number variable binds a number of another type as its
    /// view reads it, the way a scan reads a stored fact: the natural 40
    /// is the integer 40 to an integer variable, and the integer 3 is
    /// the natural 3 to a natural one. A number the view does not read
    /// (a negative into a natural) is a mismatch.
    #[dialog_common::test]
    fn bind_reads_a_number_through_the_terms_kind() {
        let mut row = Match::new();
        let integer: Term<Any> = Term::<i128>::var("n").into();
        row.bind(&integer, Value::UnsignedInt(40))
            .expect("an integer variable reads a natural");
        assert_eq!(row.find("n"), Some(&Binding::Present(Value::SignedInt(40))));

        let mut row = Match::new();
        let natural: Term<Any> = Term::<u128>::var("n").into();
        row.bind(&natural, Value::SignedInt(3))
            .expect("a natural variable reads a non-negative integer");
        assert_eq!(
            row.find("n"),
            Some(&Binding::Present(Value::UnsignedInt(3)))
        );

        let mut row = Match::new();
        let err = row.bind(&natural, Value::SignedInt(-3));
        assert!(
            matches!(err, Err(EvaluationError::KindMismatch { .. })),
            "a natural variable does not read -3, got {err:?}"
        );
        assert_eq!(row.find("n"), None, "a refused value leaves nothing bound");
    }

    #[dialog_common::test]
    fn binding_content_returns_value_for_present() {
        let b = Binding::Present(Value::String("hello".into()));
        assert_eq!(b.content(), Ok(Value::String("hello".into())));
    }

    #[dialog_common::test]
    fn binding_content_errors_on_absent() {
        let b = Binding::Absent;
        match b.content() {
            Err(EvaluationError::Absent { variable_name }) => {
                assert_eq!(variable_name, "_");
            }
            other => panic!("expected Absent error, got {:?}", other),
        }
    }

    #[dialog_common::test]
    fn binding_content_for_attaches_variable_name() {
        let b = Binding::Absent;
        match b.content_for(Some("nickname")) {
            Err(EvaluationError::Absent { variable_name }) => {
                assert_eq!(variable_name, "nickname");
            }
            other => panic!("expected Absent error, got {:?}", other),
        }
    }

    #[dialog_common::test]
    fn binding_predicates() {
        assert!(Binding::Present(Value::UnsignedInt(0)).is_present());
        assert!(!Binding::Present(Value::UnsignedInt(0)).is_absent());
        assert!(Binding::Absent.is_absent());
        assert!(!Binding::Absent.is_present());
    }

    #[dialog_common::test]
    fn match_bind_absent_creates_absent_binding() {
        let mut m = Match::new();
        let term = Term::var("nickname");
        m.bind_absent(&term).unwrap();
        assert_eq!(m.lookup(&term).unwrap(), Binding::Absent);
    }

    #[dialog_common::test]
    fn match_bind_then_bind_absent_conflicts() {
        let mut m = Match::new();
        let term = Term::var("name");
        m.bind(&term, Value::String("Alice".into())).unwrap();
        let result = m.bind_absent(&term);
        assert!(matches!(result, Err(EvaluationError::Assignment { .. })));
    }

    #[dialog_common::test]
    fn match_bind_absent_then_bind_conflicts() {
        let mut m = Match::new();
        let term = Term::var("name");
        m.bind_absent(&term).unwrap();
        let result = m.bind(&term, Value::String("Alice".into()));
        assert!(matches!(result, Err(EvaluationError::Assignment { .. })));
    }

    #[dialog_common::test]
    fn match_bind_absent_is_idempotent() {
        let mut m = Match::new();
        let term = Term::var("nickname");
        m.bind_absent(&term).unwrap();
        m.bind_absent(&term).unwrap();
        assert_eq!(m.lookup(&term).unwrap(), Binding::Absent);
    }

    #[dialog_common::test]
    fn match_lookup_unbound_returns_unbound_error() {
        let m = Match::new();
        match m.lookup(&Term::var("nope")) {
            Err(EvaluationError::UnboundVariable { variable_name }) => {
                assert_eq!(variable_name, "nope");
            }
            other => panic!("expected UnboundVariable, got {:?}", other),
        }
    }

    #[dialog_common::test]
    fn match_is_present_distinguishes_present_from_absent() {
        let mut m = Match::new();
        let pname = Term::var("name");
        let nname = Term::var("nickname");
        m.bind(&pname, Value::String("Alice".into())).unwrap();
        m.bind_absent(&nname).unwrap();
        assert!(m.is_present(&pname));
        assert!(!m.is_present(&nname));
        assert!(m.contains(&pname));
        assert!(m.contains(&nname));
    }
}

#[cfg(test)]
mod model_tests {
    #![allow(unexpected_cfgs)]

    use std::collections::HashMap;

    use super::*;
    use crate::corpus::Value;

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    fn xorshift(state: &mut u64) -> u32 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        (*state >> 32) as u32
    }

    /// The small-vec representation against a `HashMap` reference model:
    /// random bind / bind_absent sequences over a small variable pool must
    /// agree on every outcome — success vs conflict, and every lookup —
    /// with what the map-backed semantics dictate.
    #[dialog_common::test]
    async fn it_matches_the_hash_map_model() {
        for seed in 0..16u64 {
            let mut rng = 0x2545F4914F6CDD1Du64 ^ seed;
            let mut row = Match::new();
            let mut model: HashMap<String, Binding> = HashMap::new();

            for _ in 0..200 {
                let name = format!("v{}", xorshift(&mut rng) % 12);
                let term: Term<Any> = Term::var(&name);
                match xorshift(&mut rng) % 3 {
                    0 => {
                        let value = Value::UnsignedInt(u128::from(xorshift(&mut rng) % 4));
                        let expect = match model.get(&name) {
                            None => {
                                model.insert(name.clone(), Binding::Present(value.clone()));
                                true
                            }
                            Some(Binding::Present(held)) => *held == value,
                            Some(Binding::Absent) => false,
                        };
                        assert_eq!(
                            row.bind(&term, value).is_ok(),
                            expect,
                            "seed {seed}: bind({name}) verdict diverged from the model"
                        );
                    }
                    1 => {
                        let expect = match model.get(&name) {
                            None => {
                                model.insert(name.clone(), Binding::Absent);
                                true
                            }
                            Some(Binding::Absent) => true,
                            Some(Binding::Present(_)) => false,
                        };
                        assert_eq!(
                            row.bind_absent(&term).is_ok(),
                            expect,
                            "seed {seed}: bind_absent({name}) verdict diverged"
                        );
                    }
                    _ => {
                        let looked = row.lookup(&term).ok();
                        assert_eq!(
                            looked.as_ref(),
                            model.get(&name),
                            "seed {seed}: lookup({name}) diverged"
                        );
                        assert_eq!(row.contains(&term), model.contains_key(&name));
                        assert_eq!(
                            row.is_present(&term),
                            model.get(&name).map(Binding::is_present).unwrap_or(false)
                        );
                    }
                }
            }
        }
    }

    /// Binding order is plan order, not identity: two rows binding the same
    /// names to the same values in different orders are equal, and any
    /// differing binding breaks equality both ways.
    #[dialog_common::test]
    async fn it_compares_rows_order_insensitively() {
        let a_term: Term<Any> = Term::var("a");
        let b_term: Term<Any> = Term::var("b");

        let mut forward = Match::new();
        forward.bind(&a_term, Value::UnsignedInt(1)).unwrap();
        forward.bind(&b_term, Value::UnsignedInt(2)).unwrap();

        let mut backward = Match::new();
        backward.bind(&b_term, Value::UnsignedInt(2)).unwrap();
        backward.bind(&a_term, Value::UnsignedInt(1)).unwrap();

        assert_eq!(forward, backward, "binding order must not affect identity");
        assert_eq!(backward, forward, "equality must be symmetric");

        let mut different = Match::new();
        different.bind(&a_term, Value::UnsignedInt(1)).unwrap();
        different.bind(&b_term, Value::UnsignedInt(3)).unwrap();
        assert_ne!(forward, different);
        assert_ne!(different, forward);

        let mut subset = Match::new();
        subset.bind(&a_term, Value::UnsignedInt(1)).unwrap();
        assert_ne!(forward, subset, "missing bindings must break equality");
        assert_ne!(subset, forward);
    }
}
